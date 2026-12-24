"""One physical HTTP attempt: pending -> priced / nonbillable / unknown."""
from __future__ import annotations

import asyncio
import logging
import uuid
import time

from shared.wormsoft_http import CapacityWait

from shared.wormsoft_credit_ledger import (
    begin_credit_request, cancel_credit_request, close_unknown_request, credit_usage,
)
from worker import wormsoft_reservations as reservations
from worker.llm_types import usage_from_openai_response

logger = logging.getLogger(__name__)


class WormsoftAccounting:
    def __init__(self, redis, estimator, model, settings=None):
        if not estimator.supports_model(model):
            raise ValueError('wormsoft model missing from published pricing')
        self.redis, self.estimator, self.model = redis, estimator, model
        self.settings = settings
        self.profile = None
        self.balance = None
        self.request_id = ''
        self.estimate = None
        self.settled = False
        self._closing_tasks = set()
        self._reserve = False
        self.admission = None

    async def prepare(self):
        if self.settings is not None:
            from shared.wormsoft_plan import load_wormsoft_plan
            from shared.wormsoft_account_balance import fetch_account_balance
            from worker.wormsoft_client import WormsoftTextError
            profile = await load_wormsoft_plan(self.redis, self.settings)
            try:
                balance = self.admission.take(profile, self.model) if self.admission else None
                if balance is None:
                    balance = await fetch_account_balance(self.settings, profile)
            except CapacityWait:
                raise
            except Exception:
                raise WormsoftTextError('wormsoft_account_limits_unavailable', reason='wormsoft_account_limits_unavailable', category='provider_unavailable') from None
            ratio = reservations.hard_cap_ratio(self.settings)
            if profile.credit_limit - balance['subscriptionLimit'] >= profile.credit_limit * ratio:
                raise WormsoftTextError('wormsoft_credit_hard_cap', reason='wormsoft_credit_hard_cap', category='throttled_local')

            self.profile, self.balance = profile, balance

    def check_freshness(self):
        now = time.time()
        reset = self.balance["subscriptionLimitResetAt"]
        started = self.balance.get("request_started_at", self.balance["observed_at"])
        if not 0 <= now - started <= reservations.MAX_AGE or (reset and reset <= now):
            raise CapacityWait("wormsoft_account_expired")

    async def _open(self, messages, max_tokens):
        try:
            await begin_credit_request(self.redis, request_id=self.request_id)
            if self._reserve:
                await reservations.reserve(self, messages, max_tokens)
        except CapacityWait:
            raise
        except Exception as exc:
            if not self._reserve:
                raise
            raise CapacityWait("wormsoft_reservation_unavailable") from exc

    async def _cancel(self):
        await cancel_credit_request(self.redis, self.request_id)
        if self._reserve:
            await reservations.release(self.redis, self.request_id)

    async def begin(self, *, messages=None, max_tokens=None):
        self.request_id = uuid.uuid4().hex
        # Отсутствие нового HTTP-каталога не отменяет резервы у старого
        # профиля. Отдельные вызовы ledger без генерации не резервируют.
        self._reserve = self.profile is not None and messages is not None
        task = asyncio.create_task(self._open(messages, max_tokens))
        try:
            await asyncio.shield(task)
            if self._reserve:
                self.check_freshness()
        except BaseException:
            async def cleanup():
                try:
                    await task
                except (Exception, asyncio.CancelledError):
                    # Ошибка уже передаётся вызывающему коду через shield.
                    logger.debug('wormsoft_begin_not_sent request_id=%s', self.request_id)
                # No HTTP was dispatched. Wait for EVAL to complete before cancel.
                try:
                    await self._cancel()
                except Exception:
                    logger.warning('wormsoft_begin_cleanup_failed request_id=%s', self.request_id)
            closing = asyncio.create_task(cleanup())
            self._closing_tasks.add(closing)
            closing.add_done_callback(self._closing_tasks.discard)
            await asyncio.shield(closing)
            raise

    async def settle(self, response):
        try:
            usage = getattr(response, 'usage', None)
            # The generic response helper turns missing usage into zero. Accounting
            # must retain uncertainty instead of silently claiming a free request.
            for field in ('prompt_tokens', 'completion_tokens'):
                value = getattr(usage, field, None)
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise ValueError('missing or invalid usage')
            self.estimate = self.estimator.estimate_usage(
                requested_model=self.model, usage=usage_from_openai_response(response))
            await credit_usage(self.redis, window_seconds=60,
                               credits=self.estimate.total_credits, request_id=self.request_id)
            self.settled = True
            if self._reserve:
                try:
                    await reservations.settle(self.redis, self.request_id, self.estimate.total_credits)
                except Exception:
                    # Списание уже учтено. Оставляем исходный резерв до сверки.
                    logger.warning('wormsoft_reservation_settle_failed request_id=%s', self.request_id)
        except Exception:
            logger.warning('wormsoft_usage_unpriced request_id=%s', self.request_id)
            await self._unknown('usage_unpriced')

    async def _unknown(self, reason):
        try:
            await close_unknown_request(self.redis, self.request_id, reason)
            logger.warning("wormsoft_unknown request_id=%s reason=%s reserved=%s",
                           self.request_id, reason, self._reserve)
        except Exception:
            # Redis failure leaves the durable pending marker intact.
            logger.warning('wormsoft_accounting_close_failed request_id=%s', self.request_id)

    async def fail(self, exc):
        if not self.request_id or self.settled:
            return
        status = getattr(exc, 'status_code', None)
        if status in {400, 401, 403, 404, 429}:
            try:
                await self._cancel()
            except Exception:
                logger.warning('wormsoft_accounting_cancel_failed request_id=%s', self.request_id)
        else:
            reason = f'http_{status}' if isinstance(status, int) else (
                'cancelled_after_dispatch' if isinstance(exc, asyncio.CancelledError) else 'transport_unknown')
            await self._unknown(reason)

    async def finish_failure(self, exc):
        task = asyncio.create_task(self.fail(exc))
        self._closing_tasks.add(task)
        task.add_done_callback(self._closing_tasks.discard)
        await asyncio.shield(task)
