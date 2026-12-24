from __future__ import annotations

import json
import logging
from pathlib import Path

from pydantic.fields import FieldInfo

from shared.config import get_settings
from shared.metrics import note_llm_fallback
from worker.chains.concept_chain import ConceptChain
from worker.chains.relevance_chain import normalize_relevance_category
from worker.gigachat_client import GigaChatClient
from shared.wormsoft_http import CapacityWait
from worker.llm_json import parse_llm_json_object

logger = logging.getLogger(__name__)

PROMPT_PATH = Path(__file__).parent.parent / "prompts" / "relevance_concepts.txt"


class RelevanceConceptsChain:
    def __init__(self, client: GigaChatClient):
        self.client = client
        self._template = PROMPT_PATH.read_text(encoding="utf-8")
        self._settings = get_settings()
        self._system = "Ты аналитик трендов. Верни только валидный JSON."
        self.last_meta: dict = {}

    def _setting_str(self, name: str, default: str = "") -> str:
        value = self.client.setting_value(name, default) if hasattr(self.client, "setting_value") else getattr(
            self._settings,
            name,
            default,
        )
        if isinstance(value, FieldInfo) or value is None:
            return default
        return str(value)

    def _setting_bool(self, name: str, default: bool = False) -> bool:
        value = self.client.setting_value(name, default) if hasattr(self.client, "setting_value") else getattr(
            self._settings,
            name,
            default,
        )
        if isinstance(value, FieldInfo):
            return default
        return bool(value)

    def _setting_int(self, name: str, default: int) -> int:
        value = self.client.setting_value(name, default) if hasattr(self.client, "setting_value") else getattr(
            self._settings,
            name,
            default,
        )
        if isinstance(value, FieldInfo):
            return default
        return int(value or default)

    def _setting_float(self, name: str, default: float) -> float:
        value = self.client.setting_value(name, default) if hasattr(self.client, "setting_value") else getattr(
            self._settings,
            name,
            default,
        )
        if isinstance(value, FieldInfo) or value is None:
            return default
        return float(value)

    async def _call(
        self,
        prompt: str,
        *,
        model_override: str | None = None,
        provider_override: str | None = None,
    ):
        return await self.client.chat(
            system=self._system,
            user=prompt,
            task="relevance_concepts",
            model_override=model_override,
            provider_override=provider_override,
        )

    async def run(
        self,
        content: str,
        workspace_name: str,
        categories: list[str],
        threshold: float,
    ) -> tuple[dict, list[dict]]:
        prompt_model = (
            self.client.route_model_for_task("relevance_concepts")
            if hasattr(self.client, "route_model_for_task")
            else (
                self._setting_str("gigachat_model_relevance").strip()
                or self._setting_str("gigachat_model_lite", "GigaChat-2")
            )
        )
        prompt_provider = "gigachat"
        if hasattr(self.client, "routing_settings"):
            prompt_provider = self.client.routing_settings.route_for_task("relevance_concepts").provider
        if not content.strip():
            self.last_meta = {
                "provider": prompt_provider,
                "requested_model": prompt_model,
                "actual_model": "",
                "usage": None,
                "escalated": False,
                "budget_truncated": False,
                "status": "not_called",
                "skip_reason": "empty_content",
                "error": "",
            }
            return (
                {"score": 0.0, "category": "other", "reasoning": "empty content", "relevant": False},
                [],
            )
        if hasattr(self.client, "refresh_runtime_overrides"):
            await self.client.refresh_runtime_overrides()
        budgeted = await self.client.budget_text(
            content,
            prompt_model,
            self._setting_int("gigachat_token_budget_relevance_concepts", 1800),
        )
        prompt = (
            self._template
            .replace("{{workspace_name}}", workspace_name)
            .replace("{{categories_json}}", json.dumps(categories, ensure_ascii=False))
            .replace("{{content}}", budgeted.text)
        )

        try:
            response = await self._call(prompt)
            parsed = parse_llm_json_object(response.content)
            rel, concepts = self._normalize_payload(parsed, categories, threshold)
            self.last_meta = {
                "model": response.model,
                "provider": response.provider,
                "requested_model": response.requested_model or prompt_model,
                "actual_model": response.actual_model,
                "usage": response.usage,
                "escalated": False,
                "budget_truncated": budgeted.truncated,
                "status": "ok",
                "skip_reason": "",
                "error": "",
            }
            if not concepts and rel["score"] >= max(
                0.0,
                threshold - self._setting_float("gigachat_relevance_gray_zone", 0.1),
            ):
                raise ValueError("empty_concepts_in_relevant_candidate")
            return rel, concepts
        except CapacityWait:
            raise
        except Exception as exc:
            logger.info("Relevance+Concepts joint chain primary attempt failed, escalating: %s", exc)
            if not self._setting_bool("gigachat_escalation_enabled", True):
                self.last_meta = {
                    "provider": prompt_provider,
                    "requested_model": prompt_model,
                    "actual_model": "",
                    "usage": None,
                    "escalated": False,
                    "budget_truncated": budgeted.truncated,
                    "status": "failed",
                    "skip_reason": "",
                    "error": str(exc)[:200],
                }
                return (
                    {"score": 0.0, "category": "other", "reasoning": str(exc), "relevant": False},
                    [],
                )

        fallback_provider, fallback_model = (
            self.client.route_fallback_for_task("relevance_concepts")
            if hasattr(self.client, "route_fallback_for_task")
            else ("gigachat", self._setting_str("gigachat_model_pro", "GigaChat-2-Pro"))
        )
        note_llm_fallback(
            "worker",
            "relevance_concepts",
            from_provider=prompt_provider,
            from_requested_model=prompt_model,
            from_actual_model="",
            to_provider=fallback_provider,
            to_model=fallback_model,
            reason="chain_escalation",
        )
        try:
            response = await self._call(
                prompt,
                model_override=fallback_model,
                provider_override=fallback_provider,
            )
            parsed = parse_llm_json_object(response.content)
            rel, concepts = self._normalize_payload(parsed, categories, threshold)
            self.last_meta = {
                "model": response.model,
                "provider": response.provider,
                "requested_model": response.requested_model or fallback_model,
                "actual_model": response.actual_model,
                "usage": response.usage,
                "escalated": True,
                "budget_truncated": budgeted.truncated,
                "status": "ok",
                "skip_reason": "",
                "error": "",
            }
            return rel, concepts
        except CapacityWait:
            raise
        except Exception as exc:
            logger.warning("Relevance+Concepts joint chain failed after escalation: %s", exc)
            self.last_meta = {
                "provider": fallback_provider,
                "requested_model": fallback_model,
                "actual_model": "",
                "usage": None,
                "escalated": True,
                "budget_truncated": budgeted.truncated,
                "status": "failed",
                "skip_reason": "",
                "error": str(exc)[:200],
            }
            return (
                {"score": 0.0, "category": "other", "reasoning": str(exc), "relevant": False},
                [],
            )

    def _normalize_payload(
        self,
        payload: dict,
        categories: list[str],
        threshold: float,
    ) -> tuple[dict, list[dict]]:
        score = max(0.0, min(1.0, float(payload.get("score", 0.0) or 0.0)))
        category, _ = normalize_relevance_category(payload.get("category", "other"), categories)
        gray_zone = max(0.0, self._setting_float("gigachat_relevance_gray_zone", 0.1))
        relevant = score >= threshold or (
            category != "other" and score >= max(0.0, threshold - gray_zone)
        )
        rel = {
            "score": score,
            "category": category,
            "reasoning": str(payload.get("reasoning") or "")[:500],
            "relevant": relevant,
        }
        concepts = ConceptChain._validate_concepts(payload.get("concepts", []))
        return rel, concepts
