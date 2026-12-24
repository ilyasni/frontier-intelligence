import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from scripts.claim_discovery_requests import DiscoveryClient, evaluate_candidate
from scripts.shadow_claim_evidence import RecordedClient, digest, save
from shared.wormsoft_http import CapacityWait

ARGS = dict(system='s', user='u', task='mcp_synthesis', max_tokens=4000)
BINDING = dict(workspace_id='design', documents=[], engine='v1', route='r')
OLD_ERROR = {'status': 'error', 'errors': [{'code': 'incomplete_or_invalid_response'}]}


def path_for(root, **kwargs):
    key = digest({'route': 'r', 'request': {**ARGS, **kwargs}})
    return root / (key + '.json')


def response(finish='stop'):
    return SimpleNamespace(finish_reason=finish, content='{}')


async def analyze(_docs, client, **_kwargs):
    # Интерфейс анализатора намеренно сворачивает исключения в общий код.
    try:
        result = await client.chat(**ARGS)
        assert result.finish_reason == 'stop'
    except Exception:
        return OLD_ERROR
    return {'status': 'insufficient', 'errors': []}


async def run(root, client, available=True):
    return await evaluate_candidate(root / 'evaluation.json', BINDING,
                                    DiscoveryClient(client, root, 'r'), available, analyze)


async def test_old_unknown_quarantines_each_dependent_without_repeating_or_rewriting(tmp_path):
    path = path_for(tmp_path)
    save(path, {'key': path.stem, 'state': 'inflight'})
    save(tmp_path / 'evaluation.json', {'binding': BINDING, 'result': OLD_ERROR})
    before = path.read_bytes()
    client = SimpleNamespace(chat=AsyncMock())
    for _ in range(2):
        result, blocked, attempted = await run(tmp_path, client)
        assert result is None and not attempted
        assert blocked == {'reason': 'unknown_outcome', 'request_key': path.stem}
    assert path.read_bytes() == before
    client.chat.assert_not_awaited()


async def test_capacity_wait_is_deferred_and_next_run_can_proceed(tmp_path):
    client = SimpleNamespace(chat=AsyncMock(side_effect=[CapacityWait('wormsoft_credit_headroom'), response()]))
    result, blocked, attempted = await run(tmp_path, client)
    assert result is None and attempted and blocked['reason'] == 'capacity'
    assert not (tmp_path / 'evaluation.json').exists()
    assert json.loads(path_for(tmp_path).read_text())['state'] == 'capacity_deferred'
    assert (await run(tmp_path, client, False))[1]['reason'] == 'batch_limit'
    assert (await run(tmp_path, client))[0]['status'] == 'insufficient'
    assert (await run(tmp_path, client, False))[2] is False
    assert client.chat.await_count == 2


async def test_actual_timeout_does_not_authorize_a_second_dispatch(tmp_path):
    client = SimpleNamespace(chat=AsyncMock(side_effect=asyncio.TimeoutError()))
    _, blocked, attempted = await run(tmp_path, client)
    assert blocked['reason'] == 'unknown_outcome' and attempted
    assert (await run(tmp_path, client))[1]['reason'] == 'unknown_outcome'
    client.chat.assert_awaited_once()


async def test_known_truncation_uses_one_distinct_bounded_call_only_with_budget(tmp_path):
    client = SimpleNamespace(chat=AsyncMock(side_effect=[response('length'), response()]))
    await RecordedClient(client, tmp_path, 'r').chat(**ARGS)
    save(tmp_path / 'evaluation.json', {'binding': BINDING, 'result': OLD_ERROR})
    assert (await run(tmp_path, client, False))[1]['reason'] == 'batch_limit'
    assert client.chat.await_count == 1
    assert (await run(tmp_path, client))[0]['status'] == 'insufficient'
    assert client.chat.await_args.kwargs['max_tokens'] == 8000
    assert json.loads(path_for(tmp_path).read_text())['response']['finish_reason'] == 'length'
    await run(tmp_path, client)
    assert client.chat.await_count == 2


async def test_second_length_is_terminal_and_visible(tmp_path):
    client = SimpleNamespace(chat=AsyncMock(return_value=response('length')))
    for _ in range(2):
        assert (await run(tmp_path, client))[1]['reason'] == 'truncated'
    assert client.chat.await_count == 2


async def test_failed_evaluation_without_journal_is_not_a_license_to_spend(tmp_path):
    save(tmp_path / 'evaluation.json', {'binding': BINDING, 'result': OLD_ERROR})
    client = SimpleNamespace(chat=AsyncMock())
    assert (await run(tmp_path, client))[1]['reason'] == 'missing_receipt'
    client.chat.assert_not_awaited()


async def test_unrelated_analysis_failure_remains_an_error(tmp_path):
    async def broken(*args, **kwargs):
        return {'status': 'error', 'errors': [{'code': 'invalid_grouping_schema'}]}
    result, blocked, _ = await evaluate_candidate(tmp_path / 'evaluation.json', BINDING,
        DiscoveryClient(None, tmp_path, 'r'), True, broken)
    assert result['status'] == 'error' and not blocked
