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


def authorize(root):
    original = path_for(root)
    save(original, {'key': original.stem, 'state': 'inflight'})
    once = root / 'retry_once' / original.name
    once.parent.mkdir()
    save(once, {'key': original.stem, 'state': 'authorized_once'})
    save(root / 'evaluation.json', {'binding': BINDING, 'result': OLD_ERROR})
    return original, once


@pytest.mark.parametrize('outcome', ['stop', 'length', 'timeout'])
async def test_one_authorized_attempt_across_candidates_and_restarts(tmp_path, outcome):
    original, once = authorize(tmp_path)
    before = original.read_bytes()
    client = SimpleNamespace(chat=AsyncMock(side_effect=[
        asyncio.TimeoutError() if outcome == 'timeout' else response(outcome)]))
    assert (await run(tmp_path, client, False))[1]['reason'] == 'batch_limit'
    assert json.loads(once.read_text())['state'] == 'authorized_once'
    for _ in range(2):
        save(tmp_path / 'evaluation.json', {'binding': BINDING, 'result': OLD_ERROR})
        result, blocked, _ = await run(tmp_path, client)
        if outcome == 'stop':
            assert result['status'] == 'insufficient'
        else:
            assert blocked['reason'] == ('truncated' if outcome == 'length' else 'unknown_outcome')
    assert original.read_bytes() == before
    client.chat.assert_awaited_once_with(**ARGS)


async def test_approval_is_bound_to_original_key_and_inflight_state(tmp_path):
    old, once = authorize(tmp_path)
    client = SimpleNamespace(chat=AsyncMock())
    save(once, {'state': 'authorized_once', 'key': 'different'})
    c = DiscoveryClient(client, tmp_path, 'r')
    c.available = True
    with pytest.raises(ValueError, match='binding'):
        await c.chat(**ARGS)
    save(once, {'state': 'authorized_once', 'key': old.stem})
    save(old, {'key': old.stem, 'state': 'complete', 'response': {'finish_reason': 'stop'}})
    with pytest.raises(ValueError, match='binding'):
        await c.chat(**ARGS)
    client.chat.assert_not_awaited()


async def test_authorized_attempt_waits_for_capacity_without_second_paid_send(tmp_path):
    original, once = authorize(tmp_path)
    client = SimpleNamespace(chat=AsyncMock(side_effect=[CapacityWait('busy'), response()]))
    assert (await run(tmp_path, client))[1]['reason'] == 'capacity'
    assert json.loads(once.read_text())['state'] == 'capacity_deferred'
    assert (await run(tmp_path, client))[0]['status'] == 'insufficient'
    assert json.loads(once.read_text())['state'] == 'complete'
    assert json.loads(original.read_text())['state'] == 'inflight'
    assert client.chat.await_count == 2


async def test_truncated_extraction_splits_once_and_checks_each_response(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': [{'id': x} for x in range(4)]})}
    def batch(i):
        return SimpleNamespace(content=json.dumps({'observations': [{'doc_id': i}]}), finish_reason='stop')
    client = SimpleNamespace(chat=AsyncMock(side_effect=[response('length'), batch(0), batch(2)]))
    for _ in range(2):
        c = DiscoveryClient(client, tmp_path, 'r')
        c.available = True
        out = await c.chat(**args)
        assert json.loads(out.content)['observations'] == [{'doc_id': 0}, {'doc_id': 2}]
    sizes = [len(json.loads(a.kwargs['user'])['documents']) for a in client.chat.await_args_list]
    assert sizes == [4, 2, 2]


async def test_no_partial_observations_when_second_half_is_truncated(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': [{'id': 1}, {'id': 2}]})}
    ok = SimpleNamespace(content='{"observations":[]}', finish_reason='stop')
    client = SimpleNamespace(chat=AsyncMock(side_effect=[response('length'), ok, response('length')]))
    c = DiscoveryClient(client, tmp_path, 'r')
    c.available = True
    with pytest.raises(RuntimeError, match='truncated'):
        await c.chat(**args)
    assert c.blocked['reason'] == 'truncated'
    assert client.chat.await_count == 3


async def test_cached_expansion_does_not_consume_recovery_for_later_stage(tmp_path):
    client = SimpleNamespace(chat=AsyncMock(side_effect=[
        response('length'), response(), response('length'), response()]))
    second = {**ARGS, 'system': 'verify', 'max_tokens': 5000}
    old = RecordedClient(client, tmp_path, 'r')
    for args in (ARGS, {**ARGS, 'max_tokens': 8000}, second):
        await old.chat(**args)
    for _ in range(2):
        c = DiscoveryClient(client, tmp_path, 'r')
        c.available = True
        assert (await c.chat(**ARGS)).finish_reason == 'stop'
        assert (await c.chat(**second)).finish_reason == 'stop'
    assert [a.kwargs['max_tokens'] for a in client.chat.await_args_list] == [4000, 8000, 5000, 8192]


async def test_uncertain_expanded_extraction_cannot_be_bypassed_by_split(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': [{'id': 1}, {'id': 2}]})}
    client = SimpleNamespace(chat=AsyncMock(return_value=response('length')))
    await RecordedClient(client, tmp_path, 'r').chat(**args)
    larger = path_for(tmp_path, **{**args, 'max_tokens': 8000})
    save(larger, {'key': larger.stem, 'state': 'inflight'})
    c = DiscoveryClient(client, tmp_path, 'r')
    c.available = True
    with pytest.raises(RuntimeError, match='unknown_previous'):
        await c.chat(**args)
    assert c.blocked['reason'] == 'unknown_outcome'
    assert client.chat.await_count == 1


async def test_rejects_observation_from_other_half(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': [{'id': 1}, {'id': 2}]})}
    wrong = SimpleNamespace(finish_reason='stop', content='{"observations":[{"doc_id":2}]}')
    client = SimpleNamespace(chat=AsyncMock(side_effect=[response('length'), wrong]))
    c = DiscoveryClient(client, tmp_path, 'r')
    c.available = True
    with pytest.raises(ValueError, match='invalid_extraction_schema'):
        await c.chat(**args)
    assert client.chat.await_count == 2


async def test_nested_extraction_resumes_only_unsent_chunks_within_per_run_cap(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    docs = [{'id': i // 2, 'chunk_index': i % 2} for i in range(4)]
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': docs}, sort_keys=True)}
    ok = SimpleNamespace(content='{"observations":[]}', finish_reason='stop')
    client = SimpleNamespace(chat=AsyncMock(side_effect=[
        response('length'), response('length'), ok, ok, ok]))
    for reason in ('batch_limit', None, None):
        c = DiscoveryClient(client, tmp_path, 'r')
        c.available = True
        before = client.chat.await_count
        if reason:
            with pytest.raises(RuntimeError, match=reason):
                await c.chat(**args)
            assert c.blocked['reason'] == reason
        else:
            assert json.loads((await c.chat(**args)).content)['observations'] == []
        assert client.chat.await_count - before <= (3 if before == 0 else 2)
    assert [json.loads(a.kwargs['user'])['documents'] for a in client.chat.await_args_list] == [
        docs, docs[:2], docs[:1], docs[1:2], docs[2:]]


async def test_nested_extraction_never_splits_a_one_time_repeat(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    docs = [{'id': i} for i in range(4)]
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': docs}, sort_keys=True)}
    half = path_for(tmp_path, **{**args, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': docs[:2]}, sort_keys=True)})
    save(half, {'key': half.stem, 'state': 'inflight'})
    once = tmp_path / 'retry_once' / half.name
    once.parent.mkdir()
    save(once, {'key': half.stem, 'state': 'authorized_once'})
    client = SimpleNamespace(chat=AsyncMock(return_value=response('length')))
    for _ in range(2):
        c = DiscoveryClient(client, tmp_path, 'r')
        c.available = True
        with pytest.raises(RuntimeError, match='truncated'):
            await c.chat(**args)
        assert c.blocked['request_key'] == half.stem
    assert client.chat.await_count == 2


async def test_slow_fragment_defers_next_call_and_preserves_receipts(tmp_path):
    from worker.services.claim_evidence import EXTRACT
    args = {**ARGS, 'system': EXTRACT, 'user': json.dumps(
        {'workspace_id': 'design', 'documents': [{'id': 1}, {'id': 2}]})}
    ok = SimpleNamespace(content='{"observations":[]}', finish_reason='stop')
    async def slow(**kwargs):
        if kwargs == args:
            return response('length')
        c.split_deadline = 0
        return ok
    client = SimpleNamespace(chat=AsyncMock(side_effect=slow))
    c = DiscoveryClient(client, tmp_path, 'r')
    c.available = True
    with pytest.raises(RuntimeError, match='batch_limit'):
        await c.chat(**args)
    assert client.chat.await_count == 2
    assert len(list(tmp_path.glob('*.json'))) == 2
    c = DiscoveryClient(client, tmp_path, 'r')
    c.available = True
    assert (await c.chat(**args)).finish_reason == 'stop'
    assert client.chat.await_count == 3


def test_textfile_separates_waiting_from_incomplete_retries(tmp_path):
    from pathlib import Path
    import subprocess
    import sys

    script = Path(__file__).resolve().parents[1] / 'scripts' / 'run_claim_signals.sh'
    export = script.read_text(encoding='utf-8').split("<<'PY'\n", 1)[1].split('\nPY\n', 1)[0]
    latest = tmp_path / 'latest.json'
    save(latest, dict(deferred=15, blocked_candidates=8, blocked_requests=2))
    once = tmp_path / 'requests' / 'retry_once'
    once.mkdir(parents=True)
    for i, state in enumerate(['authorized_once', 'capacity_deferred', 'complete', 'inflight', 'complete']):
        save(once / f'private{i}.json', dict(key=f'private{i}', state=state,
             response={'finish_reason': 'length' if i == 4 else 'stop'}))
    subprocess.run([sys.executable, '-', str(latest), str(tmp_path)], input=export, text=True, check=True)
    data = (tmp_path / 'frontier_claim_discovery.prom').read_text()
    assert 'frontier_claim_discovery_deferred_candidates 15\n' in data
    assert 'frontier_claim_discovery_retry_once{state="waiting"} 2\n' in data
    assert 'frontier_claim_discovery_retry_once{state="completed"} 1\n' in data
    assert 'frontier_claim_discovery_retry_once{state="unresolved"} 2\n' in data
    assert 'private' not in data


@pytest.mark.parametrize('fail', [False, True])
async def test_cli_disconnects_shared_redis_before_loop_exit(monkeypatch, fail):
    from scripts import refresh_claim_signals as signals
    from shared import redis_client

    pool = SimpleNamespace(disconnect=AsyncMock())
    monkeypatch.setattr(redis_client, 'get_pool', lambda: pool)
    monkeypatch.setattr(signals, 'run', AsyncMock(return_value={'ok': True},
                        side_effect=ValueError('bad run') if fail else None))
    if fail:
        with pytest.raises(ValueError, match='bad run'):
            await signals.run_cli(None)
    else:
        assert await signals.run_cli(None) == {'ok': True}
    pool.disconnect.assert_awaited_once_with()
