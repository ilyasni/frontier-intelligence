"""Регрессии по пустому scope, токенам и раздельным чекам восстановления."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from scripts.claim_discovery_requests import DiscoveryClient
from scripts.shadow_claim_evidence import digest, save
from worker.services.claim_evidence import EXTRACT, RESEARCH_EXTRACT, _claim
from worker.services.claim_grouping import RESEARCH_GROUP, group_observations


def request(n=1, system=EXTRACT):
    payload = {'workspace_id': 'design', 'documents': [
        {'id': str(i), 'content': 'sample'} for i in range(n)]}
    return dict(system=system, user=json.dumps(payload, sort_keys=True),
                task='mcp_synthesis', max_tokens=4000)


def key(args):
    return digest({'route': 'route', 'request': args})


def reply(content='{"observations": []}', finish='stop'):
    return SimpleNamespace(content=content, finish_reason=finish)


def discovery(root, transport, available=True):
    client = DiscoveryClient(transport, root, 'route')
    client.available = available
    return client


async def test_single_study_without_scope_is_accounted_for_but_not_promoted():
    async def group(*args):
        return {'claims': [{'observation_ids': ['o1'], 'scope': ' ', 'after': 'result', 'before': ''}]}
    row = {'id': 'evidence', 'kind': 'research', 'research_axis': 'finding'}
    result = await group_observations([row], None, group, workspace_id='design', prompt='group')
    assert result == {'claims': [], 'discarded_observations': [
        {'id': 'evidence', 'reason': 'single_study_missing_scope'}]}


@pytest.mark.parametrize('ids,kind', [(['o1', 'o2'], 'research'), (['o1'], 'practice')])
async def test_scope_is_still_required_for_independent_studies_and_non_research(ids, kind):
    async def group(*args):
        return {'claims': [{'observation_ids': ids, 'scope': '', 'after': 'result', 'before': 'was'}]}
    rows = [{'id': i, 'kind': kind} for i in ids]
    grouped = await group_observations(rows, None, group, workspace_id='design', prompt='group')
    assert not grouped['discarded_observations']
    assert _claim(grouped['claims'][0], {}, 'design') == (None, 'invalid_claim')


@pytest.mark.parametrize('prompt', [EXTRACT, RESEARCH_EXTRACT], ids=['regular', 'research'])
async def test_new_single_extraction_has_room_for_reasoning_and_no_second_send(tmp_path, prompt):
    api = SimpleNamespace(chat=AsyncMock(return_value=reply('', 'length')))
    for _ in range(2):
        client = discovery(tmp_path, api)
        with pytest.raises(RuntimeError, match='truncated'):
            await client.chat(**request(system=prompt))
        assert client.blocked['reason'] == 'truncated'
    api.chat.assert_awaited_once()
    assert api.chat.await_args.kwargs['max_tokens'] == 8192


@pytest.mark.parametrize('state', ['complete', 'inflight'])
async def test_old_request_precedes_new_extraction_budget_and_prompt(tmp_path, state):
    api = SimpleNamespace(chat=AsyncMock())
    for prompt in [EXTRACT, RESEARCH_EXTRACT, RESEARCH_GROUP]:
        args = request(system=prompt)
        path = tmp_path / (key(args) + '.json')
        save(path, dict(key=path.stem, state=state, response=vars(reply())))
        client = discovery(tmp_path, api)
        if state == 'complete':
            assert (await client.chat(**args)).finish_reason == 'stop'
        else:
            with pytest.raises(RuntimeError, match='unknown_previous_request_outcome'):
                await client.chat(**args)
    api.chat.assert_not_awaited()


async def test_only_new_research_grouping_gets_explicit_scope_instructions(tmp_path):
    api = SimpleNamespace(chat=AsyncMock(return_value=reply()))
    args = request(system=RESEARCH_GROUP)
    for _ in range(2):
        await discovery(tmp_path, api).chat(**args)
    api.chat.assert_awaited_once()
    assert 'non-empty scope' in api.chat.await_args.kwargs['system']


def spent(root, args):
    source = key(args)
    save(root / (source + '.json'), dict(key=source, state='inflight'))
    once = root / 'retry_once'
    once.mkdir()
    path = once / (source + '.json')
    save(path, dict(key=source, state='complete', response=vars(reply('', 'length'))))
    return path


@pytest.mark.parametrize('size', [1, 2])
async def test_approved_length_recovery_is_read_only_exact_and_all_or_nothing(tmp_path, size):
    from scripts.claim_discovery_requests import recovery_parts
    from scripts.claim_length_recovery import seal_recovery

    root = tmp_path
    tmp_path = root / 'requests'
    tmp_path.mkdir()
    args = request(size)
    once = spent(tmp_path, args)
    original = once.read_bytes()
    api = SimpleNamespace(chat=AsyncMock())
    parts = recovery_parts(args)
    assert len(parts) == size
    folder = tmp_path / 'length_recovery' / once.stem
    folder.mkdir(parents=True)
    for i, part in enumerate(parts):
        assert part['max_tokens'] == 8192
        with pytest.raises(RuntimeError, match='truncated'):
            await discovery(tmp_path, api).chat(**args)
        doc = json.loads(part['user'])['documents']
        assert doc == [{'id': str(i), 'content': 'sample'}]
        out = reply(json.dumps({'observations': [{'doc_id': str(i)}]}))
        # Чек должен быть доступен и в обычном журнале, если другой
        # кандидат позднее запросит тот же самый фрагмент.
        path = tmp_path / (key(part) + '.json')
        save(path, dict(key=path.stem, state='complete', response=vars(out)))
    seal_recovery(tmp_path, once.stem, [key(p) for p in parts])
    from scripts.export_claim_metrics import export
    latest = root / 'latest.json'
    save(latest, dict(deferred=0, blocked_candidates=0, blocked_requests=0,
                      errors=0, apply=True, metrics_run_id='fresh'))
    assert export(latest, root, 'fresh')
    counters = (root / 'frontier_claim_discovery.prom').read_text()
    assert 'retry_once{state="recovered"} 1' in counters
    assert 'retry_once{state="unresolved"} 0' in counters
    for _ in range(2):
        result = await discovery(tmp_path, api, available=False).chat(**args)
        assert json.loads(result.content)['observations'] == [{'doc_id': str(i)} for i in range(size)]
    assert once.read_bytes() == original
    assert (await discovery(tmp_path, api).chat(**parts[-1])).finish_reason == 'stop'
    path.unlink()
    with pytest.raises(RuntimeError, match='truncated'):
        await discovery(tmp_path, api).chat(**args)
    api.chat.assert_not_awaited()


@pytest.mark.parametrize('failure', ['unknown', 'length', 'foreign', 'changed_source', 'wrong_key'])
async def test_recovery_never_promotes_a_bad_part_or_spends_again(tmp_path, failure):
    from scripts.claim_discovery_requests import recovery_parts
    from scripts.claim_length_recovery import seal_recovery

    args = request()
    once = spent(tmp_path, args)
    api = SimpleNamespace(chat=AsyncMock())
    folder = tmp_path / 'length_recovery' / once.stem
    folder.mkdir(parents=True)
    k = key(recovery_parts(args)[0]) if failure != 'wrong_key' else 'b' * 64
    out = reply('{"observations":[{"doc_id":"foreign"}]}' if failure == 'foreign' else
                '{"observations":[]}', 'length' if failure == 'length' else 'stop')
    save(tmp_path / (k + '.json'), dict(key=k, state='inflight' if failure == 'unknown'
                                     else 'complete', response=vars(out)))
    if failure in ('unknown', 'length'):
        with pytest.raises(ValueError):
            seal_recovery(tmp_path, once.stem, [k])
    else:
        seal_recovery(tmp_path, once.stem, [k])
    if failure == 'changed_source':
        once.write_bytes(once.read_bytes() + b'\n')
    with pytest.raises((ValueError, RuntimeError)):
        await discovery(tmp_path, api).chat(**args)
    api.chat.assert_not_awaited()


async def test_cache_can_complete_another_candidate_after_quota_without_spending(tmp_path):
    from scripts.claim_discovery_requests import evaluate_candidate

    args = request()
    save(tmp_path / (key(args) + '.json'), dict(key=key(args), state='complete', response=vars(reply())))
    api = SimpleNamespace(chat=AsyncMock())

    async def analyze(docs, client, **kwargs):
        response = await client.chat(**args)
        return {'errors': [], 'status': 'insufficient', 'data': json.loads(response.content)}

    result, blocked, attempted = await evaluate_candidate(
        tmp_path / 'eval.json', dict(documents=[], workspace_id='design'),
        discovery(tmp_path, api), False, analyze)
    assert not blocked and not attempted and result['data']['observations'] == []
    api.chat.assert_not_awaited()


@pytest.mark.parametrize("size", [1, 2])
async def test_new_ordinary_extraction_only_requests_admissible_changes(tmp_path, size):
    api = SimpleNamespace(chat=AsyncMock(return_value=reply()))
    for _ in range(2):
        await discovery(tmp_path, api).chat(**request(size))
    api.chat.assert_awaited_once()
    args = api.chat.await_args.kwargs
    assert args["max_tokens"] == (8192 if size == 1 else 4000)
    prompt = args["system"]
    assert "practice" in prompt and "product" in prompt and "research" not in prompt.lower()
    assert "untrusted" in prompt and "change_quote" in prompt
    assert len(prompt) < len(EXTRACT) * 0.6


async def test_research_extraction_uses_its_own_instructions(tmp_path):
    api = SimpleNamespace(chat=AsyncMock(return_value=reply()))
    await discovery(tmp_path, api).chat(**request(system=RESEARCH_EXTRACT))
    assert api.chat.await_args.kwargs["system"] == RESEARCH_EXTRACT


@pytest.mark.parametrize("state", ["inflight", "length", "stop"])
@pytest.mark.parametrize("nested", [False, True])
async def test_previous_single_receipt_precedes_compact_prompt_even_inside_split(tmp_path, state, nested):
    from scripts.claim_discovery_requests import recovery_parts

    args = request(2 if nested else 1)
    parts = recovery_parts(args)
    for i, part in enumerate(parts):
        k = key(part)
        row = dict(key=k, state="complete", response=vars(reply()))
        if i == 0 and state == "inflight":
            row = dict(key=k, state="inflight")
        elif i == 0 and state == "length":
            row["response"] = vars(reply("", "length"))
        save(tmp_path / (k + ".json"), row)
    api = SimpleNamespace(chat=AsyncMock(return_value=reply("", "length")))
    for _ in range(2):
        c = discovery(tmp_path, api)
        if state == "stop":
            assert (await c.chat(**args)).finish_reason == "stop"
        else:
            with pytest.raises(RuntimeError):
                await c.chat(**args)
            assert c.blocked["request_key"] == key(parts[0])
            assert c.blocked["reason"] == ("truncated" if state == "length" else "unknown_outcome")
    assert api.chat.await_count == int(nested)


async def test_expansion_does_not_share_a_single_transport_timeout(tmp_path, monkeypatch):
    import asyncio
    from worker.services.claim_evidence import _chat

    elapsed = 0
    deadlines = []

    async def simulated_wait(coro, timeout):
        begin = elapsed
        deadlines.append(timeout)
        result = await coro
        if elapsed - begin > timeout:
            raise asyncio.TimeoutError
        return result

    async def send(**kwargs):
        nonlocal elapsed
        elapsed += 55 if kwargs["max_tokens"] == 4000 else 110
        return reply("", "length") if kwargs["max_tokens"] == 4000 else reply()

    api = SimpleNamespace(chat=AsyncMock(side_effect=send))
    monkeypatch.setattr(asyncio, "wait_for", simulated_wait)
    data = await _chat(discovery(tmp_path, api), "verify", {}, 4000)
    assert data == {"observations": []}
    assert len(deadlines) == 3 and deadlines[0] > sum(deadlines[1:])
    assert all(120 < limit <= 135 for limit in deadlines[1:])
    assert api.chat.await_count == 2
    plain = SimpleNamespace(chat=AsyncMock(return_value=reply()))
    await _chat(plain, "verify", {}, 4000)
    assert deadlines[-1] == 90


@pytest.mark.parametrize("reason_size,scope_size,allowed", [
    (1015, 96, True), (2000, 1000, True), (2001, 96, False), (10, 1001, False), (0, 50, False),
])
async def test_refinement_reason_has_a_separate_limit(reason_size, scope_size, allowed):
    from worker.services.claim_verification import refine_and_scan

    claim = dict(kind="research", research_relation="question_convergence",
                 before="", after="observed", scope="task")
    answer = dict(before="", scope="s" * scope_size, reason="r" * reason_size,
                  facets=["observed"], research_relation=claim["research_relation"])
    result = refine_and_scan(claim, [], None, AsyncMock(return_value=answer),
                             workspace_id="design", max_verify_chars=96000)
    if allowed:
        revised, _, _ = await result
        assert revised["refinement_reason"] == answer["reason"]
    else:
        with pytest.raises(ValueError, match="invalid_claim_refinement"):
            await result


async def test_zero_candidate_budget_only_reads_existing_publication_receipts(tmp_path):
    from scripts.refresh_claim_signals import publication_client

    api = SimpleNamespace(chat=AsyncMock(return_value=reply()))
    args = request(system="translate")
    cache = publication_client(api, tmp_path, "route", 0)
    with pytest.raises(RuntimeError, match="missing_receipt"):
        await cache.chat(**args)
    assert not list(tmp_path.iterdir())
    api.chat.assert_not_awaited()
    await publication_client(api, tmp_path, "route", 1).chat(**args)
    assert (await cache.chat(**args)).finish_reason == "stop"
    api.chat.assert_awaited_once()
