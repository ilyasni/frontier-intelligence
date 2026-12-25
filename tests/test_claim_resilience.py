"""Воспроизведение смены рейтинга, аварийного экспорта и больших пакетов."""
from datetime import datetime, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from scripts import refresh_claim_signals as signals
from scripts.claim_discovery_requests import CHANGE_EXTRACT, DiscoveryClient
from scripts.export_claim_metrics import export
from scripts.shadow_claim_evidence import digest, save
from worker.services.claim_evidence import EXTRACT


@pytest.fixture
def discovery_run(tmp_path, monkeypatch):
    # Полный путь snapshot → проверка перед записью → экспорт. На границах
    # подменены БД, Qdrant и ответы внешних сервисов.
    db = MagicMock()
    session = db.return_value.__aenter__.return_value
    rows = MagicMock()
    rows.scalar_one.return_value = datetime.now(timezone.utc)
    rows.mappings.return_value.all.return_value = [
        dict(id='owned', workspace_id='design', doc_ids=['p'], signal_key=signals.PREFIX+'x',
             explainability={'claim_evidence': {'id': 'x'}}),
        *[dict(id=str(n), workspace_id='design', doc_ids=['p']) for n in range(3)],
    ]
    session.execute = AsyncMock(return_value=rows)
    session.commit = AsyncMock()
    source = dict(id='p', workspace_id='design', source_id='s', content='paper',
                  published_at=rows.scalar_one.return_value, relevance_score=1, source_score=0.1,
                  tags=[], extra={'url': 'https://example.org/a'})
    current = [{**source, 'source_score': 0.9}]
    qdrant = AsyncMock()
    qdrant.fetch_documents.return_value = [{'payload': {'post_id': 'p'}, 'vector': [1]}]
    monkeypatch.setattr(signals, 'AsyncSession', db)
    monkeypatch.setattr(signals, 'get_engine', lambda: None)
    monkeypatch.setattr(signals, 'get_client', lambda: None)
    monkeypatch.setattr(signals, 'QdrantFrontierClient', lambda: qdrant)
    monkeypatch.setattr(signals, 'source_rows', AsyncMock(side_effect=[[source], current]))
    monkeypatch.setattr(signals, 'owned_binding', AsyncMock(return_value='stable'))
    monkeypatch.setattr(signals.sc, '_cluster_settings', AsyncMock(return_value={}))
    monkeypatch.setattr(signals, 'collect', lambda *_: {})
    monkeypatch.setattr(signals, 'build_pairs', lambda *a, **k: dict(candidates=[], research_retrieval={}))
    monkeypatch.setattr(signals, 'LLMRouterClient', lambda **_: AsyncMock())
    monkeypatch.setattr(signals, '_route_fingerprint', AsyncMock(return_value='route'))
    blocked = (None, dict(reason='truncated', request_key='same'), False)
    monkeypatch.setattr(signals, 'evaluate_candidate', AsyncMock(side_effect=[
        (dict(status='insufficient', claims=[], errors=[]), None, False),
        blocked, blocked, (None, dict(reason='batch_limit', request_key='next'), False)]))
    save(tmp_path / 'reviewed-publications.json', [])
    args = SimpleNamespace(apply=True, workspaces=['design'], state_dir=tmp_path,
                           metrics_run_id='this-run', max_new_candidates=0, max_pairs=0)
    return args, current, session


async def test_rating_refresh_keeps_the_publication_transaction(discovery_run):
    args, current, session = discovery_run
    report = await signals.locked_run(args)
    session.commit.assert_awaited_once()
    assert report['source_score_changed'] is True
    assert export(args.state_dir / 'latest.json', args.state_dir, 'this-run')
    assert 'frontier_claim_discovery_attempt_incomplete 0\n' in (
        args.state_dir / 'frontier_claim_discovery.prom').read_text()


@pytest.mark.parametrize('delta', [
    {'content': 'edited'}, {'extra': {'url': 'https://example.org/b'}},
    {'source_id': 'other'}, {'workspace_id': 'auto_hmi'}, {'relevance_score': 0},
    {'tags': ['changed']}, {'published_at': None}, {'id': 'another'}, None,
])
async def test_changed_evidence_still_aborts_and_exports_this_attempt(discovery_run, delta):
    args, current, session = discovery_run
    if delta is None:
        current.clear()
    else:
        current[0].update(delta)
    root = args.state_dir
    latest = root / 'latest.json'
    save(latest, dict(metrics_run_id='previous', apply=True, errors=8, deferred=9,
                      blocked_candidates=7, blocked_requests=6))
    original = latest.read_bytes()
    with pytest.raises(ValueError, match='source_changed_before_publication'):
        await signals.locked_run(args)
    session.commit.assert_not_awaited()
    assert latest.read_bytes() == original
    assert export(latest, root, 'this-run')
    data = (root / 'frontier_claim_discovery.prom').read_text()
    assert 'frontier_claim_discovery_blocked_requests 1\n' in data
    assert 'frontier_claim_discovery_blocked_candidates 2\n' in data
    assert 'frontier_claim_discovery_deferred_candidates 3\n' in data
    assert 'frontier_claim_discovery_analysis_errors 0\n' in data
    assert 'frontier_claim_discovery_attempt_incomplete 1\n' in data
    assert not export(latest, root, 'other')
    assert (root / 'frontier_claim_discovery.prom').read_text() == data


def package(docs):
    return dict(system=EXTRACT, user=json.dumps(dict(workspace_id='design', documents=docs),
                                                ensure_ascii=False, sort_keys=True),
                task='mcp_synthesis', max_tokens=4000)


def recorded(root, args, state='complete', finish='stop'):
    key = digest(dict(route='route', request=args))
    save(root / (key + '.json'), dict(key=key, state=state,
         response=dict(finish_reason=finish, content='{"observations":[]}' if finish == 'stop' else '')))
    return key


def client(root, api, available=True):
    obj = DiscoveryClient(api, root, 'route')
    obj.available = available
    return obj


def large_docs():
    return [dict(id=str(i // 2), chunk_index=i % 2, chunk_count=2, content='я' * size)
            for i, size in enumerate([16000, 1000, 16000, 1348])]


@pytest.mark.parametrize('prior_length', [False, True])
async def test_large_batch_skips_full_send_resumes_in_order_and_replays_offline(tmp_path, prior_length):
    docs = large_docs()
    args = package(docs)
    if prior_length:
        recorded(tmp_path, {**args, 'system': CHANGE_EXTRACT}, finish='length')
    sent = []

    async def send(**kwargs):
        part = json.loads(kwargs['user'])['documents']
        sent.append(part)
        items = [dict(doc_id=d['id'], chunk=d['chunk_index']) for d in part]
        return SimpleNamespace(finish_reason='stop', content=json.dumps(dict(observations=items)))

    api = SimpleNamespace(chat=send)
    first = client(tmp_path, api)
    with pytest.raises(RuntimeError, match='batch_limit'):
        await first.chat(**args)
    assert sent == [[docs[0]], [docs[1]]]
    for available in (True, False):
        out = await client(tmp_path, api, available).chat(**args)
        assert json.loads(out.content)['observations'] == [
            {'doc_id': '0', 'chunk': 0}, {'doc_id': '0', 'chunk': 1},
            {'doc_id': '1', 'chunk': 0}, {'doc_id': '1', 'chunk': 1}]
    assert sent == [[d] for d in docs]


@pytest.mark.parametrize('system', [EXTRACT, CHANGE_EXTRACT], ids=['original', 'compact'])
@pytest.mark.parametrize('state', ['inflight', 'complete'])
async def test_large_batch_respects_existing_whole_receipt(tmp_path, system, state):
    args = package(large_docs())
    key = recorded(tmp_path, {**args, 'system': system}, state)
    api = SimpleNamespace(chat=AsyncMock())
    c = client(tmp_path, api)
    if state == 'complete':
        assert (await c.chat(**args)).finish_reason == 'stop'
    else:
        with pytest.raises(RuntimeError, match='unknown_previous'):
            await c.chat(**args)
        assert c.blocked == dict(reason='unknown_outcome', request_key=key)
    api.chat.assert_not_awaited()


async def test_pre_split_does_not_skip_an_inflight_half(tmp_path):
    docs = large_docs()
    key = recorded(tmp_path, package(docs[:2]), state='inflight')
    api = SimpleNamespace(chat=AsyncMock())
    c = client(tmp_path, api)
    with pytest.raises(RuntimeError, match='unknown_previous'):
        await c.chat(**package(docs))
    assert c.blocked == dict(reason='unknown_outcome', request_key=key)
    api.chat.assert_not_awaited()


@pytest.mark.parametrize('previous_truncations', [False, True])
async def test_multiple_large_batches_share_the_send_cap_and_survive_restart(tmp_path, previous_truncations):
    api = SimpleNamespace(chat=AsyncMock(return_value=SimpleNamespace(
        finish_reason='stop', content='{"observations":[]}')))
    docs = [dict(id=str(n), content='x' * 9000) for n in range(4)]
    first, second = package(docs[:2]), package(docs[2:])
    if previous_truncations:
        for args in (first, second):
            recorded(tmp_path, {**args, 'system': CHANGE_EXTRACT}, finish='length')
    c = client(tmp_path, api)
    await c.chat(**first)
    with pytest.raises(RuntimeError, match='batch_limit'):
        await c.chat(**second)
    assert api.chat.await_count == 2
    c = client(tmp_path, api)
    await c.chat(**first)
    await c.chat(**second)
    assert [json.loads(a.kwargs['user'])['documents'] for a in api.chat.await_args_list] == [
        [d] for d in docs]
    assert all(a.kwargs['max_tokens'] == 8192 for a in api.chat.await_args_list)


async def test_failed_commit_does_not_report_draft_publications(discovery_run, monkeypatch):
    args, current, session = discovery_run
    session.commit.side_effect = RuntimeError('transaction aborted')
    monkeypatch.setattr(signals, 'publish_records', AsyncMock(return_value=['draft']))
    with pytest.raises(RuntimeError, match='transaction aborted'):
        await signals.locked_run(args)
    assert not (args.state_dir / 'latest.json').exists()
    assert export(args.state_dir / 'latest.json', args.state_dir, 'this-run')
    attempt = json.loads((args.state_dir / 'latest-attempt.json').read_text())
    assert attempt['published'] == 0
    assert attempt['attempt_incomplete'] is True
    report = json.loads(next((args.state_dir / 'runs').glob('*/report.json')).read_text())
    assert report['published_ids'] == []
    assert report['errors'] == []
    assert report['failure_type'] == 'RuntimeError'


async def test_large_batch_never_replaces_a_missing_receipt_with_smaller_paid_calls(tmp_path):
    api = SimpleNamespace(chat=AsyncMock())
    c = client(tmp_path, api)
    c.cache_only = True
    with pytest.raises(RuntimeError, match='missing_receipt'):
        await c.chat(**package(large_docs()))
    assert c.blocked['reason'] == 'missing_receipt'
    api.chat.assert_not_awaited()
