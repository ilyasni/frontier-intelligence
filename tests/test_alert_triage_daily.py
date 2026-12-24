import importlib.util
import json
from pathlib import Path
import pytest

spec = importlib.util.spec_from_file_location('daily', Path(__file__).parents[1] / 'scripts/alert_triage_daily.py')
daily = importlib.util.module_from_spec(spec)
spec.loader.exec_module(daily)
SNAPSHOT = {'observed_at': '2026-11-18T10:00:00+00:00', 'alerts': [{'state': 'firing', 'labels': {'alertname': 'RedisBacklog', 'severity': 'warning'}, 'value': '24', 'activeAt': 'yesterday'}]}


def test_reconcile_updates_persisted_digest_without_resetting_delivery(tmp_path):
    daily.persist(tmp_path, '2026-11-18', 'send', '# Earlier: 0 alerts', SNAPSHOT)
    receipt = tmp_path / '2026-11-18.receipt.json'
    data = json.loads(receipt.read_text()); data['delivery'] = 'sent'
    daily.atomic_write(receipt, json.dumps(data))
    result = daily.persist(tmp_path, '2026-11-18', 'reconcile', 'Поздний backlog', SNAPSHOT)
    assert result['delivery'] == 'sent'
    text = (tmp_path / '2026-11-18.md').read_text()
    assert 'Поздний backlog' in text and 'RedisBacklog' in text
    assert text.count(daily.START) == 1


def test_baseline_is_provisional_and_does_not_overwrite_final(tmp_path):
    assert daily.persist(tmp_path, '2026-11-18', 'baseline', snapshot=SNAPSHOT)['report'] == 'provisional'
    daily.persist(tmp_path, '2026-11-18', 'skip', 'Final narrative', SNAPSHOT)
    before = (tmp_path / '2026-11-18.md').read_bytes()
    daily.persist(tmp_path, '2026-11-18', 'baseline', snapshot=SNAPSHOT)
    assert (tmp_path / '2026-11-18.md').read_bytes() == before


def test_snapshot_failure_preserves_previous_report(tmp_path, monkeypatch):
    daily.persist(tmp_path, '2026-11-18', 'skip', 'Final', SNAPSHOT)
    before = (tmp_path / '2026-11-18.md').read_bytes()
    def fail(): raise OSError('prometheus unavailable')
    monkeypatch.setattr(daily, 'read_snapshot', fail)
    with pytest.raises(OSError): daily.persist(tmp_path, '2026-11-18', 'reconcile', 'late')
    assert (tmp_path / '2026-11-18.md').read_bytes() == before


def test_delivery_timeout_never_replays(tmp_path, monkeypatch):
    monkeypatch.setattr(daily, 'read_snapshot', lambda: SNAPSHOT)
    calls = []
    def run(args, **kwargs):
        from types import SimpleNamespace
        calls.append(args)
        if args[1] == 'ps': return SimpleNamespace(stdout='admin-id\n')
        raise daily.subprocess.TimeoutExpired(args, 90)
    monkeypatch.setattr(daily.subprocess, 'run', run)
    with pytest.raises(daily.subprocess.TimeoutExpired):
        daily.deliver(tmp_path, '2026-11-18', 'send', 'Report', repo='/unused')
    with pytest.raises(RuntimeError, match='unknown'):
        daily.deliver(tmp_path, '2026-11-18', 'send', 'Report again', repo='/unused')
    assert len(calls) == 2
    daily.deliver(tmp_path, '2026-11-18', 'reconcile', 'Late event', repo='/unused')
    assert len(calls) == 2


def test_skip_cannot_hide_new_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(daily, 'read_snapshot', lambda: SNAPSHOT)
    with pytest.raises(RuntimeError, match='new firing'):
        daily.deliver(tmp_path, '2026-11-18', 'skip', 'No alerts at initial cutoff', repo='/unused')
    assert 'RedisBacklog' in (tmp_path / '2026-11-18.md').read_text()


def test_repeated_send_preserves_original_report(tmp_path, monkeypatch):
    monkeypatch.setattr(daily, 'read_snapshot', lambda: SNAPSHOT)
    daily.persist(tmp_path, '2026-11-18', 'send', 'Original', SNAPSHOT)
    receipt = tmp_path / '2026-11-18.receipt.json'
    data = json.loads(receipt.read_text()); data['delivery'] = 'sent'
    daily.atomic_write(receipt, json.dumps(data))
    before = (tmp_path / '2026-11-18.md').read_bytes()
    with pytest.raises(RuntimeError, match='reconcile'):
        daily.deliver(tmp_path, '2026-11-18', 'send', 'Replacement', repo='/unused')
    assert (tmp_path / '2026-11-18.md').read_bytes() == before


def test_reconcile_strips_all_old_snapshot_sections(tmp_path):
    stale = daily.START + '\nold\n' + daily.END
    daily.persist(tmp_path, '2026-11-18', 'send', 'Original\n' + stale, SNAPSHOT)
    daily.persist(tmp_path, '2026-11-18', 'reconcile', 'Appendix\n' + stale, SNAPSHOT)
    assert (tmp_path / '2026-11-18.md').read_text().count(daily.START) == 1


def test_historical_live_reconcile_is_rejected_before_network(tmp_path):
    import subprocess, sys
    result = subprocess.run([sys.executable, daily.__file__, '--mode', 'reconcile', '--slot', '2000-01-01', '--repo', str(tmp_path)], capture_output=True, text=True)
    assert result.returncode != 0 and 'restore history separately' in result.stderr
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("confirmation", ["FRONTIER_NTFY_SENT", "UNSENT diagnostic contains SENT"])
def test_daily_message_priority_action_persistence_and_exact_receipt(tmp_path, monkeypatch, confirmation):
    import contextlib
    import io
    import sys
    from types import SimpleNamespace
    from admin.backend.services import ntfy_alerts

    monkeypatch.setattr(daily, "read_snapshot", lambda: SNAPSHOT)
    sent = []

    async def notify(text, **headers):
        sent.append((text, headers))
        return True

    monkeypatch.setattr(ntfy_alerts, "send_ntfy_alert_message", notify)
    def docker(args, **kwargs):
        if args[1] == "ps":
            return SimpleNamespace(stdout="container\n")
        assert args[1:6] == ["exec", "-i", "container", "python", "-c"]
        assert json.loads((tmp_path / "2026-11-18.receipt.json").read_text())["delivery"] == "unknown"
        with monkeypatch.context() as patch, contextlib.redirect_stdout(io.StringIO()) as output:
            patch.setattr(sys, "stdin", io.StringIO(kwargs["input"]))
            patch.setattr(sys, "argv", ["-c", args[-1]])
            exec(compile(args[-2], "<digest sender>", "exec"), {})
        assert output.getvalue().strip() == "FRONTIER_NTFY_SENT"
        return SimpleNamespace(returncode=0, stdout=confirmation)

    monkeypatch.setattr(daily.subprocess, "run", docker)
    def deliver():
        daily.deliver(tmp_path, "2026-11-18", "send", "Разбор 🟠" * 1500, repo="/unused")
    if confirmation == "FRONTIER_NTFY_SENT":
        deliver()
        expected = "sent"
    else:
        with pytest.raises(RuntimeError, match="unconfirmed"):
            deliver()
        expected = "unknown"
    assert json.loads((tmp_path / "2026-11-18.receipt.json").read_text())["delivery"] == expected
    assert len(sent) == 1
    text, headers = sent[0]
    assert headers == {"title":"Frontier · разбор за день", "priority":"low"}
    assert "RedisBacklog:" in text and len(text.encode()) <= 3800
    with pytest.raises(RuntimeError):
        deliver()
    assert len(sent) == 1


def test_daily_write_failure_aborts_before_docker(tmp_path, monkeypatch):
    monkeypatch.setattr(daily, "read_snapshot", lambda: SNAPSHOT)
    def failed(*args):
        raise OSError("read only")
    monkeypatch.setattr(daily, "atomic_write", failed)
    monkeypatch.setattr(daily.subprocess, "run", lambda *a, **k: pytest.fail("unexpected delivery"))
    with pytest.raises(OSError, match="read only"):
        daily.deliver(tmp_path, "2026-11-18", "send", "Разбор", repo="/unused")


def test_cli_rejects_invalid_mode_before_delivery(tmp_path):
    import sys, subprocess
    completed = subprocess.run([sys.executable, daily.__file__, "--repo", str(tmp_path), "--mode", "sned"],
                               capture_output=True, text=True)
    assert completed.returncode == 2 and "invalid choice" in completed.stderr
    assert not list(tmp_path.iterdir())


def test_daily_report_keeps_resolved_diagnostics_with_source_and_reason():
    snapshot = {
        'observed_at': SNAPSHOT['observed_at'], 'alerts': [],
        'diagnostics': [
            {'alertname': 'FrontierSourceDatelessRatioJumped', 'source_id': 'docs', 'workspace': 'ai'},
            {'alertname': 'FrontierOpenRouterVisionFallbackBurst', 'task': 'vision', 'reason': 'upstream_5xx'},
        ],
    }
    text = daily.render(snapshot)
    assert 'Источники без дат: ai / docs' in text
    assert 'Переключения OpenRouter Vision: vision / upstream_5xx' in text
    assert 'Переключения OpenRouter Text' not in text


def test_send_includes_closed_diagnostics_on_a_quiet_day(tmp_path, monkeypatch):
    from types import SimpleNamespace
    snapshot = dict(SNAPSHOT, alerts=[], diagnostics=[{'alertname': 'FrontierWormsoftFallbackBurst', 'reason': 'timeout'}])
    monkeypatch.setattr(daily, 'read_snapshot', lambda: snapshot)
    messages = []
    def run(args, **kwargs):
        if args[1] == 'ps':
            return SimpleNamespace(stdout='admin-id')
        messages.append(kwargs['input'])
        return SimpleNamespace(stdout='FRONTIER_NTFY_SENT', returncode=0)
    monkeypatch.setattr(daily.subprocess, 'run', run)
    daily.deliver(tmp_path, '2026-11-18', 'send', 'Сверка', repo='/unused')
    assert len(messages) == 1
    assert 'Переключения Wormsoft: timeout' in messages[0]
