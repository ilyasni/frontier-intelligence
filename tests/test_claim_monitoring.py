"""Проверка экспорта статуса необязательного systemd-таймера без рабочего systemd."""
import os
import json
import shutil
from pathlib import Path
import subprocess

import pytest


@pytest.mark.skipif(os.name != "posix", reason="Linux host exporter")
@pytest.mark.parametrize("state,expected", [
    ("failed", "1"), ("inactive", "0"), ("activating", "0"), ("unavailable", None),
])
def test_host_exporter_detects_claim_failure_without_breaking_other_metrics(tmp_path, state, expected):
    root = Path(__file__).resolve().parents[1]
    script = (root / "scripts/export-analysis-freshness.sh").read_text(encoding="utf-8")
    (tmp_path / "docs/ops/alert-digests").mkdir(parents=True)
    for binary, body in {
        "docker": "exit 0",
        "systemctl": 'test "$STATE" != unavailable || exit 1\necho LoadState=loaded\necho ActiveState=$STATE',
    }.items():
        path = tmp_path / binary
        path.write_text("#!/bin/sh\n" + body + "\n", encoding="utf-8")
        path.chmod(0o755)
    subprocess.run(
        ["bash"], input=script.replace("PROJECT_DIR=/opt/frontier-intelligence", 'PROJECT_DIR="$PWD"'),
        text=True, cwd=tmp_path, check=True,
        env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "STATE": state},
    )
    output = (tmp_path / "prometheus/textfile/frontier_analysis.prom").read_text()
    assert "# TYPE frontier_analysis_rows_total gauge" in output
    metric = "frontier_claim_discovery_failed"
    if expected is None:
        assert metric not in output
    else:
        assert f"{metric} {expected}" in output.splitlines()


@pytest.mark.skipif(os.name != "posix", reason="Linux host exporter")
@pytest.mark.parametrize("status,fresh,lifecycle", [
    (0, True, False), (1, True, False), (2, True, False), (1, False, False),
    (1, True, True), (125, False, False), (137, True, False),
])
def test_wrapper_exports_only_its_own_report_and_preserves_exit_code(tmp_path, status, fresh, lifecycle):
    root = Path(__file__).resolve().parents[1]
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    for name in ("compose-profiles.sh", "claim_length_recovery.py", "export_claim_metrics.py"):
        if (root / "scripts" / name).exists():
            shutil.copy(root / "scripts" / name, scripts)
    state = tmp_path / "state"
    state.mkdir()
    script = (root / "scripts/run_claim_signals.sh").read_text()
    runner = scripts / "run_claim_signals.sh"
    runner.write_text(script.replace("/var/lib/frontier-claim-signals", str(state)))
    output = tmp_path / "prometheus/textfile/frontier_claim_discovery.prom"
    output.parent.mkdir(parents=True)
    output.write_text("unchanged")
    (state / "latest.json").write_text(json.dumps(dict(
        metrics_run_id="stale", blocked_requests=22, blocked_candidates=44, deferred=44, errors=3)))
    docker = tmp_path / "docker"
    docker.write_text("""#!/usr/bin/env python3
import json, os, sys
if 'config' in sys.argv:
    print('admin')
    sys.exit(0)
if os.environ['FRESH'] == 'True' and '--lifecycle-only' not in sys.argv:
    token = sys.argv[sys.argv.index('--metrics-run-id') + 1] if '--metrics-run-id' in sys.argv else ''
    killed = os.environ['STATUS'] == '137'
    with open('state/latest-attempt.json' if killed else 'state/latest.json', 'w') as stream:
        json.dump(dict(metrics_run_id=token, apply=True, blocked_requests=1, blocked_candidates=2,
                       deferred=4, completed=5, errors=int(os.environ['STATUS']=='1'),
                       attempt_incomplete=killed), stream)
sys.exit(int(os.environ['STATUS']))
""")
    docker.chmod(0o755)
    result = subprocess.run(
        ["bash", str(runner), "--apply"] + (["--lifecycle-only"] if lifecycle else []),
        cwd=tmp_path, env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}",
                           "FRESH": str(fresh), "STATUS": str(status)})
    assert result.returncode == status
    data = output.read_text()
    if fresh and not lifecycle:
        assert "frontier_claim_discovery_deferred_candidates 4\n" in data
        assert f"frontier_claim_discovery_analysis_errors {int(status == 1)}\n" in data
        if status == 137:
            assert 'frontier_claim_discovery_attempt_incomplete 1\n' in data
    else:
        assert data == "unchanged"
