"""Проверка экспорта статуса необязательного systemd-таймера без рабочего systemd."""
import os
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
