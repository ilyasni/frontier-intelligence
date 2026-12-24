"""Контракт ручной проверки стека без обращения к сети и Docker."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest


@pytest.mark.skipif(os.name != "posix" or not shutil.which("make"), reason="requires POSIX make")
@pytest.mark.parametrize("failed", ["", "8090", "6333", "redis"])
def test_healthz_reports_every_probe_and_fails_on_any_error(tmp_path, failed):
    for name, body in {
        "curl": 'case "$*" in *".1:$FAILED/"*) exit 22;; esac',
        "docker": '[ "$FAILED" != redis ] && echo PONG',
    }.items():
        path = tmp_path / name
        path.write_text("#!/bin/sh\n" + body + "\n", encoding="utf-8")
        path.chmod(0o755)
    result = subprocess.run(
        ["make", "healthz"], cwd=Path(__file__).resolve().parents[1],
        env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "FAILED": failed},
        text=True, capture_output=True,
    )
    assert (result.returncode != 0) == bool(failed)
    for port, service in [("8090", "gpt2giga-proxy"), ("6333", "qdrant"), ("redis", "redis")]:
        assert f"{service}: {'FAIL' if failed == port else 'OK'}" in result.stdout
