"""Тесты детектора серий алертов по дайджестам triage (scripts/alert-triage-repeats.py)."""
from __future__ import annotations

import importlib.util
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "alert-triage-repeats.py"

spec = importlib.util.spec_from_file_location("alert_triage_repeats", SCRIPT)
mod = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(mod)

pytestmark = pytest.mark.unit


def _digest(*alerts: tuple[str, str, str], pending: tuple[str, ...] = ()) -> str:
    lines = ["# Frontier · разбор алертов", "", "## TL;DR", "текст", "", "## Горит сейчас (N)"]
    for name, sev, scope in alerts:
        lines += [
            f"### {name} · {sev} · {scope}",
            "- **Что**: что-то горит.",
            "- **Данные**: 0.034 при базе 0.012.",
            f"- **Вероятная причина**: причина {name}.",
            f"- **Действие**: действие {name}.",
            "",
        ]
    for name in pending:
        lines += [f"### {name} · warning (PENDING) · ws", "- **Что**: дозревает.", ""]
    lines += ["## Отгремело за 24ч (0)", "- ничего", "", "## Чисто", "- всё"]
    return "\n".join(lines) + "\n"


def test_parse_digest_reads_only_firing_section_and_fields():
    text = _digest(("FrontierA", "warning", "disruption (job_kind=x)"), pending=("FrontierP",))
    text += "\n### FrontierGhost · info · ws\n"  # после «Горит сейчас» — не считается
    entries = mod.parse_digest(text)
    assert [e["alertname"] for e in entries] == ["FrontierA", "FrontierP"]
    a = entries[0]
    assert a["severity"] == "warning" and a["pending"] is False
    assert a["scope"] == "disruption (job_kind=x)"
    assert a["cause"] == "причина FrontierA." and a["action"] == "действие FrontierA."
    assert entries[1]["pending"] is True and entries[1]["severity"] == "warning"


def test_non_alert_headers_are_ignored():
    text = "## Горит сейчас (1)\n### Корень: отказ DNS на хосте\n- **Что**: x\n"
    assert mod.parse_digest(text) == []


def test_streak_breaks_only_on_digest_without_alert(tmp_path: pathlib.Path):
    d = tmp_path / "digests"
    d.mkdir()
    (d / "2026-09-01.md").write_text(_digest(("FrontierA", "warning", "ws"), ("FrontierB", "info", "ws")), encoding="utf-8")
    (d / "2026-09-02.md").write_text(_digest(("FrontierA", "warning", "ws")), encoding="utf-8")
    # 03.09 дайджеста нет — станция выключена, серия A не рвётся
    (d / "2026-09-04.md").write_text(_digest(("FrontierA", "warning", "ws"), ("FrontierB", "info", "ws")), encoding="utf-8")
    (d / "notes.md").write_text("не дайджест", encoding="utf-8")
    digests = mod.load_digests(d)
    assert sorted(digests) == ["2026-09-01", "2026-09-02", "2026-09-04"]
    by_name = {(s["alertname"], s["start"]): s for s in mod.streaks(digests)}
    assert by_name[("FrontierA", "2026-09-01")]["days"] == 3
    assert by_name[("FrontierA", "2026-09-01")]["end"] == "2026-09-04"
    assert by_name[("FrontierB", "2026-09-01")]["days"] == 1
    assert by_name[("FrontierB", "2026-09-04")]["days"] == 1


def test_pending_not_counted_unless_asked(tmp_path: pathlib.Path):
    d = tmp_path / "digests"
    d.mkdir()
    (d / "2026-09-01.md").write_text(_digest(pending=("FrontierP",)), encoding="utf-8")
    digests = mod.load_digests(d)
    assert mod.streaks(digests) == []
    assert mod.streaks(digests, include_pending=True)[0]["alertname"] == "FrontierP"


def test_main_writes_draft_named_by_streak_start(tmp_path: pathlib.Path, capsys):
    d = tmp_path / "digests"
    d.mkdir()
    for day in ("2026-09-01", "2026-09-02", "2026-09-03"):
        (d / f"{day}.md").write_text(_digest(("FrontierNoNewPosts", "critical", "auto_hmi")), encoding="utf-8")
    (d / "2026-09-03.md").write_text(
        _digest(("FrontierNoNewPosts", "critical", "auto_hmi"), ("FrontierFresh", "warning", "ws")), encoding="utf-8"
    )
    alerts = tmp_path / "alerts.yml"
    alerts.write_text("groups:\n  - rules:\n      - alert: FrontierNoNewPosts\n        expr: up\n", encoding="utf-8")
    out = tmp_path / "drafts"
    rc = mod.main(["--digests", str(d), "--out", str(out), "--alerts-file", str(alerts), "--min-days", "3"])
    assert rc == 0
    files = sorted(p.name for p in out.glob("*.md"))
    assert files == ["2026-09-01-frontier-no-new-posts.md"]
    body = (out / files[0]).read_text(encoding="utf-8")
    assert "горит 3 дайджестов подряд" in body
    assert "alerts.yml:3" in body
    assert "**Готово, когда:**" in body and "**Почему сейчас:**" in body
    assert "причина FrontierNoNewPosts" in body
    # повторный прогон перезаписывает тот же файл, новых не появляется
    assert mod.main(["--digests", str(d), "--out", str(out), "--alerts-file", str(alerts)]) == 0
    assert sorted(p.name for p in out.glob("*.md")) == files


def test_report_mode_writes_nothing(tmp_path: pathlib.Path, capsys):
    d = tmp_path / "digests"
    d.mkdir()
    (d / "2026-09-01.md").write_text(_digest(("FrontierA", "warning", "ws")), encoding="utf-8")
    out = tmp_path / "drafts"
    assert mod.main(["--digests", str(d), "--out", str(out), "--report"]) == 0
    assert not out.exists()
    assert "LIVE   1д 2026-09-01 … 2026-09-01  FrontierA [warning]" in capsys.readouterr().out
