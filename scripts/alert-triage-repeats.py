#!/usr/bin/env python3
"""Серии повторяющихся алертов по дайджестам triage → черновики issue.

Читает `docs/ops/alert-digests/<YYYY-MM-DD>.md`, берёт заголовки `### <alertname> · …`
из раздела «Горит сейчас» и считает, сколько дайджестов подряд алерт в нём присутствует.
Серия рвётся только дайджестом, в котором алерта нет: дни без дайджеста (станция была
выключена) серию не ломают. Для серий длиной ≥ --min-days, живых на последнюю дату, пишет
черновик issue по шаблону task-intake в --out. Имя файла — дата начала серии плюс slug,
поэтому повторный прогон перезаписывает тот же черновик, а не плодит новые.

Только stdlib. Без сети. Ничего не удаляет.

    python3 scripts/alert-triage-repeats.py --report
    python3 scripts/alert-triage-repeats.py --min-days 3
"""
from __future__ import annotations

import argparse
import pathlib
import re
import sys

DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.md$")
H3_RE = re.compile(r"^### (.+?)\s*$")
FIELD_RE = re.compile(r"^- \*\*(Что|Данные|Вероятная причина|Действие)\*\*:\s*(.*?)\s*$")
ALERT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
SECTION_FIRING = "## Горит сейчас"

FIELD_KEYS = {"Что": "what", "Данные": "data", "Вероятная причина": "cause", "Действие": "action"}


def parse_digest(text: str) -> list[dict]:
    """Алерты из раздела «Горит сейчас». Pending помечается, но не выбрасывается."""
    entries: list[dict] = []
    in_section = False
    current: dict | None = None
    for line in text.splitlines():
        if line.startswith("## "):
            in_section = line.startswith(SECTION_FIRING)
            current = None
            continue
        if not in_section:
            continue
        m = H3_RE.match(line)
        if m:
            parts = [p.strip().strip("`") for p in m.group(1).split(" · ")]
            name = parts[0]
            if not ALERT_RE.match(name):
                current = None
                continue
            severity = parts[1].lower() if len(parts) > 1 else ""
            current = {
                "alertname": name,
                "severity": severity.replace("(pending)", "").strip(),
                "pending": "pending" in severity,
                "scope": " · ".join(parts[2:]) if len(parts) > 2 else "",
                "what": "", "data": "", "cause": "", "action": "",
            }
            entries.append(current)
            continue
        m = FIELD_RE.match(line)
        if m and current is not None:
            current[FIELD_KEYS[m.group(1)]] = m.group(2)
    return entries


def load_digests(digest_dir: pathlib.Path) -> dict[str, list[dict]]:
    digests: dict[str, list[dict]] = {}
    for path in sorted(digest_dir.glob("*.md")):
        m = DATE_RE.match(path.name)
        if not m:
            continue
        digests[m.group(1)] = parse_digest(path.read_text(encoding="utf-8", errors="replace"))
    return digests


def streaks(digests: dict[str, list[dict]], include_pending: bool = False) -> list[dict]:
    """Все серии по alertname. Серия — подряд идущие дайджесты, где алерт горит."""
    dates = sorted(digests)
    present: dict[str, dict[str, dict]] = {}
    for date in dates:
        for entry in digests[date]:
            if entry["pending"] and not include_pending:
                continue
            present.setdefault(entry["alertname"], {})[date] = entry
    result: list[dict] = []
    for name, by_date in present.items():
        run: list[str] = []
        for date in dates:
            if date in by_date:
                run.append(date)
                continue
            if run:
                result.append(_streak(name, run, by_date))
                run = []
        if run:
            result.append(_streak(name, run, by_date))
    result.sort(key=lambda s: (s["end"], s["days"]), reverse=True)
    return result


def _streak(name: str, run: list[str], by_date: dict[str, dict]) -> dict:
    last = by_date[run[-1]]
    scopes = sorted({by_date[d]["scope"] for d in run if by_date[d]["scope"]})
    return {
        "alertname": name,
        "start": run[0],
        "end": run[-1],
        "days": len(run),
        "severity": last["severity"],
        "scopes": scopes,
        "last": last,
    }


def slugify(name: str) -> str:
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "-", name)
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def alert_location(alerts_file: pathlib.Path | None, name: str) -> str:
    if alerts_file is None or not alerts_file.exists():
        return "—"
    for lineno, line in enumerate(alerts_file.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
        if re.match(rf"^\s*-?\s*alert:\s*{re.escape(name)}\s*$", line):
            return f"{alerts_file.as_posix()}:{lineno}"
    return alerts_file.as_posix()


def draft(streak: dict, location: str) -> str:
    last = streak["last"]
    scope = last["scope"] or "—"
    if len(streak["scopes"]) > 1:
        scope += f" (формулировок scope за серию: {len(streak['scopes'])})"
    return (
        f"Разобрать `{streak['alertname']}`: горит {streak['days']} дайджестов подряд "
        f"({streak['start']} … {streak['end']}, {streak['severity'] or 'severity ?'})\n\n"
        f"**Файлы:** {location}; scope: {scope}\n"
        f"**Готово, когда:** алерт отсутствует в `now_firing` три дайджеста подряд, "
        f"`promtool check rules prometheus/alerts.yml` зелёный, "
        f"`pytest tests/test_alert_rules_contract.py -q` зелёный\n"
        f"**Оценка диффа:** — (заполнить после диагноза)\n"
        f"**Почему сейчас:** повторяется без действия с {streak['start']}\n\n"
        f"## Последний диагноз ({streak['end']})\n\n"
        f"- **Что**: {last['what'] or '—'}\n"
        f"- **Вероятная причина**: {last['cause'] or '—'}\n"
        f"- **Действие из дайджеста**: {last['action'] or '—'}\n\n"
        f"_Черновик сгенерирован `scripts/alert-triage-repeats.py`; issue заводит человек "
        f"после прочтения. В гейт «десять задач за две недели» не засчитывается до просмотра._\n"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--digests", type=pathlib.Path, default=pathlib.Path("docs/ops/alert-digests"))
    parser.add_argument("--out", type=pathlib.Path, default=pathlib.Path("docs/ops/issue-drafts"))
    parser.add_argument("--alerts-file", type=pathlib.Path, default=pathlib.Path("prometheus/alerts.yml"))
    parser.add_argument("--min-days", type=int, default=3, help="минимальная длина живой серии для черновика")
    parser.add_argument("--include-pending", action="store_true", help="считать pending горящим")
    parser.add_argument("--report", action="store_true", help="только напечатать все серии, файлов не писать")
    args = parser.parse_args(argv)

    digests = load_digests(args.digests)
    if not digests:
        print(f"нет дайджестов в {args.digests}", file=sys.stderr)
        return 1
    latest = max(digests)
    all_streaks = streaks(digests, include_pending=args.include_pending)

    if args.report:
        print(f"дайджестов: {len(digests)} ({min(digests)} … {latest})")
        for s in all_streaks:
            live = "LIVE" if s["end"] == latest else "    "
            print(f"{live} {s['days']:3d}д {s['start']} … {s['end']}  {s['alertname']} [{s['severity']}]")
        return 0

    live = [s for s in all_streaks if s["end"] == latest and s["days"] >= args.min_days]
    if not live:
        print(f"живых серий длиной ≥ {args.min_days} на {latest} нет")
        return 0
    args.out.mkdir(parents=True, exist_ok=True)
    for s in live:
        path = args.out / f"{s['start']}-{slugify(s['alertname'])}.md"
        path.write_text(draft(s, alert_location(args.alerts_file, s["alertname"])), encoding="utf-8")
        print(f"{path.as_posix()}  ({s['days']}д, {s['severity']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
