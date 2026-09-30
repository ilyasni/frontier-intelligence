#!/usr/bin/env python3
"""Дешёвый разбор алертов: бандл + runbook + память инцидентов → дайджест через брокер.

Эксперимент этапа 1 главы 35 second_brain: тот же каркас дайджеста, что у штатного
прогона Claude Code, но модель — GLM-5.3-Flash у polza (или wormsoft) через брокер
model-routing на CT162. Подписку не тратит. Команд на сервере не выполняет: всё, что модель
знает, лежит в бандле и в переданных файлах контекста, поэтому «Данные» в дайджесте —
только из бандла. Сравнивать с `docs/ops/alert-digests/<date>.md` того же дня.

    ssh frontier-intelligence "cd /opt/frontier-intelligence && bash scripts/alert-triage-collect.sh" \\
      | python3 scripts/alert-triage-cheap.py --bundle - \\
          --context docs/runbooks/alert-triage-daily.md \\
          --context docs/ops/incident-memory/README.md \\
          --out docs/ops/alert-digests-cheap/2026-09-30.md

Только stdlib. Прокси из окружения игнорируются: брокер на LAN, а HTTP_PROXY на десктопе
ведёт в CT200, откуда брокер видит чужой адрес и отвечает 403.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

DEFAULT_BROKER = "http://192.168.31.143:8402"
CLIENT_MARKER = "mr-exec"  # не секрет: признак «запрос от исполнителя», см. broker/Caddyfile
PROFILES = {
    "polza": ("/polza", "z-ai/glm-5.3-flash"),
    "worm": ("/wormsoft", "zai/glm-5.3-flash"),
}

SYSTEM_PROMPT = """Ты — дежурный SRE проекта Frontier Intelligence. Тебе дан диагностический бандл
(алерты Prometheus сейчас и за 24 часа, Alertmanager, контейнеры, хост, ключевые метрики) и
справочные материалы: runbook с картой «алерт → куда смотреть → частые причины» и память
повторяющихся инцидентов. Команд выполнять ты не можешь: все цифры бери только из бандла.
Если данных для диагноза в бандле нет — так и напиши в поле «Данные», не выдумывай.

Правила разбора:
- «Горит сейчас» = записи now_firing со state="firing"; pending помечай отдельно как (PENDING).
- «Отгремело за 24ч» = fired_last_24h, которых нет в firing — одной строкой каждый.
- Дедуп по alertname + workspace/service. Порядок: critical → warning → info.
- Если алерт совпадает с известным паттерном из памяти — пометь «↻ известный паттерн: <slug>»
  и подтверждай или опровергай его свежими данными, а не переоткрывай.
- Пиши по-русски, по делу, без воды. TL;DR первым, 1–3 строки. Весь дайджест — до 3500 байт.

Строгий каркас ответа (Markdown, ничего до и после него):

## TL;DR
<сколько горит crit/warn/info, главный риск, нужно ли действие сейчас>

## Горит сейчас (N)
### <alertname> · <severity> · <workspace/service>
- **Что**: <из annotation summary/description>
- **Данные**: <конкретные цифры из бандла>
- **Вероятная причина**: <диагноз; ↻ известный паттерн: <slug> — если повтор>
- **Действие**: <одна конкретная команда или шаг; или «наблюдать, само уйдёт при …»>

## Отгремело за 24ч (M)
- <alertname> (<workspace>) — <было/ушло, ждать ли повтора>

## Чисто
<ключевые зелёные зоны из бандла: контейнеры, targets_down, Redis, диск>

Если ничего не горит и за 24ч пусто — короткий дайджест «✅ Тихо, всё зелено» с одной строкой
подтверждения (last_post_age по workspace, targets_down пуст)."""


def read_text(spec: str) -> str:
    if spec == "-":
        return sys.stdin.read()
    return pathlib.Path(spec).read_text(encoding="utf-8", errors="replace")


def build_messages(bundle: str, contexts: list[tuple[str, str]]) -> list[dict]:
    parts = ["# Диагностический бандл\n\n```\n" + bundle.strip() + "\n```"]
    for name, text in contexts:
        parts.append(f"# Справочный материал: {name}\n\n{text.strip()}")
    parts.append("Составь дайджест по каркасу из системного сообщения.")
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": "\n\n".join(parts)},
    ]


def call_broker(broker: str, path: str, model: str, messages: list[dict], max_tokens: int, timeout: float) -> dict:
    url = broker.rstrip("/") + path + "/v1/chat/completions"
    body = json.dumps({
        "model": model,
        "messages": messages,
        "temperature": 0.2,
        "max_tokens": max_tokens,
    }).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json",
        "Authorization": f"Bearer {CLIENT_MARKER}",
    })
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # LAN: без прокси окружения
    with opener.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def extract(response: dict) -> tuple[str, dict]:
    choice = response["choices"][0]
    content = (choice["message"].get("content") or "").strip()
    usage = response.get("usage") or {}
    stats = {
        "model": response.get("model"),
        "finish_reason": choice.get("finish_reason"),
        "prompt_tokens": usage.get("prompt_tokens"),
        "completion_tokens": usage.get("completion_tokens"),
        "reasoning_tokens": (usage.get("completion_tokens_details") or {}).get("reasoning_tokens"),
    }
    return content, stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bundle", required=True, help="файл бандла или '-' для stdin")
    parser.add_argument("--context", action="append", default=[], help="файл контекста; можно несколько")
    parser.add_argument("--profile", choices=sorted(PROFILES), default="polza")
    parser.add_argument("--model", help="переопределить модель профиля")
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--max-tokens", type=int, default=16000, help="включая reasoning-токены модели")
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--date", default=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--out", type=pathlib.Path, help="куда писать дайджест; без флага — stdout")
    parser.add_argument("--dry-run", action="store_true", help="собрать промпт, показать размер, в сеть не ходить")
    args = parser.parse_args(argv)

    path, default_model = PROFILES[args.profile]
    model = args.model or default_model
    bundle = read_text(args.bundle)
    contexts = [(pathlib.Path(c).name, read_text(c)) for c in args.context]
    messages = build_messages(bundle, contexts)
    prompt_chars = sum(len(m["content"]) for m in messages)

    if args.dry_run:
        print(f"profile={args.profile} model={model} broker={args.broker}{path} prompt_chars={prompt_chars} "
              f"contexts={[n for n, _ in contexts]}")
        return 0

    started = time.monotonic()
    max_tokens = args.max_tokens
    for attempt in (1, 2):
        try:
            response = call_broker(args.broker, path, model, messages, max_tokens, args.timeout)
        except urllib.error.HTTPError as exc:
            print(f"брокер ответил HTTP {exc.code}: {exc.read()[:300]!r}", file=sys.stderr)
            return 2
        except (urllib.error.URLError, TimeoutError) as exc:
            print(f"брокер недоступен: {exc}", file=sys.stderr)
            return 2
        content, stats = extract(response)
        if stats["finish_reason"] != "length" or attempt == 2:
            break
        # GLM у polza считает reasoning в max_tokens: с индексом памяти в промпте цепочка
        # рассуждения съедает ~8k и ответ обрезается. Один повтор с удвоенным лимитом.
        print(f"ответ обрезан (reasoning {stats['reasoning_tokens']}), повтор с max_tokens={max_tokens * 2}",
              file=sys.stderr)
        max_tokens *= 2
    elapsed = time.monotonic() - started
    if not content:
        print(f"пустой ответ модели: {stats}", file=sys.stderr)
        return 3

    header = (f"# Frontier · дешёвый разбор алертов {args.date} "
              f"(cheap: {args.profile}/{stats['model']}, {elapsed:.0f} с, "
              f"in {stats['prompt_tokens']} / out {stats['completion_tokens']} "
              f"/ reasoning {stats['reasoning_tokens']}, finish={stats['finish_reason']})\n\n")
    digest = header + content + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(digest, encoding="utf-8")
        print(f"{args.out.as_posix()}  {len(digest.encode('utf-8'))} байт, {elapsed:.0f} с, {stats}")
    else:
        sys.stdout.write(digest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
