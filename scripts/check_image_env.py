#!/usr/bin/env python3
"""Проверка, что в конфиг Docker-образа не запечено окружение: секреты и настройки из .env.

    python3 scripts/check_image_env.py IMAGE [IMAGE ...]   # exit 1, если хоть один образ «грязный»

Печатает только ИМЕНА переменных — значения не читаются и не выводятся.

Зачем (2026-09-30): 2026-05-05 образ был получен `docker commit` контейнера, запущенного с .env, и
всё окружение (ключи GigaChat/OpenRouter/Polza/Wormsoft, S3, пароль БД, токены ботов) попало в
Config.Env. Дальше это наследовалось каждым FROM: frontier/python-base:3.11-slim тегировался из
образа admin, overlay-сборки шли поверх прежних образов. Итог — каждый контейнер нёс секреты всех
сервисов, включая открытый наружу mcp-gateway. Окружение сервисам даёт только compose.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys

SECRETISH = re.compile(r"(KEY|TOKEN|SECRET|PASS|PASSWORD|CREDENTIAL|HASH|DATABASE_URL|DSN|PRIVATE)", re.I)
# Имена, которые совпадают с шаблоном, но не секреты: отпечаток ключа сборщиков python из
# официального образа и cron-выражение.
NOT_SECRET = {"GPG_KEY", "ADMIN_OPENROUTER_KEY_REFRESH_CRON"}
# Официальный python:*-slim даёт 5 переменных, Dockerfile-ы проекта добавляют 1–3. Больше — признак
# запечённого .env, даже если имена несекретные (фантомные настройки тоже ломают поведение).
MAX_ENV = 15


def classify(names: list[str]) -> list[str]:
    """Причины считать образ грязным (пустой список — чистый)."""
    problems = []
    secret = sorted(n for n in names if SECRETISH.search(n) and n not in NOT_SECRET)
    if secret:
        problems.append("секретоподобные переменные: " + ", ".join(secret))
    if len(names) > MAX_ENV:
        problems.append(f"{len(names)} переменных окружения (порог {MAX_ENV}) — похоже на запечённый .env")
    return problems


def env_names(image: str) -> list[str] | None:
    proc = subprocess.run(["docker", "image", "inspect", image, "--format",
                           '{{range .Config.Env}}{{index (split . "=") 0}}{{"\\n"}}{{end}}'],
                          capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    return proc.stdout.split()


def main(images: list[str]) -> int:
    dirty = 0
    for image in images:
        names = env_names(image)
        if names is None:
            print(f"НЕТ ОБРАЗА: {image}", file=sys.stderr)
            dirty += 1
            continue
        problems = classify(names)
        if problems:
            dirty += 1
            print(f"ГРЯЗНЫЙ ОБРАЗ {image}: " + "; ".join(problems), file=sys.stderr)
        else:
            print(f"ok {image}: {len(names)} env")
    return 1 if dirty else 0


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(__doc__, file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(main(sys.argv[1:]))
