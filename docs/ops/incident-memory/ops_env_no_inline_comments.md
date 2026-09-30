---
name: ops_env_no_inline_comments
description: server .env НЕ должен иметь инлайн-комментариев — docker run --env-file их не срезает и валит pydantic Settings в standalone ops-скриптах
metadata: 
  node_type: memory
  type: reference
  originSessionId: 15da17de-6a03-4b74-9531-2c54e916b22a
---

Серверный `/opt/frontier-intelligence/.env` (файл только на сервере, в git его нет) не должен содержать инлайн-комментарии вида `KEY=123  # пояснение`.

**Почему:** два разных парсера dotenv расходятся.
- Docker Compose (`${VAR}`-интерполяция, compose-go dotenv) **срезает** инлайн-коммент (когда перед `#` есть пробел) → живой стек работает. В compose нет ни одного `env_file:`, всё через `environment: ${VAR}`.
- `docker run --env-file .env` **НЕ срезает** — весь хвост после `=` (включая коммент) уходит в `os.environ` как значение. Любой standalone ops-скрипт, делающий `shared.config.get_settings()` (полная валидация pydantic Settings), падает `int_parsing`/`float_parsing`.

**Инцидент 2026-07-14:** инлайн-комменты были на `WORMSOFT_CREDIT_WINDOW_SECONDS` и `WORMSOFT_CREDIT_WINDOW_LIMIT` (типы int/float). Ломали `scripts/cleanup_null_album_vision.py` (импортит get_settings + make_s3_client) при запуске в worker-образе через `--env-file`. Фикс (вариант 1, корневой): комменты вынесены на строку `# ...` над переменной. Бэкап `.env.bak-inline-comments-20260714` рядом (mode 600, owner ilyasni) — удалить когда не нужен.

**Проверка регрессии** (0 инлайн-комментов):
`awk '/^[A-Za-z_][A-Za-z0-9_]*=.*[[:blank:]]#/{c++} END{print c+0}' .env` → должно быть `0`.

**Смоук standalone-скрипта под env-file:**
`docker run --rm --env-file /opt/frontier-intelligence/.env -v /opt/frontier-intelligence/scripts:/scripts:ro frontier-intelligence-worker python /scripts/cleanup_null_album_vision.py </dev/null` → dry-run без ValidationError (`matched=... bucket=... apply=False`, EXIT=0).

Альтернатива (вариант 2, не выбран): делать ops-скрипт автономным на сыром `os.environ` + свой boto3-клиент — как `scripts/backup_s3_upload.py`, `scripts/s3_lifecycle_apply.py`, `scripts/s3_bucket_usage.py`. Связано с [[project_wormsoft_credit_plan.md]], [[ops_llm_routing_change]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

server .env без инлайн-комментов: compose их срезает, docker run --env-file — нет → pydantic Settings падает в standalone ops-скриптах
