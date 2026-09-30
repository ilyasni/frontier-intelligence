---
name: project_channel_spec_impl
description: "Что построено по ТЗ frontier-spec.md под канал «Надо покумекать» — задачи A-E, состояние на 2026-08-03, что включено и что ещё нет"
metadata: 
  node_type: memory
  type: project
  originSessionId: 841cfa2c-8035-4dab-8828-1576fc07df51
  modified: 2026-08-03T16:07:01.704Z
---

ТЗ: `D:\telegramChanel\analytics\frontier-spec.md` (плюс `frontier.md` — постановка). Реализовано и раскатано **2026-08-03**.

## Состояние по задачам

| | что | статус |
|---|---|---|
| **A** | воркспейс `auto_hmi` (6-й) | раскатан, 10 источников, **все `is_enabled: false`** |
| **B** | `own_stake` — второе измерение | код раскатан, **`OWN_STAKE_ENABLED=false`**, корпус НЕ проиндексирован |
| **C** | таблица `card_feedback` + 2 MCP-инструмента | раскатано, таблица пуста |
| **D** | `export_inbox_cards` | раскатано |
| **E** | починка `list_missing_signals` | раскатано и **проверено вживую** |

## Что осталось сделать руками

1. **Включать источники `auto_hmi` по одному**, начиная с arXiv (`auto_rss_arxiv_cs_hc_automotive`), дальше по телеграму с паузой в сутки: `PATCH /api/sources/{id}/toggle`. Пока все выключены — денег не тратят.
2. **Проиндексировать корпус автора** для B: `scripts/index_own_corpus.py --dry-run` сначала. Замер: **426 файлов / 5 901 чанк** (ТЗ ожидало 40–60 — риск №1 из ТЗ перевернулся). Это платная операция эмбеддингов через GigaChat. Нужен SSH-туннель к `127.0.0.1:6333`.
3. **Пороги квадрантов — плейсхолдеры**: `OWN_STAKE_HIGH=0.60`, `RELEVANCE_HIGH=0.40`. Калибруются по 60 парам из C (12 недель), не раньше.

## Ключевые инварианты, которые легко сломать

- **`own_stake` НЕ входит в `score` и не влияет на сортировку.** Есть исполняемый тест на боевую строку сортировки в `run_search_request` (мутационно проверен). Без него любой «покажем своё повыше» проходит зелёным.
- **Личный корпус не попадает в общий поиск И в бэкапы.** `scripts/backup-stack.sh` перечисляет `GET /collections` и снимал бы снапшот с `own_corpus__*` — добавлен `QDRANT_BACKUP_EXCLUDE` (по умолчанию = имя own-корпуса, проверяется ДО `BACKUP_QDRANT_ALL`).
- **`card_feedback` append-only**, снимок карточки в строке, FK только на `workspaces`. Частичный уникальный индекс `uq_card_feedback_batch_chosen` держит «ровно один chosen на батч» на уровне БД.
- **`bootstrap` всегда с `?workspace_id=`** — проверено: счётчики чужих воркспейсов не изменились.

## Грабли раската (проверено на этом раскате)

- `scripts/server-build-stack.sh` собирает `mcp-gateway`, но **отдельная** его сборка требует ВСЕХ профилей (`--profile mcp` в одиночку → `service "mcp" depends on undefined service "postgres"`) и `eval "$(bash scripts/server-ensure-python-base-image.sh)"` — иначе тянет `python:3.11-slim` с Docker Hub, который с сервера недоступен.
- Admin API закрыт: работает HTTP Basic `admin:$ADMIN_PASSWORD` (юзер по умолчанию `admin`, `ADMIN_USER` в `.env` не задан).
- `psql` на хосте нет — миграции через `docker compose exec -T postgres psql`.
- `scripts/apply-postgres-migrations.sh` требует `DATABASE_URL`: `set -a; . ./.env; set +a`.
- `prometheus/alerts.yml` — bind-mount одним файлом, нужен `up -d --force-recreate prometheus`, не reload.

## Что НЕ делали намеренно

- 144 не-`auto_` источника с битым cron — см. [[ops_cron_minute_step_collapse]].
- Разрыв между рукописным каталогом `GET /tools` (32 инструмента) и шлюзом (22) — 10 RSI-инструментов по-прежнему невидимы из Claude. Новые три добавлены в оба места, разрыв не вырос.
- `relevance_weights` по категориям и `cross_workspace_bridges` — мёртвая конфигурация, не оживляли.

Связано: [[ops_searxng_engines_gotchas]], [[ops_cron_minute_step_collapse]], [[project_mcp_gateway]], [[ops_code_deploy_needs_image_rebuild]], [[ops_running_tests]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

ТЗ канала «Надо покумекать» (A-E) раскатано 03.08.26: auto_hmi, own_stake, card_feedback + 3 MCP-инструмента, починка missing_signals
