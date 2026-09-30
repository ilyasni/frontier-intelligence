---
name: ops_compose_profiles_mandatory
description: "Все 18 сервисов под profiles: и COMPOSE_PROFILES не задан — голый `docker compose up/logs` не работает; профилей rag/analytics не существует, а без xray набор невалиден"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 6c35eeba-7583-4412-abca-3fea83f47cab
  modified: 2026-08-04T16:04:41.976Z
---

Все **18** сервисов в `docker-compose.yml` объявлены с директивой `profiles:`, а `COMPOSE_PROFILES` в серверном `.env` **не задан**. Следствия:

- `docker compose up -d` поднимает **ноль** сервисов;
- `docker compose logs <svc>` падает с обманчивым `no such service: gpt2giga-proxy` — выглядит как поломка стека, а это отсутствие профиля;
- работают без профилей только `docker compose ps` и `docker compose exec`.

**Профилей `rag` и `analytics` не существует** (они были в `CLAUDE.md`/`AGENTS.md` до правки 2026-08-04). Реальных десять:
`core, ingest, xray, worker, crawl, paddleocr, mcp, admin, searxng, monitor`.

**Набор нельзя урезать произвольно.** `ingest`, `admin` и `crawl4ai` объявляют `depends_on: xray`, поэтому без профиля `xray` compose падает на `service "..." depends on undefined service "xray": invalid compose project`. По этой причине на 2026-08-04 невалидны три из четырёх точек входа деплоя: `scripts/server-deploy-rebuild.sh`, `Makefile ALL_PROFILES` и рецепт `--profile monitor` из `docs/monitoring-runtime-dashboard.md`.

## ✅ ИСПРАВЛЕНО 04.08.2026: одно определение вместо пяти

Наборы объявлены **один раз** в **`scripts/compose-profiles.sh`**:

| Переменная | Набор |
|---|---|
| `FRONTIER_PROFILES_FULL` | все 10 профилей, 18 сервисов |
| `FRONTIER_PROFILES_BUILD` | без monitor/searxng, 14 сервисов — для сборки |
| `FRONTIER_PROFILES_WORKER` / `_MCP` / `_MONITOR` | точечные операции |

Оттуда их читают `server-build-stack.sh`, `server-deploy-rebuild.sh` и `Makefile`.
Там же `frontier_assert_profiles` — проверка **до** первой команды (раньше невалидность
вылезала через минуты ожидания pip). Проверить всё разом: **`make check-profiles`**.

**Урок:** «эталонный» набор, существующий как одна из пяти копий, эталоном быть перестаёт —
остальные четыре от него разъехались, три оказались невалидны.

Набор `--profile monitor` починился сам, когда у `alertmanager` сняли `depends_on: admin`
(см. [[ops_alerting_second_path]]) — он существует, чтобы сообщать о падении admin,
и ждать его старта не должен.

Проверять валидность набора вручную: `COMPOSE_PROFILES=... docker compose config --services`.

Связано: [[ops_code_deploy_needs_image_rebuild]], [[ops_worker_recreate_profiles]], [[project_docs_audit_2026_08_04]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

все 18 сервисов под profiles:, COMPOSE_PROFILES не задан → голый `up`/`logs` не работает; профилей rag/analytics НЕТ, без xray набор невалиден
