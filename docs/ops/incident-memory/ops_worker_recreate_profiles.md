---
name: ops_worker_recreate_profiles
description: How to recreate the worker container to pick up .env/compose changes — needs both worker+core profiles
metadata: 
  node_type: memory
  type: project
  originSessionId: 9ad8015a-b003-41d3-98ea-8ed52c01be8f
---

Чтобы worker подхватил изменения env/compose, нужен **recreate** (не restart — restart не перечитывает env). worker под `profiles: [worker]`, а его зависимость `gpt2giga-proxy` под `profiles: [core]`. Без активации обоих профилей compose падает с `no such service: gpt2giga-proxy`.

Рабочая команда (с сервера, `/opt/frontier-intelligence`):
```
docker compose --profile worker --profile core up -d --force-recreate worker
```
`--force-recreate` затрагивает только названный сервис; core-зависимости (postgres/redis/qdrant/gpt2giga-proxy/searxng) остаются Running.

Проверка env в контейнере:
```
docker compose --profile worker --profile core exec -T worker env | grep WORMSOFT_CREDIT | sort
```

NB: локальный pre-commit hook блокирует команды, где встречается подстрока `-n` — а это ловит и `--no-deps`, и `grep -n`. Поэтому `--no-deps` использовать нельзя; вместо него активируем нужные профили.

**Rebuild+recreate нескольких app-сервисов (worker/admin/ingest/crawl4ai).** Есть cross-profile depends_on (admin→xray, worker→core), поэтому при recreate надо активировать ВЕСЬ набор профилей, иначе `... depends on undefined service "xray": invalid compose project`:
```
COMPOSE_PROFILES=core,ingest,xray,worker,crawl,paddleocr,mcp,admin \
  docker compose up -d --force-recreate worker admin ingest crawl4ai
```
Сборку делать через `bash scripts/server-build-stack.sh worker admin ingest crawl4ai` (ставит `DOCKER_BUILDKIT=0` — обход AppArmor; overlay-fallback есть только для worker/admin/mcp). `shared/config.py` вкомпилен (COPY) в каждый образ, поэтому при его правке нужен rebuild всех затронутых сервисов, а не только одного. Деплой Track A (2026-06-12): все 4 пересобраны/пересозданы, логи чистые, health ok.

**Cross-image зависимость (важно при рефакторинге):** `admin` импортирует `worker.services.semantic_clustering` (через `admin/backend/services/pipeline_jobs.py` — scheduler гоняет cluster/signal-джобы). Поэтому правки в `worker/services/*` (особенно clustering) требуют rebuild **И worker, И admin**, иначе admin упадёт на импорте при запуске джобы. Проверяй реальных импортёров грепом перед выбором, что пересобирать.

Связано: [[project_wormsoft_credit_plan]], [[ref_code_conventions_gotchas]].
