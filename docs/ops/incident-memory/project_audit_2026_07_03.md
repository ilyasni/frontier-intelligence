---
name: project_audit_2026_07_03
description: "Аудит 2026-07-03 + деплой фиксов: бэкапы+cron, admin Basic-auth, порты loopback, ingest-пул (0 ошибок); MCP-auth отложен"
metadata: 
  node_type: memory
  type: project
  originSessionId: 3d73cc39-ac15-4f99-9499-35655c3589a3
---

Полный мультиагентный аудит стека выполнен 2026-07-03 (отчёт: scratchpad/audit-frontier-2026-07-03.md). 102 находки: 4 critical, 27 high. Все critical верифицированы лично (код + ssh).

## ЗАДЕПЛОЕНО 2026-07-03 (проверено на живом сервере, все контейнеры restarts=0)
- **Бэкапы (C1)**: scripts/backup-stack.sh (Postgres pg_dump / Qdrant snapshot API / Neo4j tar тома / секреты) + backup_s3_upload.py (boto3 в worker-образе). Локация **in-repo** backups/ (ilyasni владеет; /opt root-only). Исключено из .dockerignore + .rsync-exclude. Cron 03:30. S3 bucket-467940/backups/.
- **admin auth (C3)**: HTTP Basic в admin/backend/main.py. Логин `admin`, пароль в .env как ADMIN_PASSWORD (проброшен в compose admin.environment). Исключения: /api/health, /metrics, alertmanager-webhook. Проверено 401/200.
- **Порты loopback (C4+LAN)**: qdrant/neo4j/gpt2giga/paddleocr/prometheus/alertmanager → 127.0.0.1. admin/grafana/MCP на 0.0.0.0 (гибрид).
- Redis volatile-ttl; ingest asyncpg-пул+jitter → **0 TooManyConnections** (было ~53/ч); worker LLM-fail→retry + credit-guard sliding; mcp SSRF-guard + workspace allowlist (disruption/ai_trends/ai_research/ai_products_media/design); deps fastembed==0.8.0/onnxruntime==1.24.4, qdrant v1.17.0.
- **Раунд 2 (наблюдаемость+VCS)**: Alertmanager дефолтный receiver → telegram-admin (был blackhole; opt-out notify="never"). Метрика `frontier_last_post_age_seconds{workspace}` в admin /metrics (SELECT max(COALESCE(published_at,created_at)) FROM posts) + правила FrontierNoNewPosts (>6ч warn) / Critical (>12ч, notify:telegram). Редакция proxy/email-паролей в admin GET /api/sources (password/token/secret→***). **Прод-код закоммичен+запушен** (git origin/main) — drift/VCS закрыт. GOTCHA: bind-mount одиночного файла + `mv` меняет inode → Prometheus/Alertmanager нужен RESTART (не reload) после правки alerts.yml/alertmanager.yml.
- **Раунд 3 (🟢-группа)**: admin subprocess-таймаут (ADMIN_JOB_SUBPROCESS_TIMEOUT_SEC=900, asyncio.wait_for+terminate→kill→reap, lock освобождается); worker boto3 S3 → asyncio.to_thread (vision_task); **posts.source_id → ON DELETE SET NULL** (миграция 20260703 применена ЖИВЬЁМ через прямой psql, verified nullable+SET NULL; init.sql+model обновлены; source_id теперь NULLABLE — осиротевшие посты при удалении источника); **CI на GitHub Actions** (.github/workflows/ci.yml: ruff --select E9,F63,F7,F82,F811 + pytest не integration/e2e; requirements-dev.txt = union деп-ов 4 образов). Валидировано в образе: **548 passed, ruff clean**. CI поймал реальный баг (F821 GigaChatClient→LLMRouterClient в reindex_task, исправлен). git до c367858.
- **Тест-факт**: полный unit-набор гоняется в worker-образе с `pip install -r requirements-dev.txt` + PYTHONPATH=/app → 548 passed (обновляет базлайн из [[ops_running_tests]]).

## ВАЖНЫЕ ОПЕРАЦИОННЫЕ ФАКТЫ
- **Сервер БЕЗ доступа к Docker Hub** (pull i/o timeout). Пины тегов требуют локального `docker tag` (qdrant latest→v1.17.0 сделан). Дополняет [[ref_host_capacity]], [[ops_code_deploy_needs_image_rebuild]].
- **/opt root-only** — писать можно только в /opt/frontier-intelligence.

## FOLLOW-UP (не сделано)
- **MCP токен-auth ОТЛОЖЕН** (решение владельца: ломает Claude-клиент). MCP на 0.0.0.0 без токена — остаточный риск LAN; SSRF/tenancy закрыты кодом.
- mcp-gateway НЕ пересобран (httpx-кавычки применятся при след. сборке). Qdrant api-key отложен. redirect-SSRF в crawl4ai; exporters+алерт «тишины»; Alertmanager telegram; CI; ledger-миграции.

**4 CRITICAL (verified):**
1. **Нет бэкапов** ни одной БД (PostgreSQL/Qdrant/Neo4j) и `.env`/`sessions` — только OS-таймер dpkg. `docker volume rm` = невосстановимая потеря. Уже есть S3/Cloud.ru для выгрузки.
2. **MCP :8100 + gateway :8102 без auth** — `curl /tools`→200, grep по mcp/ на auth пуст. Читается любой workspace + enqueue ingest.
3. **Admin :8101 без auth** — `main.py:38` только CORS `["*"]`, мутирующие эндпоинты открыты (reprocess, run-signal-analysis, sources CRUD, xray failover).
4. **Qdrant :6333 без api-key** — compose без `QDRANT__SERVICE__API_KEY`, DELETE коллекций открыт.

Все 10 портов на 0.0.0.0 (6333/8090/8100/8101/8102/9090/9093/7474/7687/8008), хост LAN-only 192.168.31.222/24, публичного IP нет (за NAT). ufw-статус лично не проверен (нужен root).

**Ключевые HIGH:** SSRF в `ingest_url` ([[project_mcp_gateway]] — только префикс http(s), guard из searxng_client не подключён); 3800 `TooManyConnectionsError`/72ч в ingest (нет asyncpg-пула, нет jitter); Redis `allkeys-lru` может выселить event-bus стримы; полный LLM-fail → тихий drop постов (relevance_chain глотает исключение); credit-guard tumbling вместо sliding (пробой лимита ~2x на границе окна — уточняет [[project_wormsoft_credit_plan]]); нет CI/pre-commit; нет ledger-миграций (init.sql/migrations/ORM разошлись).

**Дрейф (verified):** worker/mcp образы от 28.06 исполняют код новее (30.06), admin от 30.06 — новый → version skew; ingest образ от 12.06; git отстаёт (37 незакоммиченных, последний коммит 28.06). Дополняет [[ops_code_deploy_needs_image_rebuild]].

**Закрыто:** admin event-loop starvation ([[ops_admin_event_loop_starvation]], [[project_admin_loop_offload]]) сейчас НЕ воспроизводится (RestartCount=0), фикс-оффлоад судя по образу admin 30.06 задеплоен.

**Прочее:** vision_status='pending' у 98.5% постов (243k/247k) — проверить, включён ли vision намеренно; admin `GET /api/sources` отдаёт proxy_config/extra с паролями в открытом виде.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

аудит 07-03 + деплой: бэкапы+cron, admin auth, порты loopback; MCP-auth отложен; сервер без Docker Hub
