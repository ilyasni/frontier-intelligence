---
name: project_admin_loop_offload
description: "Фикс event-loop starvation admin — тяжёлые scheduled-джобы вынесены в субпроцессы; реализован локально, НЕ задеплоен на 2026-06-30"
metadata: 
  node_type: memory
  type: project
  originSessionId: dc9af2ab-4e2b-451e-a879-a52fa33fdecf
---

Фикс инцидента FrontierAdminDown (30.06.2026, см. [[ops_admin_event_loop_starvation]]). Тяжёлые CPU-джобы (signal_analysis/semantic_clustering — чистый Python O(n²) косинус в `clustering_math.cosine`) блокировали admin event-loop. Решение — вынос scheduled-джоб в субпроцессы (переиспользуя существующий manual-jobs паттерн), т.к. hotspot чистый Python (GIL-bound) → threads/to_thread НЕ разблокируют loop, нужен отдельный процесс.

**Реализовано локально (НЕ задеплоено):**
- `admin/backend/scheduler.py`: добавлен `_run_job_subprocess(job_name, ws)` (спавнит `python -m admin.backend.manual_jobs`); `_run_for_active_workspaces` теперь крутит субпроцесс на воркспейс (сохранён per-ws try/except); убран параметр `runner` и 8 неиспользуемых импортов; manual `_runner` отрефакторен на тот же helper.
- `shared/redis_client.py`: `get_pool()` → `BlockingConnectionPool`, max_connections 20→50, timeout=10 (очередь вместо "Too many connections").
- `prometheus/alerts.yml`: описание FrontierAdminDown дополнено (event-loop starvation как причина).

**Верификация:** 6 новых тестов в `tests/test_admin_scheduler.py` (зелёные); полный сюит 400 passed / 0 failed / 14 environmental-ошибок (bs4 нет в admin-образе). Тесты гонял в throwaway admin-контейнере: `docker run --rm -v /opt/...:/app -w /app frontier-intelligence-admin:latest sh -c "pip install -q pytest pytest-asyncio; python -m pytest ..."`.

**Статус: ЗАДЕПЛОЕНО 2026-06-30 ~05:51 UTC.** `server-build-stack.sh admin` (pip-слой из кэша, пересобрались только COPY-слои) + `docker compose --profile core --profile admin --profile xray up -d --force-recreate admin` (для recreate admin нужны профили core+admin+xray, иначе "no such service: postgres/xray"; --no-deps блокируется хуком — см. [[ops_worker_recreate_profiles]]). Проверено: RestartCount=0, /api/health ok, scheduler started, 0 ошибок. Субпроцесс-офлоад проверен e2e в проде: `docker exec admin python -m admin.backend.manual_jobs refresh_source_scores disruption` → EXIT=0, чистый JSON. alerts.yml применён через `curl -X POST :9090/-/reload` (rule health=ok, inactive).

**Адверсариальное ревью диффа (3 линзы + verify):** блокеров нет. Подтверждено: lock-duration, fault-isolation, сериализация, startup — чисто. Применены чистки: убран мёртвый параметр `runner` из `launch_manual_job` + 3 вызова в routers/pipeline.py; redis pool timeout 10→5с (ниже Prometheus scrape_timeout 10с); комментарий про асимметрию `RedisClient`-пула. Ревьюеры ошибочно посчитали `decode_responses=True` новым — он был в оригинале (dismiss).

**Остаточный minor (не блокер):** при оверлапе тяжёлых джоб с РАЗНЫМИ локами субпроцессы могут реально параллелить CPU (раньше GIL сериализовал inline). На практике мало: clustering-джобы делят `_cluster_lock` (не оверлапят), остальные I/O-bound (LLM/Neo4j). Рекоменд: добавить `deploy.resources.limits` (cpus/mem) на admin (сейчас лимитов НЕТ вообще) — отложено.

**numpy-векторизация hotspot — СДЕЛАНО + ЗАДЕПЛОЕНО 2026-06-30 ~06:00 UTC.** `worker/services/semantic_clustering.py`: `_components` разбит на `_connected_components` (общий DFS) + `_components_py` (старый O(n²), reference/fallback) + `_components_np` (matmul: `M@M.T`, нормы через `(M*M).sum(1)`) + диспетчер `_components` (np при наличии и n≥2, иначе/при ошибке → py). **Точная эквивалентность edge-set гарантируется boundary-guard'ом**: пары с косинусом в пределах `_COMPONENT_COSINE_EPS=1e-9` от порога перепроверяются точным python-`_cos` (matmul summation order ≠ sequential sum, расходятся ~1e-13 ≪ 1e-9). numpy 2.4.4 есть в admin+worker образах (транзитивно fastembed/onnxruntime); добавлен import с fallback `np=None` — жёсткой зависимости НЕ введено, Dockerfile не трогал.

Тесты: `tests/test_clustering_components_equivalence.py` (12 seed × 5 порогов + tie/identical/gap/zero/edge) — 89 passed; полный сюит 473 passed / 0 failed / 14 environmental. E2e в проде: `run_semantic_clusters disruption` → 44с, 363 кластера (≈ инцидентным 343), exit 0. Кластеризация крутится ТОЛЬКО в admin (worker её не запускает), поэтому пересобран только admin; worker-образ несёт старую (неиспользуемую) копию до следующей пересборки.
