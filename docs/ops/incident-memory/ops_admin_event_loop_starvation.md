---
name: ops_admin_event_loop_starvation
description: "FrontierAdminDown может быть НЕ крэш-лупом, а блокировкой event-loop тяжёлым signal_analysis — RestartCount проверять первым"
metadata: 
  node_type: memory
  type: project
  originSessionId: dc9af2ab-4e2b-451e-a879-a52fa33fdecf
---

FrontierAdminDown ≠ всегда крэш-луп. 30.06.2026 03:28–03:36 MSK (00:28–00:36 UTC) алерт сработал, хотя admin **не перезапускался** (`RestartCount=0`, Up 44h, OOMKilled=false). Причина — **starvation event-loop**: джоба `scheduled_signal_analysis` (cron `*/8h` в :20 → 00:20/08:20/16:20 UTC = 03:20/11:20/19:20 MSK) гоняет CPU-bound семантическую кластеризацию (`worker.services.semantic_clustering.run_signal_analysis` → `clustering_math`) синхронно на loop-потоке. На ~8 минут (00:20→00:28) admin полностью молчал: ни ежеминутного `reconcile_openrouter_state`, ни `GET /metrics` → Prometheus пометил down. При разблокировке — гром стадо: ~14× `Failed to refresh admin metrics snapshot` + `redis.exceptions.ConnectionError: Too many connections` (это СИМПТОМ разблокировки, не причина). Сами RSI-джобы при этом **отработали** (signal_analysis completed для всех 5 workspace).

**Why:** алерт в description предполагает «крэш-луп из-за нехватки worker-зависимости» — это [[ops_admin_image_needs_worker_deps]], ДРУГОЙ режим отказа. Не гнаться за ним вслепую.

**How to apply:** при FrontierAdminDown сначала `docker inspect frontier-intelligence-admin-1 --format RestartCount`. Если 0 — это не крэш, ищи блокировку: `docker logs --since/--until` вокруг окна алерта, искать ПРОБЕЛ в ежеминутном `reconcile_openrouter_state`/`GET /metrics`. Контейнер: `frontier-intelligence-admin-1`, не `admin`. Время алертов = MSK (UTC+3), логи = UTC. Фикс: вынести clustering в `asyncio.to_thread`/executor или отдельный процесс, чтобы не блокировать /healthz+/metrics.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

FrontierAdminDown бывает НЕ крэш-луп: CPU-bound джоб блокирует event-loop ~8мин; RestartCount=0 → искать пробел в логах
