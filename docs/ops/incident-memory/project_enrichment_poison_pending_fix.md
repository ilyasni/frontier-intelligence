---
name: project_enrichment_poison_pending_fix
description: "FrontierRedisStreamOldestPendingTooOld от disabled-source событий, застревающих в enrichment PEL (FK-violation → проглочено → нет xack); фикс _record_reject_status задеплоен 2026-07-12"
metadata: 
  node_type: memory
  type: project
  originSessionId: 61aa9556-3194-451b-a69a-c72a8fcf65a1
  modified: 2026-07-22T05:52:24.781Z
---

Инцидент 2026-07-12: алерт **FrontierRedisStreamOldestPendingTooOld** (порог `oldest_pending_age > 1800s for 15m`) горел, oldest pending ~4 дня.

**Корень:** 2 события от **отключённых** источников (`ai_products_rss_nvidia_dl`, `rss_insideevs_ux`) висели в `stream:posts:parsed`/`enrichment_workers` с delivery-count 582/44. `process_event` на reject-ветках (bad-event, unknown-workspace, disabled-source) вычисляет `pid=uuid5(...)` и пишет `indexing_status(error)` **до** `_save_post` → строки в `posts` ещё нет → FK `indexing_status_post_id_fkey` кидает `ForeignKeyViolationError`. Исключение летит мимо внутреннего try/except (он ниже, со `_save_post`) и **молча глотается** `_gather_process_bounded` → `asyncio.gather(return_exceptions=True)` → `xack` не выполняется → сообщение вечно в PEL, reclaim каждые ~10 мин (`indexing_claim_idle_ms=600000`) крутит delivery вверх. В логах только `Source validation failed`, самой FK-ошибки не видно.

**Диагностический паттерн:** у enrichment-reclaim **нет предохранителя по delivery_count** (в отличие от `vision_task` DLQ и `reindex_task:390` cap). Ядовитое сообщение = delivery-count большой и растёт, а `posts`/`indexing_status` для его post_id пусты → умирает ДО `_save_post`.

**Снято:** `XACK stream:posts:parsed enrichment_workers <2 id>` (источники отключены → drop корректен; те 2 поста потеряны намеренно).

**Фикс (задеплоен):** helper `_record_reject_status()` в [worker/tasks/enrichment_task.py] — best-effort обёртка над `_update_indexing_status` на всех трёх reject-ветках, чтобы провал записи никогда не пропускал `xack`. + regression-тест в tests/test_enrichment_task.py (8 passed). Собрано `server-build-stack.sh worker` (через `tr -d '\r'|bash` — CRLF, см. [[ops_crlf_shell_scripts]]), recreate `docker compose --profile core --profile worker up -d worker`. Пересборка обязательна — код запечён (см. [[ops_code_deploy_needs_image_rebuild]], [[ops_worker_recreate_profiles]]).

**Defense-in-depth (задеплоено 2026-07-22):** delivery-count cap в enrichment reclaim. Важно: `vision_task`/`reindex_task` считают app-level `data["delivery_count"]`, но poison умирает ДО этого счётчика — растёт только **реальный PEL times_delivered**. Поэтому cap читает PEL через новый `RedisClient.xpending_range`: `_drop_poison_pending` в `_reclaim_pending` и `_startup_reclaim` дропает сообщения с times_delivered ≥ `indexing_max_deliveries` (default **20**, env `INDEXING_MAX_DELIVERIES`) в DLQ-стрим `stream:posts:parsed:dlq` (`INDEXING_DLQ_STREAM`) + xack + ERROR-лог. Reclaim раз в ~10 мин → cap срабатывает за ~3.3ч (алерт всё равно уведомляет на 30 мин; cap — авто-ремедиация). Правки: [worker/tasks/enrichment_task.py], [shared/redis_client.py], [shared/config.py], тест (10 passed). Пересборка worker + recreate. Идея на будущее: алерт на `XLEN stream:posts:parsed:dlq > 0`. Проект локально НЕ git (правки через scp/rsync на сервер).

**NB 2026-07-14:** тот же алерт снова флапал 13-14.07 в окне ~08:00 MSK, но это **уже НЕ poison** — фикс держится. Причина другая (throughput + выжигание бюджета Wormsoft → медленный polza). Не гоняйся за poison при рецидиве — сначала проверь провайдера/бюджет. Разбор: [[ops_enrichment_throughput]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

disabled-source события застревали в enrichment PEL (FK-violation до _save_post → проглочено gather → нет xack); фикс 2026-07-12
