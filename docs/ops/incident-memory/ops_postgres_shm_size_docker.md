---
name: ops-postgres-shm-size-docker
description: "23.08.26 «No space left on device» от Postgres при 132 ГБ свободных — это /dev/shm 64 МБ по умолчанию в Docker, а не диск; лечится shm_size в compose"
metadata: 
  node_type: memory
  type: project
  originSessionId: d7b6d585-0e55-420f-b8b9-22814fb84982
  modified: 2026-08-23T17:42:14.069Z
---

`get_pipeline_stats` без `workspace` детерминированно отдавал HTTP 500. В логах `mcp`:

```
asyncpg.exceptions.DiskFullError: could not resize shared memory segment
"/PostgreSQL.1751277582" to 8388608 bytes: No space left on device
```

**Диск был занят на 37% (132 ГБ свободно).** Кончился не диск, а `/dev/shm`: Docker по умолчанию монтирует его контейнеру размером **64 МБ**, а в `docker-compose.yml` у `postgres` не было `shm_size`.

**Механизм.** План запроса — `Parallel Hash Join, Workers Planned: 2`. Разделяемую хеш-таблицу Postgres размещает в динамической разделяемой памяти, то есть в `/dev/shm`. Размер запрошенного сегмента в ошибке — ровно 8 МБ = `work_mem` (4 МБ) × 2 воркера. Под конкурентной нагрузкой несколько таких запросов вместе пробивают 64 МБ.

Почему выглядело как «иногда работает»: с `workspace` выборка меньше и влезала, без `workspace` — полнотабличный агрегат по `posts` + `indexing_status` (~350k строк) не влезал. Отсюда ложный вывод «баг в обработке пустого workspace» — на самом деле воркспейс лишь менял объём.

**Фикс:** `shm_size: 1gb` у сервиса `postgres` в `docker-compose.yml` + пересоздание контейнера (`docker compose up -d postgres`, **без** `--force-recreate` — см. [[ops-compose-recreate-name-conflict]]). Данные в именованном томе `postgres_data`, пересоздание их не трогает.

**Замер после фикса:** 6 параллельных полнотабличных агрегатов — 0 ошибок, пик `/dev/shm` **113,6 МБ**. То есть штатная нагрузка почти вдвое превышает старый потолок; до фикса эти запросы обязаны были падать.

**Что проверять при похожем симптоме:** `docker compose exec postgres df -h /dev/shm` против `df -h /` на хосте. Если первое мало, а второе свободно — это shm, а не диск. Ловушка в том, что текст ошибки называет ровно не ту сущность.

Связано: [[ops-mcp-pipeline-stats-workspace-required]], [[ref-host-capacity]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

«No space left on device» от Postgres при 132 ГБ свободных = /dev/shm 64 МБ по умолчанию в Docker; лечится `shm_size`, пик штатной нагрузки 113 МБ
