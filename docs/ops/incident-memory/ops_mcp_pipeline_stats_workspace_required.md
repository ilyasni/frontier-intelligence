---
name: ops_mcp_pipeline_stats_workspace_required
description: mcp__frontier__get_pipeline_stats БЕЗ workspace отдаёт HTTP 500; с workspace работает — безаргументный вызов в предполётных проверках даёт ложный диагноз «пайплайн мёртв»
metadata: 
  node_type: memory
  type: reference
  originSessionId: 50d21d89-abd5-4287-bdff-985177b7dbbd
  modified: 2026-08-09T10:12:42.430Z
---

`mcp__frontier__get_pipeline_stats` вызванный **без** параметра `workspace` возвращает
`500 Internal Server Error` от `http://mcp:8100/tools/get_pipeline_stats`. С указанным
`workspace` (например `design`) отвечает штатно — полный ответ со `stats`, `recent` и
`stream_queues` по всем четырём группам Redis Streams.

Замечено 09.08.2026 в скиле `frontier-weekly-brief`, где безаргументный вызов стоит первым
шагом предполётной проверки. Выглядит как отказ MCP или пайплайна, хотя оба здоровы.

> **23.08.2026 — причина найдена и 500 устранён.** Дело не в обработке пустого `workspace`.
> Без фильтра запрос становится полнотабличным агрегатом, идёт в `Parallel Hash Join`,
> и разделяемая хеш-таблица не влезает в `/dev/shm`, который Docker по умолчанию
> даёт контейнеру размером 64 МБ. Postgres отдаёт `DiskFullError: No space left on device`
> при 132 ГБ свободных на диске. Воркспейс лишь менял объём выборки, поэтому симптом
> и выглядел как «без workspace ломается». Фикс — `shm_size: 1gb`, подробности
> и замеры в [[ops-postgres-shm-size-docker]].

**Что делать при 500 на этой ручке:** сначала повторить вызов с любым `workspace` и только
если и он падает — идти в `docker logs frontier-intelligence-mcp-1` и логи postgres
(первопричину ошибок схемы видно ТОЛЬКО там, в логах admin её нет — см. [[ops_silent_analysis_failure]]).

Важно: `stream_queues` в ответе **глобальные**, не пофильтрованы по воркспейсу — один вызов
с любым `workspace` даёт полную картину очередей. А вот `stats` (`done`/`dropped`/`error`/
`pending`) — только по указанному воркспейсу, для общей суммы нужно обойти все пять.

Связано: [[project_mcp_gateway]], [[project_clustering_coverage]], [[ops_silent_analysis_failure]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

`get_pipeline_stats` БЕЗ `workspace` даёт HTTP 500: безаргументный вызов читается как «пайплайн мёртв», хотя всё живо
