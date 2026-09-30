---
name: ops-frontier-search-output-size
description: search_balanced/search_trend_clusters возвращают ~120 КБ на запрос (полные тексты + crawl + vision OCR в каждом хите) — любой limit>5 уходит в файл; разбирать структурно скриптом
metadata: 
  node_type: memory
  type: reference
  originSessionId: d7b6d585-0e55-420f-b8b9-22814fb84982
  modified: 2026-08-23T12:21:32.556Z
---

`mcp__frontier__search_balanced` с `limit=8..10` стабильно отдаёт **100–127 КБ (2400–3100 строк)** и режется харнессом в файл — даже при `synthesize: false`. Причина не в числе результатов, а в весе одного хита: в `payload` лежат полный `content`, `crawl content` (до 30k слов), `vision_labels` и `vision_ocr`. Плюс ответ несёт **четыре** параллельных массива по `limit` элементов каждый: `signals`, `counter_signals`, `global_signals`, `ru_verification.results`. Итого ~12 КБ на результат. `search_trend_clusters` с `limit=12` — 86 КБ. `list_emerging_signals` и `list_missing_signals` компактны, читаются напрямую.

**Как работать:** не пытаться уменьшать `limit` до читаемого (при limit=3 теряется охват). Принять, что выдача уедет в файл, и разбирать её скриптом, вытаскивая только `source_id | published_at | echo_count | echo_source_ids | signal_type | url | content[:380]` плюс верхнеуровневые `unverified_in_ru`, `known_blind_spots`, `confidence`. 10 результатов × 3 массива в таком виде — ~4 КБ вместо 120 КБ.

Две грабли при разборе на этой машине:
- `python` без `PYTHONIOENCODING=utf-8` падает на эмодзи в контенте (`cp1251` не кодирует `\U0001f697`).
- Вывод самого digest-скрипта тоже уходит в файл, если печатать длинные строки — резать `cut -c1-250`.

Ещё: `stages` у `list_emerging_signals` — **список**, а не строка (`["emerging","weak"]`); строка даёт pydantic-ошибку.

Связано: [[ops-mcp-pipeline-stats-workspace-required]], [[ops-frontier-cluster-layer-staleness]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

search_balanced отдаёт ~120 КБ на запрос (полные тексты+crawl+OCR, четыре массива по limit): разбирать скриптом, а не уменьшать limit; `stages` — список, не строка
