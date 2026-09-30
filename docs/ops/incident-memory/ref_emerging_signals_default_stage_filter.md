---
name: ref-emerging-signals-default-stage-filter
description: "list_emerging_signals без `stages` отдаёт ТОЛЬКО стадию emerging; emerging_signal_count считает так же — weak/fading теряются молча"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 97c9cea6-015e-42a5-9785-72a36db32ea8
  modified: 2026-09-13T07:14:21.950Z
---

Наблюдение 2026-09-13 (еженедельный отчёт frontier-weekly-brief):

- `mcp__frontier__list_emerging_signals` без параметра `stages` возвращает только сигналы стадии `emerging`. По `design`: без `stages` → `[]`, с `stages: ["weak","emerging","fading"]` → 15 сигналов.
- `emerging_signal_count` в сводке `get_frontier_brief` считает тоже только `emerging` (у `ai_research` счётчик 1 = ровно один элемент со стадией emerging). Это не расхождение счётчика с содержимым, как решил отчёт 2026-09-06, — его вывод «пустая неделя по design» был отчасти артефактом фильтра.
- Стадия `fading` у свежих сигналов из 1–2 документов не означает пройденный пик: в 4 из 5 воркспейсов такие сигналы получают `fading` через несколько часов после обнаружения (`current_rate` 0). В `disruption` сигналы того же возраста — `emerging`.

**Как применять:** всегда передавать явный `stages`; стадию малых сигналов не читать как динамику.

Связано: [[ops-mcp-pipeline-stats-workspace-required]] (ещё одна ловушка безаргументного вызова MCP), [[ops-frontier-cluster-layer-staleness]].
