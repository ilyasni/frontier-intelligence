---
name: ref_frontier_graph_source_gotchas
description: "Frontier MCP гоча — get_concept_graph это co-occurrence (не provenance), а source_count/source_diversity_score завышают независимость из-за ре-синдикации"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 75e9226b-0146-4335-900e-090b4fbeb3f0
  modified: 2026-08-09T10:14:51.501Z
---

Две ловушки при чтении сигналов Frontier MCP (проверено живыми probe'ами 2026-07-14):

1. **`get_concept_graph` = со-встречаемость концептов, НЕ провенанс.** Рёбра — это со-упоминание концептов (bidirectional, weight часто null), а не «источник X скопировал у Y». Ребра копирования/lineage нет нигде в экспонируемых данных. Нельзя трассировать «кто у кого взял».

2. **`source_count` / `source_diversity_score` завышают независимость.** Считают различные фиды, а не различные оригинаторы/события. Ре-синдикация читается как независимая конвергенция. Живые примеры: кластер «UX Debt» `source_count=2` = одна и та же Medium-статья через два тег-фида (реально 1); тренд топливных карт `source_count=14` = ~3 события (в основном один пресс-релиз Сбера по фидам). Один и тот же URL (3dnews.ru/1144859) не схлопывается между разными `source_id` — dedup только внутри источника (`guid_or_url`).

**Дополнение 2026-08-09 (недельный авто-разбор).** У `search_frontier` в ответе есть блок `resyndication` с полями `raw_hits/kept/collapsed/groups`. **`collapsed: 0` читается как «повторов нет» и почти всегда врёт.** Живые примеры той недели: новость «Автостат» о рекорде июля пришла ПЯТЬЮ отдельными записями (`efcars`, `tg_evforum`, `tg_autopotoknews`, `tg_ru_rbc_auto`, `mobilitymag`), пресс-релиз АвтоВАЗа про «Lada Легко» — ЧЕТЫРЬМЯ; `collapsed=0` в обоих случаях. Схлопывается только буквальный повтор (одинаковые url/текст), а каналы перепечатывают своими словами со своей ссылкой. `echo_count` там же почти везде `1` — тем же дефектом.

Поле `independence_score` (плюс `deduped_source_count`, `distinct_voices`, `echo_ratio`, `distinct_originators`) посчитано ПРАВИЛЬНО, но живёт **только в `list_emerging_signals`** — у обычной выдачи `search_frontier`/`search_balanced` его нет. Поэтому в отчётах по обычному поиску независимость приходится ловить глазами, по совпадению цифр внутри текстов.

**Как приблизить независимость (прокси, не доказательство):** canonical-URL/near-dup dedup ДО подсчёта + число различных named actors + форма прихода во времени (`get_signal_timeline` даёт per-window `source_ids`/`post_ids`; `get_cluster_evidence` — `published_at`/`url`/`source_id`). Настоящий провенанс требует нового слоя в Neo4j — см. [[project_signal_nature_lens]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

get_concept_graph = co-occurrence (не provenance); source_count завышает независимость из-за ре-синдикации (Sber 14→~3)
