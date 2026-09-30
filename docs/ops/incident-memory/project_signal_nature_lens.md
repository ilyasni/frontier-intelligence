---
name: project_signal_nature_lens
description: signal-nature-lens (меметика/аттракция) внедрена в оба visionary-скила как proxy-only; настоящий дискриминатор заблокирован на provenance-слое Neo4j
metadata: 
  node_type: memory
  type: project
  originSessionId: 75e9226b-0146-4335-900e-090b4fbeb3f0
---

2026-07-14: линза `signal-nature-lens.md` (природа сходимости: структурная гравитация / тираж / артефакт модели) внедрена в **оба** скила — `visionary-designer` и `designer-ai-visionary`, в **обе** ветки `.claude` и `.agents` (4 копии линзы, идентичны; + строка When-To-Read в 4 SKILL.md; + роутинг и честная book-карта в 4 source-map.md).

**Что было отвергнуто в исходном предложении (ChatGPT-сессия) и почему:**
- Дискриминатор «linked→мем / independent→аттрактор» инвертирует Cultural Attraction Theory (аттракция демонстрируется В linked-цепочках; репликация — частный случай аттракции). Переформулировано: не «или-или», независимость = гипотеза-гомоплазия, не закон.
- Mode A «`get_concept_graph` трассирует lineage» — фактически ложь (граф = co-occurrence). Убрано; lineage помечен как future-work. См. [[ref_frontier_graph_source_gotchas]].
- Анти-артефакт мис-цитировал model collapse (нужна итерация на своих выходах); реальный риск single-pass пайплайна — конфаунд общего prior судьи+эмбеддера. Исправлено.
- Обязательные строки Frontier Scan и новая строка Self-Check Gate — НЕ добавлены (дублируют L242/L243; L248/L239 уже авто-подключают Gate линзы).

**Provenance-слой P0+P1 РЕАЛИЗОВАН 2026-07-14** (спека `docs/provenance-independence-layer.md`): `shared/provenance.py` (canonical-URL + near-dup SAME_ARTIFACT + independence_metrics, 15 unit-тестов); аддитивные колонки deduped_source_count/distinct_voices/echo_ratio/arrival_dispersion/distinct_originators/independence_score в semantic/trend/emerging (миграция `20260714_provenance_dedup.sql`, сырой source_count НЕ тронут → скоринг без изменений); MCP их отдаёт; Neo4j `(:Document)-[:ECHO_OF]->` пишется best-effort из `run_semantic_clustering`; joint-промпт получил person|org. Layer 3 (originators) ДОДЕЛАН: `count_originators_batch`+`_apply_originators` post-pass в run_semantic_clustering заполняет distinct_originators и пересчитывает independence_score; merged-кластеры пересчитывают provenance в обеих merge-функциях. ГРАБЛИ: distinct_originators наполнится только после reprocess enrichment (Concept.category org/person появляется у постов, обогащённых ПОСЛЕ правки промпта); до того фолбэк на deduped_source_count. Осталось только P3 (homoplasy/attractor/2nd-model) — заблокировано данными/инфрой, не кодом. ДЕПЛОЙ: миграция ПЕРВОЙ, потом пересборка worker+mcp (INSERT ссылается на новые колонки). Проверено локально: py_compile, ruff (0 новых F), pytest, симметрия SQL; НЕ прогнано против живой БД/Neo4j. (1) cross-source canonical-URL/near-dup dedup-граф в Neo4j (рецепт «Rewrite the News»: cosine≥0.60 + earliest timestamp = origin) — попутно чинит завышение `source_count` по всему пайплайну; (2) provenance/first-seen рёбра; (3) entity-resolution actor-vs-feed; (4) опц. CI/RI homoplasy, attractor-strength (l=I/(1−s)); (5) вторая эмбеддинг-модель для кросс-модельной проверки артефакта. Внешних готовых MCP-коннекторов на провенанс нет (реестр пуст; GDELT MCP — только новости, без originator).

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

signal-nature-lens (меметика/аттракция) в обоих visionary-скилах; дискриминатор linked/independent заблокирован на provenance-слое Neo4j
