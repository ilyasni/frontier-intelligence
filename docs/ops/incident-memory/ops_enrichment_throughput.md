---
name: ops_enrichment_throughput
description: "Утренний FrontierRedisStreamOldestPendingTooOld (13-14.07) — НЕ poison, а throughput: 1 консьюмер + reindex-конкуренция + выжигание бюджета Wormsoft → фолбэк на медленный polza. Ручка INDEXING_MAX_CONCURRENCY 2→4."
metadata: 
  node_type: memory
  type: project
  originSessionId: 20eb9dbb-a059-4bd1-bdef-468212ba3d70
---

Диагностика 2026-07-14 (алерт **FrontierRedisStreamOldestPendingTooOld** флапал в окне ~08:00–08:40 MSK и 13-го, и 14-го).

**Это НЕ рецидив poison-message от 12.07** ([[project_enrichment_poison_pending_fix]] держится: worker `Restarts=0`, ошибок enrichment нет, PEL дренится `lag 237→178`, ack пер-месседж). Возраст самого старого пендинга растёт, потому что `_reclaim_pending` (`xautoclaim` от `0-0`, порог `indexing_claim_idle_ms=600000`=10мин) переподбирает старые idle-стрэгглеры + осиротевшие пендинги мёртвого консьюмера после recreate (реклеймятся только на 10-й мин idle).

**Корень — throughput, два слоя:**
1. Один enrichment-консьюмер, ~3 LLM-вызова на пост, а **reindex (reason=crawl) крутится в ТОМ ЖЕ worker-контейнере** и отъедает LLM-бюджет (каждый пост фактически обрабатывается дважды: initial enrich + post-crawl reindex).
2. **ГЛАВНЫЙ драйвер — выжигание бюджета Wormsoft.** План `payed = 3M кредитов / окно 14400с (4ч)`. Утренний булк-ингест выжигает 3M за окно → `frontier_llm_finops_published_remaining{provider="wormsoft"}=0` → роутер фолбэчит на **polza.ai** (`google/gemma-3-12b-it`, ~5–7с/вызов против wormsoft `gemma4:31b-cloud` ~0.5–1с). Enrichment замедляется в разы → backlog стареет >30мин (порог алерта `oldest_pending_age>1800 for 15m`) → алерт. Саморазрешается на сбросе 4ч-окна Wormsoft.

**Приоритет провайдеров:** wormsoft (быстрый, payed 3M/4ч) → polza (медленный фолбэк) → gigachat (`published_remaining`~56M, но исторически **429-ит под конкурентностью** — потому дефолт `INDEXING_MAX_CONCURRENCY` в коде =1, коммент shared/config.py:441). openrouter — free daily.

**Действие 2026-07-14 (по выбору юзера):** `INDEXING_MAX_CONCURRENCY 2→4`. Правка в серверном `.env` (compose читает `${INDEXING_MAX_CONCURRENCY:-2}`, `.env` = источник истины, НЕ задаётся в самом compose). Только env — **пересборка образа НЕ нужна**, но нужен recreate (не restart, иначе старый env): `docker compose --profile core --profile worker up -d worker` (core обязателен, иначе depends_on не резолвит gpt2giga-proxy → «no such service»). Wormsoft-семафор =16 (`WORMSOFT_MAX_SIMULTANEOUS_REQUESTS`, `MIN_REQUEST_INTERVAL_MS=0`, `SHARED_GUARD_ENABLED=false`) — запас по конкурентности есть. Concurrency ускоряет разгребание ТОЛЬКО когда провайдер быстрый; при фолбэке на polza упирается в латентность провайдера, а не в семафор. **Осторожно:** при фолбэке на gigachat concurrency=4 может ловить 429.

**Диагностика провайдера:** `curl :8101/metrics | grep frontier_llm_finops_published_remaining` (wormsoft=0 → выбит); текущий провайдер — в логе worker `provider=` в строках `llm_task`. Config-файлы worker подняты только `docker-compose.yml` (без host-fixes overlay, проверено label `com.docker.compose.project.config_files`).

**Открытый вопрос для юзера (глубинный фикс, не сделано):** либо поднять план/окно Wormsoft, либо переприоритезировать gigachat (56M остатка) выше polza как быстрый фолбэк (риск 429 под concurrency), либо сгладить утренний ингест, либо просто ждать сброса окна (саморешается). Связано с [[project_wormsoft_credit_plan]], [[ref_host_capacity]].

**NB 2026-08-25 (рецидив через 6 недель, подтверждение диагноза).** Разбор алертов за сутки 24.08 дал редкую полную картину: `FrontierRedisStreamOldestPendingTooOld` (11:19 MSK) и пара `FrontierWormsoftRateLimitBurst` + `FrontierRateLimitBurst` (20:19–20:22 MSK) отгремели в одни сутки, все три погасли сами. Фолбэков за 24ч: **272 `wormsoft_429` + 215 `guard_quarantine` → polza**, 10 → gigachat. То есть механизм этой заметки жив и в августе, `INDEXING_MAX_CONCURRENCY 2→4` его не отменил (и не мог — упирается в латентность polza, а не в семафор).

**Практический вывод — быстрый дискриминатор для дежурного.** Если в суточной выборке `RedisStreamOldestPendingTooOld` соседствует с любым `*RateLimitBurst{upstream=wormsoft}`, причина — выгорание бюджета, и разбирать poison ([[project_enrichment_poison_pending_fix]]) или throughput-ручки НЕ нужно: проверь `sum by (reason) (increase(frontier_llm_fallbacks_total[1h]))` — если ноль, окно Wormsoft уже сбросилось и инцидент закрыт сам. Три причины одного алерта теперь разделяются так:
- poison → delivery_count растёт, `posts` для post_id пуст (закрыто фиксом + DLQ-cap);
- throughput → нет burst-алертов, `wormsoft_429` мало, PEL дренится медленно и ровно;
- **бюджет → парный burst-алерт + сотни `wormsoft_429`/`guard_quarantine`, саморазрешается на сбросе 4ч-окна.**

⚠️ **Частоту причин ранжировать НЕ на чем** (проверено 25.08): retention Prometheus — 8 суток, и за это окно `FrontierRedisStreamOldestPendingTooOld` горел всего **126 мин одним эпизодом** (enrichment_workers; у crawl4ai_workers был свой всплеск раньше 48ч). Июльская частота известна только из этой заметки, не из метрик. Дискриминатор выше — про то, КАК различить причины, а не про то, какая вероятнее.

Важно: burst-правила живут ~25 мин целиком (окно `[15m]` + `for: 10m`), поэтому в утреннем разборе они видны только как «отгремевшее» — искать их надо в `fired_last_24h`, в `now_firing` их почти никогда не будет.

**NB 2026-09-09 (третий эпизод — впервые ЧИСТАЯ throughput-ветка).** Разбор 10.09 нашёл алерт в `fired_last_24h`: горел 09.09 **06:48–07:08 UTC (09:48–10:08 МСК)**, ~25 минут, `pending` с 06:38, погас сам. Пик `oldest_pending_age` за сутки — **3 375 с** при пороге 1800 с.

Дискриминатор из этой заметки впервые отработал в другую сторону, чем 25.08: парного `*RateLimitBurst{upstream=wormsoft}` в сутках **нет вообще**, `sum by (upstream) (increase(frontier_llm_rate_limit_events_total[24h]))` — **пустой вектор**, фолбэков за сутки **43 `chain_escalation` + 6 `guard_quarantine`** (против 272 `wormsoft_429` + 215 `guard_quarantine` в августе). То есть бюджет Wormsoft в этот раз НЕ выгорал, и утренний всплеск — собственно throughput/реклейм: реклейм осиротевших и idle-стрэгглеров на 10-й минуте плюс один консьюмер против булк-ингеста.

**Что это добавляет к заметке.** Раньше здесь были описаны три причины и способ их различить, но не то, что эпизод стал **регулярным утренним явлением**: 13–14.07, 25.08, 09.09 — все три раза одно и то же окно (~09:30–10:10 МСК) и все три раза саморазрешение за 20–30 минут. Практический вывод для дежурного: одиночный утренний `FrontierRedisStreamOldestPendingTooOld` длиной ≤30 мин, погасший сам, — это **ожидаемая форма**, а не инцидент; разбирать стоит только выход за эту форму (длительность, ночное время, рост `delivery_count`, парный burst).

Ограничение прежнее и оно важно: retention Prometheus 8 суток, поэтому «регулярность» здесь собрана из трёх разнесённых наблюдений в этой заметке, а не измерена рядом. Утверждать частоту («каждое утро») по-прежнему не на чем — известно лишь, что за два месяца форма повторилась трижды и ни разу не выродилась в отказ.

**Дополнение к тому же эпизоду 09.09 — живой замер по ходу разгорания.** Разбор 09.09 наблюдал алерт не постфактум, а в `pending` (активен с 06:30 UTC, перешёл в `firing` между 06:41 и 06:46 UTC по `/api/v1/alerts`; расхождение с «06:48» выше — это Prometheus против Alertmanager, эпизод один). Что удалось замерить живьём и чего нет в дискриминаторе выше:

- **Poison снимается прямо по PEL**: `XPENDING stream:posts:parsed enrichment_workers - + 10` дал `delivery_count = 1` у **всех** сообщений, idle ~49 с, а `XLEN stream:posts:parsed:dlq` = 0. Это дешевле и однозначнее, чем идти в `posts` за post_id — poison имеет большой и растущий `times_delivered`, а здесь единица у всей выборки.
- **Бюджет снимается одним запросом**: `frontier_llm_finops_published_remaining{provider="wormsoft"}` = 2 205 231 из 3M, то есть окно даже не начинало выгорать. Логи worker подтверждали: `provider=wormsoft actual_model=gemma4:31b-cloud status=ok` подряд, ни одной ошибки.
- **Форма дренажа**: `pending` циклится 24 → 3 → снова добор пачки, `lag` 311 → 265 за 5 минут. Backlog убывает, но `oldest_pending_age` при этом РАСТЁТ (2157 → 2459 с) — метрика меряет возраст самого старого неподтверждённого ID, а не простой. Не пугаться: рост возраста при падающем `lag` — это норма для догоняющего консьюмера, а не ухудшение.

Порядок проверки, который отработал за три минуты: PEL → бюджет → логи провайдера → темп `lag`. Все четыре read-only.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

тот же алерт 13-14.07 — НЕ poison, а throughput: 1 консьюмер + reindex + выжигание бюджета Wormsoft; INDEXING_MAX_CONCURRENCY 2→4. **25.08:** рецидив подтвердил диагноз (272 wormsoft_429 + 215 guard_quarantine за сутки); частоту причин ранжировать не на чем (retention 8д), но есть дискриминатор — парный *RateLimitBurst{upstream=wormsoft} в fired_last_24h = бюджет, poison/throughput не копать **09.09:** третий эпизод и впервые ЧИСТАЯ throughput-ветка: burst нет, rate_limit_events пусто, 43 chain_escalation + 6 guard_quarantine; окно 09:48-10:08 МСК, пик 3375с, погас сам. Утренний одиночный алерт <=30 мин = ожидаемая форма, а не инцидент
