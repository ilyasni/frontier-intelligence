---
name: ops-redis-oom-stream-trim
description: "Redis OOM из-за нетримленных стримов кладёт ingest+enrichment+поиск разом; lag/pending при этом = 0, алертов нет"
metadata: 
  node_type: memory
  type: project
  originSessionId: 102b6a66-daf9-460a-ba28-71e2fdafbfb1
  modified: 2026-07-31T06:33:38.362Z
---

31.07.2026 весь пайплайн стоял ~9ч: Redis упёрся в `maxmemory 512mb`, ответ `OOM command not
allowed when used memory > 'maxmemory'` на КАЖДУЮ запись. Симптом, с которого начали, —
`search_frontier` отдаёт 500.

**Цепочка:** `stream:posts:parsed` вырос до 61.5k событий ≈ 836MB (~13KB на событие — внутри
полный текст поста). Тримминг в коде БЫЛ (`RedisClient.xadd(maxlen=100_000)`), но потолок
недостижимо высокий: 100k никогда не набиралось, а память кончалась на 61k. У стримов нет TTL,
политика `volatile-ttl` вытесняет только ключи с TTL → вытеснить стримы Redis не мог.

**Почему не заметили — два слепых пятна:**
1. Алертов на память Redis нет вообще, только `frontier_redis_stream_lag/pending`. А они
   показывали **0**, потому что пайплайн встал на стороне ПРОДЮСЕРА: ingest не мог сделать
   XADD, консьюмеры разгребли всё и выглядели идеально здоровыми. Этот отказ не даёт лага.
2. Утренний alert-triage 31.07 не выдал дайджест (см. [[project_daily_alert_triage_loop]]).
   Фактически firing были только `FrontierNoNewPosts` + три `*RefreshStale` (admin-джобы
   пишут `last_ok` в Redis — они упали первыми, за ~1.5ч до ingest: ранний индикатор).

**Чинили:** `CONFIG SET maxmemory 2gb` (мгновенно, обратимо) → `XTRIM ... MAXLEN 10000` по всем
пяти стримам → 512M ушло в 89M. Данные не потерялись: у ingest есть guard `partial_publish` —
при неудачном XADD чекпоинт не двигается, события перезабираются на следующем прогоне.

**Закрепили в коде:** `STREAM_MAXLEN = 10_000` в `shared/redis_client.py` (было 100_000),
`--maxmemory 2gb` в docker-compose.yml — менять согласованно. `volatile-ttl` оставлен намеренно:
TTL есть только у кэша эмбеддингов, под давлением вытесняется он, а стримы целы.
Плюс `admin/backend/routers/pipeline.py` ходил сырым aioredis в обход обёртки — проставлен maxlen.

**Отдельный баг, из-за которого падал именно поиск:** `worker/gigachat_client.py` — запись
вектора в кэш (`setex`) не была обёрнута в try. Вектор уже посчитан, но ошибка записи
поднималась наружу и убивала весь запрос 500-ой. Обёрнуты и запись, и чтение кэша.
Урок общий: **best-effort кэш никогда не должен ронять основной путь** — рядом
`provider_budget_manager.record_execution_receipt` то же самое делал правильно (ловил и логировал).

**Не сделано (осознанно):** алерт на память Redis. Слепое пятно остаётся — при повторе снова
узнаем только по `FrontierNoNewPosts` через 6ч.

Связано: [[ops_prometheus_alert_deploy]], [[ops_enrichment_throughput]], [[ref_host_capacity]]

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

31.07.26 Redis OOM (стримы без тримминга) положил ingest+enrichment+поиск на 9ч; lag/pending=0 → алерты молчат
