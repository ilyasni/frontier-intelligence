---
name: ops_searxng_engines_gotchas
description: "Три ловушки SearXNG, из-за которых gap-анализ месяцами отдавал ноль: keep_only не включает движки, time_range молча выкидывает движок, пустая выдача кэшируется на час"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 841cfa2c-8035-4dab-8828-1576fc07df51
  modified: 2026-08-03T16:06:16.205Z
---

Диагностика 2026-08-03. `list_missing_signals` был пуст у всех воркспейсов кроме disruption. Причина — **не** «мало движков» (так думало ТЗ), а три независимые ловушки.

## 1. `keep_only` ФИЛЬТРУЕТ, но не ВКЛЮЧАЕТ

`searxng/settings.yml` (серверный, в `.rsync-exclude`, правится только на сервере):
```yaml
use_default_settings:
  engines:
    keep_only: [duckduckgo, startpage, qwant, bing]
```
Выглядит как «четыре движка». Фактически: `keep_only` **вырезает из инстанса всё остальное** (`/config` показывал `total engines: 4`), а `bing` и `qwant` приходят из дефолтов образа с `disabled: true` и остаются выключенными. Реально опрашивались ДВА — duckduckgo (CAPTCHA) и startpage (timeout).

Включать надо явно, отдельным блоком:
```yaml
engines:
  - name: bing
    disabled: false
  - name: seznam
    disabled: false
```

**Следствие:** любой прогон движков «в обход keep_only» (например, через `searx.search.initialize()` в скрипте) измеряет НЕ то, что в инстансе. Проверять только через `GET /config` живого контейнера.

## 2. `time_range` выкидывает движок БЕЗ следа

Движок без `time_range_support` отбрасывается **до отправки** и **не попадает в `unresponsive_engines`**. Ответ — чистая успешная 200 с пустым `results`. Замер: `engines=bing&time_range=month` → 0; `engines=bing` → 10.

Клиент шлёт `time_range=month` (`MISSING_SIGNALS_TIME_RANGE`). Поэтому даже включённый bing давал ноль.

Из живых движков `time_range_support: true` есть у `brave`, `bing news`, duckduckgo, startpage.

## 3. Пустая выдача кэшируется на час

`worker/services/searxng_client.py` пишет нормализованный список в Redis **безусловно**, включая `[]`, TTL `SEARXNG_CACHE_TTL=3600`. Ключ `searxng:v1:<sha256>` считается от `{query, categories, language, time_range, limit}` и **НЕ включает набор движков**. После правки `settings.yml` те же темы час отдают пустоту из кэша.

Перед проверкой чинить так:
```bash
docker compose exec -T redis sh -c 'redis-cli --scan --pattern "searxng:v1:*" | xargs -r redis-cli DEL'
```

Плюс: 200-с-пустотой метрится как `success` (`note_searxng_request(..., "success")`) — ноль и десять результатов метрически неотличимы.

## Бонус: категория `news` может не существовать

Клиент шлёт `categories=general,news`. До правки инстанс отдавал `categories: ['general','web']` — `news` резолвился в никуда молча. Появился только после добавления `bing news` в `keep_only`.

## Рабочая конфигурация (применена 2026-08-03)

`keep_only: [duckduckgo, startpage, brave, bing, bing news, seznam]` + явный `disabled: false` для bing и seznam. Бэкап прежнего: `searxng/settings.yml.bak-before-engines-20260803`.

Результат: 0 → **16–37** результатов по трём проверочным темам (EN tech, EN broad, RU), в том числе с `time_range=month`. brave отдаёт 429 на втором запросе подряд, поэтому одного его мало — вытягивает связка bing + bing news + seznam.

Файл правится ИЗНУТРИ контейнера: на хосте он принадлежит uid 977 и `PermissionError`, а том смонтирован `rw` — `docker compose exec -T searxng python /tmp/patch.py`.

Связано: [[ops_proxy_egress_cloudflare]] (другой класс сетевых отказов), [[ops_llm_truncation_silent_fallback]] (та же болезнь — молчаливый фолбэк вместо ошибки).

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

почему gap-анализ отдавал ноль: `keep_only` фильтрует, но НЕ включает движки; `time_range` выкидывает движок без следа; пустая выдача кэшируется на час
