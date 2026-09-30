---
name: ops_wormsoft_guard_quarantine_not_budget
description: "Фолбэк wormsoft→polza с reason=guard_quarantine бывает двух разных природ — выгорание тарифного окна и карантин модели после таймаутов. Различает их пара метрик: rate_limit_events{upstream=wormsoft} и frontier_wormsoft_credit_utilization_ratio против soft_cap 0.8. 31.08.2026: 479 фолбэков при утилизации 4.4% и нуле rate-limit — это карантин, бюджет копать не надо."
metadata:
  node_type: memory
  type: project
  modified: 2026-08-31
---

Замер 31.08.2026 (ежедневный разбор алертов). За сутки `sum by (from_provider,to_provider,task,reason) (increase(frontier_llm_fallbacks_total[24h]))` показал **479 фолбэков wormsoft→polza с `reason=guard_quarantine`** (concepts 184, relevance 174, valence 121). По памяти [[ops_enrichment_throughput]] это выглядит как выгорание тарифного окна Wormsoft — и это неверный вывод.

**Два разных механизма дают один и тот же `guard_quarantine`:**

| | выгорание бюджета | карантин модели |
|---|---|---|
| `increase(frontier_rate_limit_events_total{upstream="wormsoft"}[24h])` | сотни (25.08: 272 шт. `wormsoft_429`) | **ноль** |
| `frontier_wormsoft_credit_utilization_ratio` | подходит к `soft_cap_ratio` = 0.8 | далеко внизу |
| парный `*RateLimitBurst{upstream=wormsoft}` в `fired_last_24h` | есть | нет |
| что делать | ждать окна / поднимать тариф | смотреть таймауты апстрима |

Замер 31.08: `credit_window_usage` 130 785 из `credit_window_limit` 3 000 000 → **утилизация 0.0436**, максимум за сутки 0.31 при soft-cap 0.8 и hard-cap 0.95. `rate_limit_events` по wormsoft — пустой вектор (единственный ряд за сутки: `crawl4ai/http_origin`, 2 события). Значит окно не выгорало и близко, а guard увёл трафик по другой причине: 65 таймаутов (`reason=wormsoft_timeout`: concepts 22, relevance 29, valence 14) заставили его посадить модель в карантин, и весь карантинный интервал запросы уходили в polza.

Здоровье провайдера при этом ровное: **wormsoft 6 183 ok против 9 error за сутки**. То есть 479 «фолбэков» — не отказ, а штатная работа guard'а: он снял ~8% трафика с провайдера, который в целом отвечал.

⚠️ **Метрики окна живут на двух инстансах** — `worker:9090` и `mcp:8100`, с раздельными счётчиками (31.08: 130 785 и 69 249 при одном и том же лимите 3 000 000). Смотреть надо тот, чей сервис фолбэчит, иначе получишь чужую утилизацию. Имена метрик легко перепутать: рабочие — `frontier_wormsoft_credit_window_usage` / `_window_limit` / `_utilization_ratio` / `_soft_cap_ratio` / `_hard_cap_ratio`; регулярка вида `frontier_wormsoft_(credits_used|credits_remaining|guard.*|quarantin.*)` не матчит **ничего**.

⚠️ **В логах worker карантина не видно.** `docker logs --since=26h frontier-intelligence-worker-1 | grep -iE "quarantin|guard"` → 0 строк. Как и в [[ops_openrouter_403_worker_no_proxy]], событие живёт только в метриках; `grep` по логам тут бесполезен и создаёт ложное «ничего не происходило».

**Сопутствующее наблюдение того же прогона: два burst-правила на один инцидент.** Таймауты 31.08 13:16–13:26 UTC подняли одновременно `FrontierWormsoftFallbackBurst` (его регулярка ловит `wormsoft_timeout` явным перечислением) и `FrontierProviderOutageFallbackBurst` (ловит тот же reason своим хвостом `.*_(timeout|connection|5xx|unavailable)`). Инцидент один, имён в `fired_last_24h` два, и второе имя уводит к гипотезе «отказ провайдера». Ровно тот же класс, что двойник Text/Vision в [[ops_openrouter_403_worker_no_proxy]] и [[ops_alert_noise_and_silent_tools]]: имя правила читается как утверждение о причине, а причину задают метки.

Смежное: [[project_wormsoft_credit_plan]] (тариф payed, 3M кредитов на окно), [[ops_enrichment_throughput]] (соседний по симптомам случай, где причина ДЕЙСТВИТЕЛЬНО была бюджетной).


**NB 03.09.2026 — двойник правил ЗАКРЫТ** (коммит `97194eb`). Наблюдение из абзаца выше про два имени на один инцидент исправлено: в `FrontierProviderOutageFallbackBurst` добавлен `from_provider!="wormsoft"`.

Важная тонкость, стоившая одного отвергнутого варианта: исключать надо по **from_provider**, а НЕ по reason. Оба правила содержат голые литералы `provider_unavailable|upstream_5xx|timeout|connection` — негативный матчер `reason!~"wormsoft_(...)"` снял бы только префиксные формы (`wormsoft_timeout`) и оставил пересечение открытым ровно на самом тяжёлом режиме отказа, когда роутер отдаёт беспрефиксную категорию. Дописывать голые токены в `reason!~` тоже нельзя: матчеры соединяются AND по всем провайдерам, и это выключило бы покрытие `timeout`/`connection` для gigachat, polza и openrouter.

Побочно: `guard_unavailable` (отказ Redis гарда, `worker/wormsoft_guard.py`, есть и в `openrouter_guard.py`) ловился ТОЛЬКО outage-правилом через хвост `.*_unavailable` — вместе с исключением wormsoft он выпал бы из обоих правил, поэтому добавлен в перечень wormsoft-правила той же правкой. Обе стороны закрыты юнит-тестами promtool, мутационно проверено.

⚠️ Знаменатель `FrontierLocalThrottleVsOutageMismatch` использует ТОТ ЖЕ селектор и намеренно НЕ тронут: сужение знаменателя задрало бы отношение throttle/outage и дало ложные срабатывания. Теперь слово «outage-like» в одном файле значит две разные вещи — при следующем расширении класса «отказ провайдера» правь оба вхождения осознанно, а не грепом.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

`guard_quarantine` бывает двух природ: выгорание окна ИЛИ карантин модели после таймаутов. Различители — `rate_limit_events{upstream=wormsoft}` и `credit_utilization_ratio` против soft-cap 0.8. **31.08:** 479 фолбэков при утилизации 4.4% и нуле rate-limit = карантин, бюджет не копать; метрики окна раздельные на worker:9090 и mcp:8100; в логах события нет вовсе
