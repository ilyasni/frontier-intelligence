---
name: ops_crawl4ai_silent_hang
description: "22–24.09.26 crawl4ai 40 ч молча висел внутри enrich_url: контейнер Up, RestartCount 0, лог пуст, 5 сообщений в PEL. Видно ТОЛЬКО по idle консьюмера в XINFO CONSUMERS. Лечение — рестарт; фикс — бюджет 180 с на URL + reset_browser (24.09)"
metadata:
  type: project
  modified: 2026-09-24
---

**Что было.** 22.09.2026 в 14:28:18 UTC crawl4ai перестал читать `stream:posts:crawl`. Процесс
жив (CPU 0,7 %), рестартов 0, последняя строка лога — `Rate limited medium.muz.li`, дальше
тишина. `FrontierRedisStreamOldestPendingTooOld` загорелся уже в 14:57, `LagHigh` — 23.09 17:34,
но никто не действовал 40 часов: утренний разбор 23.09 это не закрыл. К 24.09 лаг 2991,
PEL 5, idle консьюмера `crawl4ai-1` 144 300 с. PIDs в контейнере 489 — chromium-рендеры
копились с 12.09.

**Как отличить от других сбоев стрима.** `docker ps`/healthcheck зелёные (healthcheck у
crawl4ai нет вовсе). Решает одна команда:
`docker exec frontier-intelligence-redis-1 redis-cli XINFO CONSUMERS stream:posts:crawl crawl4ai_workers`
— `idle` в миллисекундах сопоставимо с возрастом старейшего pending = консьюмер стоит, а не
медленный. У enrichment это было бы throughput ([[ops_enrichment_throughput]]) — там idle малый.

**Причина (по коду, стек не снят — процесс убит рестартом).** В `enrich_url` таймауты были
только у `page.goto` (45 с) и aiohttp (30 с). У `context.new_page()`, `page.content()`,
`page.title()` и `page.close()` в `finally` — нет. Один заклинивший chromium останавливал цикл.

**Фикс 24.09 (выкачен: образ пересобран, контейнер пересоздан 07:09 UTC):**
- `crawl4ai_service.URL_BUDGET_SEC = 180` — `asyncio.wait_for` вокруг `enrich_url`; при
  превышении `note_crawl_outcome("url_budget_exceeded")` + `engine.reset_browser()`.
  180, а не меньше: законный путь aiohttp 30 с + сон по 429 до 120 с.
- `page.close()` в `finally` — под `wait_for(BROWSER_CLOSE_TIMEOUT=10)` с глушением.
  **Ловушка:** в 3.11 `wait_for` после таймаута ЖДЁТ завершения отменённой задачи; голый
  `await page.close()` в finally на мёртвом рендерере повесил бы саму отмену, и бюджет был бы
  бесполезен.
- `reset_browser()` обнуляет ссылки ДО закрытия, каждый close/stop под таймаутом.
- Тест `tests/test_crawl4ai_url_budget.py` (3 шт.). Грабля: пакет `crawl4ai` в conftest
  подменён `MagicMock` (`tests/stub_policy.py`) и не является пакетом — модули грузятся через
  `importlib.util.spec_from_file_location`, `crawl4ai.enrichment_engine` подкладывается в
  `sys.modules` на время загрузки. Гонять в образе `frontier-intelligence-crawl4ai`
  (там есть playwright); в admin-образе тест скипается.

**Не закоммичено.** В `crawl4ai/*.py` на сервере с 24.08 лежат незакоммиченные правки
(block-page, shell-host, article root) — они же в образе. Мой фикс лёг поверх; коммит с
pathspec утащил бы и их, поэтому оставлено владельцу.

**Проверка, что фикс работает:** `frontier_crawl_outcomes_total{reason="url_budget_exceeded"}` —
при следующем зависании счётчик вырастет, а лаг — нет.

Смежное: [[ops_crawl_403_medium_night_flap]], [[ops_code_deploy_needs_image_rebuild]].
