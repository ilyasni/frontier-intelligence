---
name: ops_llm_routing_change
description: "Как менять LLM-модели/роутинг в Frontier: enrichment-модель через runtime-роутинг (Redis+DB, hot-reload), polza/judge через .env+compose. Грабли heredoc stdin-drain и env-проброса."
metadata: 
  node_type: memory
  type: reference
  originSessionId: 20eb9dbb-a059-4bd1-bdef-468212ba3d70
---

Смена LLM-моделей в Frontier (сделано 2026-07-14: enrichment gemma-3-12b→**gemma-4-31b**, polza deepseek-v3.2→**deepseek-v4-flash**). См. контекст [[ops_enrichment_throughput]].

**Где какая модель задаётся:**
- **Enrichment (relevance/concepts/valence)** — per-task runtime-роутинг, НЕ .env. Источник: `effective_llm_routing(settings, mode, overrides)` где overrides = Redis-ключ `frontier:runtime:llm_routing` (`worker/llm_router_client.py:199-204,253`). Дефолт primary=wormsoft `wormsoft/agent/medium`, fallback-цепочка `openrouter/free → polza/<model> → gigachat`. Реально polza-модель в fallback = что записано в runtime-роутинге (было `google/gemma-3-12b-it`). Воркер **hot-reload**-ит из Redis без рестарта (перечитывает per-refresh). `route_model_for_task`/`route_fallbacks_for_task` берут из `routing_settings` (=llm_routing), **policy_v2 в выбор модели enrichment НЕ вмешивается** (в ключе `llm_control_plane_policy_v2` та же модель дублируется, но не она рулит).
- **Владелец ключа `llm_routing`** — только admin settings API (`admin/backend/routers/settings.py:232-236`): пишет DB `admin_runtime_settings[llm_routing_v1]` (jsonb) + зеркалит в Redis. **ВАЖНО:** менять надо ОБА хранилища — иначе `_llm_routing_payload` на admin-GET перезеркалит старое значение из БД поверх Redis (revert). БД=frontier/frontier.
- **Polza default/synthesis** — `.env` `POLZA_TEXT_MODEL`/`POLZA_SYNTHESIS_MODEL` (проброшены в compose worker env). Judge (novelty/entity) fallback — `NOVELTY_JUDGE_FALLBACK_MODEL` (primary `NOVELTY_JUDGE_MODEL` дефолт уже `deepseek-ai/deepseek-v4-pro` через wormsoft). Все — env → нужен recreate worker (не restart).

**Как менял (рецепт):**
```
# 1. Роутинг (hot-reload, без рестарта): DB + Redis
docker compose exec -T postgres psql -U frontier -d frontier -c \
 "UPDATE admin_runtime_settings SET value=replace(value::text,'OLD','NEW')::jsonb,updated_at=NOW() WHERE key='llm_routing_v1';" </dev/null
docker exec -i worker python -c "...r.set(k, r.get(k).replace('OLD','NEW'))" </dev/null
# 2. Polza/judge .env + recreate
sed -i 's#^POLZA_TEXT_MODEL=.*#...#' .env   # + SYNTHESIS + NOVELTY_JUDGE_FALLBACK_MODEL
docker compose --profile core --profile worker up -d worker
```

**ГРАБЛИ #1 — env-проброс:** worker получает env НЕ через `env_file: .env`, а через явный список `environment:` в `docker-compose.yml`. Добавил `NOVELTY_JUDGE_FALLBACK_MODEL` в `.env`, а он **не появился** в контейнере — пока не дописал строку `NOVELTY_JUDGE_FALLBACK_MODEL: ${...:-...}` в блок worker в compose. И `docker-compose.yml` синкается из локального репо → править ОБА (local Edit + сервер), иначе sync-push затрёт. Якорь: `POLZA_VISION_MODEL:` уникален в блоке worker.

**ГРАБЛИ #2 — heredoc stdin-drain:** в `ssh host 'bash -s' <<EOF` команда `docker compose exec -T` (и `docker exec -i`) **вычитывает stdin = сам heredoc** и «съедает» все последующие строки скрипта → выполняется только до первого docker-exec, остальное молча пропадает (мутация НЕ применяется). Лечение: `</dev/null` в конце каждого docker-exec. (Аналог бага «первый вывод есть, дальше тишина».)

**Латентность/цена моделей на polza (замер 2026-07-14, billed в ₽):** `google/gemma-4-31b-it` ~2.3с, дёшево — ✅ enrichment (совпадает с wormsoft gemma4:31b). `deepseek/deepseek-v4-flash` ~2.7с, reasoning-модель (+reasoning-токены), чистый JSON — ✅ judge/synthesis. `deepseek/deepseek-v4-pro` ~12.5с и ×10 цена — ❌ не для пайплайна. Проверка модели: `docker exec worker python -c "httpx.post(POLZA_BASE_URL+'/chat/completions',...)"`; каталог `/models` (381 шт). Связано с [[project_wormsoft_credit_plan]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

как менять LLM-модели: enrichment через runtime-роутинг (hot-reload), polza/judge через .env+compose; грабля heredoc stdin-drain (нужен `</dev/null`)
