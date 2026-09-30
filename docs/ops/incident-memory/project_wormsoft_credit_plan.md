---
name: project_wormsoft_credit_plan
description: "Wormsoft account is on \"payed\" plan (3M credits / 4h window); local credit-guard must be set to match, and compose enumerates env vars explicitly"
metadata: 
  node_type: memory
  type: project
  originSessionId: 9ad8015a-b003-41d3-98ea-8ed52c01be8f
---

Wormsoft-аккаунт реально на тарифе **payed**: 3 000 000 кредитов / окно 4ч (14400s). Список тарифов: free 5k/20ч, promo 150k/8ч, simple 500k/5ч, payed 3M/4ч, wormsoft_developer 5M/2ч, wormsoft_boss 10M/1ч. Каждый тариф = своё окно, поэтому при смене надо менять LIMIT и WINDOW_SECONDS вместе.

Локальный credit-guard с 2026-06-12 вынесен в **`worker/wormsoft_credit_guard.py`** (`WormsoftCreditGuard.allow()` / `.record()`); раньше был инлайном в `llm_router_client.py::_allow_wormsoft_credit_budget`. Роутер зовёт его через `self._wormsoft_credit_guard`. По дефолтам config.py стоял на 500k/5ч — это «simple», в 6× ниже реального. Это давало флаппинг алерта `FrontierWormsoftLocalThrottleBurst` (reason=`wormsoft_credit_soft_cap`): при пике mcp_synthesis скользящая сумма за 5ч пересекала soft cap 400k и Wormsoft сбрасывался на polza, окно сдвигалось — алерт resolved → снова firing (saw-tooth). 2026-06-10 откалибровано: `.env` + `docker-compose.yml` → `WORMSOFT_CREDIT_WINDOW_LIMIT=3000000`, `WORMSOFT_CREDIT_WINDOW_SECONDS=14400` (soft 2.4M / hard 2.94M).

**Грабли (важно):** worker/mcp в compose прокидывают WORMSOFT-переменные **поимённо** через `environment: ${VAR:-default}`, а не целиком из `.env`. Правка одного `.env` в контейнер НЕ долетает — ключ должен быть и в `worker.environment` блоке docker-compose.yml (3 блока с `WORMSOFT_CREDIT_THROTTLE_ENABLED`). Файл синхронизируется, поэтому правим локально и пушим (иначе sync-push затрёт серверную правку).

Wormsoft **не отдаёт** account-level remaining-credit API — guard оценивает по собственному rolling-счётчику потребления, живой лимит не виден (мониторить 429-всплески и fallback). mcp_synthesis использует дорогую модель `wormsoft/agent/high` (input 1.0 / output 4.0 кред/M) — главный драйвер расхода.

Связано: [[project_mcp_gateway]], [[ops_worker_recreate_profiles]].
