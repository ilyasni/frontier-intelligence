---
name: ref_openrouter_credit_metric
description: Две гочи интеграции с OpenRouter — /key.limit_remaining ≠ баланс аккаунта, и X-RateLimit-Reset приходит в МИЛЛИСЕКУНДАХ (парсинг сырым float() давал вечный карантин)
metadata: 
  node_type: memory
  type: reference
  originSessionId: 61aa9556-3194-451b-a69a-c72a8fcf65a1
  modified: 2026-08-02T11:09:49.292Z
---

Гоча OpenRouter кредитов (разбор 2026-07-12): алерт **FrontierOpenRouterCreditLow** горел «0 credits», хотя на аккаунте ~$20.

- `GET /api/v1/key` → `limit_remaining` = остаток **спенд-лимита самого ключа**, а не баланс. У ключа без лимита (`limit: null`) приходит `limit_remaining: null`, а код (`_normalize_key_payload._number`, `metrics.py set(float(x or 0.0))`) превращал `null → 0.0` → ложный алерт.
- Реальный баланс = `GET /api/v1/credits`: `total_credits − total_usage`. Наш ключ: total_credits=20, total_usage≈0.018 → **~$19.98**. `is_free_tier=false` (тариф платный).

**Фикс (задеплоен):** `fetch_openrouter_key()` теперь дополнительно тянет `/credits` (best-effort, через тот же xray-proxy), кладёт `credit_balance`; новый gauge `frontier_openrouter_credit_balance`; алерт переведён на `frontier_openrouter_credit_balance < 5`. `frontier_openrouter_key_limit_remaining` остался (0.0 у безлимита), но с алертом больше не связан. Метрика обновляется только внутри процесса admin (in-process registry) — рефреш ключа идёт на старте + cron `*/5`. Деплой: пересборка **admin**-образа + recreate (профили `core..admin`, admin depends_on xray → нужен профиль xray), рестарт **prometheus** (bind-mount alerts.yml, см. [[ops_prometheus_alert_deploy]]). Правки: [admin/backend/services/openrouter_key.py], [shared/metrics.py], [prometheus/alerts.yml], тест в tests/test_openrouter_key_service.py (6 passed). См. также [[project_wormsoft_credit_plan]].

---

## Гоча №2 — X-RateLimit-Reset приходит в МИЛЛИСЕКУНДАХ (исправлено 2026-08-02)

Алерт **FrontierOpenRouterModelQuarantineBurst** (`sum by (service) (frontier_openrouter_model_quarantine{service="admin"}) >= 3`). 2026-08-01 17:20Z проба здоровья упёрлась в дневной лимит free-тарифа, получила 429 с `X-RateLimit-Reset: 1785628800000`, а `openrouter_health.py` парсил его сырым `float()` → `in_quarantine_until = 1785628800000.0` = **29 апреля 58554 года**. 14 из 16 бесплатных моделей выпали из ротации навсегда.

**Почему выглядело как самоизлечение:** ключи `or:health:{model_id}` живут с TTL 86400 (`DEFAULT_HEALTH_TTL_SEC`), поэтому карантин «рассасывался» ровно через сутки и алерт возвращался следующей ночью. Классическая ловушка «оно само прошло» — приучает игнорировать алерт.

**Фикс:** общий модуль `shared/openrouter_limits.py` — `parse_rate_limit_reset()` (мс / секунды / относительное смещение) и `clamp_quarantine_until()` с потолком `MAX_QUARANTINE_SEC = 86400`. Потолок применяется И на записи (429-ветка `record_call_result`), И на ЧТЕНИИ в `_load_health`, чтобы уже отравленные значения в Redis не ждали TTL. Все три потребителя заголовка переведены на общий модуль: `admin/backend/services/openrouter_health.py` (был сломан), `worker/openrouter_client.py`, `worker/openrouter_text_client.py` — раньше корректная реализация жила приватной в worker, а admin имел свою.

**Разовая зачистка Redis:** отравленные значения потолком не снимаются, а ограничиваются сутками вперёд — что хуже правды, если честный reset уже в прошлом. Обнулять напрямую: пройти `redis-cli --scan --pattern "or:health:*"`, и где `in_quarantine_until > 10^10` — `HSET <key> in_quarantine_until 0`. Пропускать `or:health:probe_cursor` (не хэш, отдаёт WRONGTYPE).

**Тесты:** `tests/test_openrouter_rate_limit_reset.py` (14 кейсов) — до этого парсер не был покрыт вообще, поэтому баг и дожил до прода. Деплой: пересборка admin+worker, recreate. Результат: `usable=16 quarantined=0`, алерт снят.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

/key.limit_remaining ≠ баланс (реальный в /credits); X-RateLimit-Reset в МИЛЛИСЕКУНДАХ — сырой float() дал карантин до 58554г, исправлено 02.08
