---
name: ops_source_enable_is_two_actions
description: "Включение источника — ДВА действия: PATCH /toggle и правка is_enabled в config/sources.yml; bootstrap перезаписывает флаг из YAML и молча выключает обратно"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 841cfa2c-8035-4dab-8828-1576fc07df51
  modified: 2026-08-03T19:34:46.920Z
---

`admin/backend/services/bootstrap_configs.py` делает

```sql
INSERT INTO sources (...) VALUES (...)
ON CONFLICT (id) DO UPDATE SET
    ...
    is_enabled = EXCLUDED.is_enabled,
    ...
```

То есть **YAML всегда побеждает БД**. Любой `POST /api/sources/bootstrap?workspace_id=...` возвращает `is_enabled` к тому, что записано в `config/sources.yml`.

**Следствие:** включить источник только через `PATCH /api/sources/{id}/toggle` — недостаточно. Флаг доживёт до ближайшего bootstrap и молча слетит: ни ошибки, ни строчки в логе, источник просто перестанет качать.

Поймано 2026-08-03 на `auto_rss_arxiv_cs_hc_automotive`: включён руками, два успешных прогона, в YAML оставался `false`. Нашёл это контрактный тест `tests/test_sources_config_contract.py::test_auto_batch_enabled_flags_match_the_recorded_state` — он фиксирует ожидаемое состояние батча `auto_*` и краснеет при расхождении.

**Правило:** включение/выключение источника = PATCH + правка YAML + push. Проверка после — `AUTO_BATCH_EXPECTED_ENABLED` в тесте должен совпадать и с файлом, и с БД.

Отдельно помнить: `config/sources.yml` — **частичное зеркало** (168 записей против ~247 строк в БД). Источники, которых в YAML нет вообще (например `rss_tesla_blog`), контрактными тестами не видны и bootstrap их не трогает. См. [[ops_source_management]].

Связано: [[project_channel_spec_impl]], [[ops_cron_minute_step_collapse]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

bootstrap перезаписывает `is_enabled` из YAML, поэтому один PATCH /toggle слетает молча; включение = PATCH + правка sources.yml
