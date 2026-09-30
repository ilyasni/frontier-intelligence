---
name: ref_code_conventions_gotchas
description: "Non-obvious code conventions in frontier-intelligence — logging idiom in worker, manual_jobs stdout contract"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 9ad8015a-b003-41d3-98ea-8ed52c01be8f
---

Непрозрачные конвенции, важные при рефакторинге frontier-intelligence:

1. **worker-пакет логирует через stdlib `logging`, НЕ structlog** — несмотря на правило в CLAUDE.md. Идиома по всему `worker/`: `import logging; logger = logging.getLogger(__name__)`, вызовы вида `logger.warning("event_name", exc_info=True)` (имя-события строкой + `exc_info`, без structlog-kwargs — stdlib их не примет). При добавлении логов в worker следуй этому, а не structlog. (Сервис `crawl4ai` наоборот использует structlog: `log = structlog.get_logger()`.)

2. **`admin/backend/manual_jobs.py` использует `print(json.dumps(...))` намеренно** — это НЕ нарушение запрета print(). Это машинный stdout-протокол: `admin/backend/scheduler.py:400` запускает модуль как subprocess и парсит stdout через `json.loads`. Замена print→logger сломает планировщик. Не «чинить».

3. SQLAlchemy 2.x (`select()`) и Pydantic v2 правила в коде уже соблюдены — `.query()` и `@validator` отсутствуют (проверено грепом 2026-06-12).

Связано: [[ops_worker_recreate_profiles]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

worker логирует stdlib logging (не structlog); manual_jobs print() — намеренный stdout-протокол
