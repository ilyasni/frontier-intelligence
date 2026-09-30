---
name: ops_admin_user_default
description: "ADMIN_USER в серверном .env НЕ задан — только ADMIN_PASSWORD; имя подставляет сам сервис («admin»). Скрипт, читающий переменную буквально, уходит с пустым именем и получает 401 на каждый вызов"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5162e2f9-5cb5-4e98-ba24-996b104915e8
  modified: 2026-08-06T19:55:31.278Z
---

**2026-08-06.** В `/opt/frontier-intelligence/.env` есть `ADMIN_PASSWORD=`, а **`ADMIN_USER` отсутствует вовсе**. Имя пользователя подставляет сам сервис: `admin/backend/main.py` → `os.environ.get("ADMIN_USER", "admin")`.

Поэтому любой ops-скрипт, читающий переменную из `.env` буквально, уходит в `curl` с **пустым именем**, `secrets.compare_digest(user, "admin")` не сходится, и КАЖДЫЙ вызов возвращает 401.

Так и было в `scripts/reprocess-window.sh` до 06.08. Заход 7 (пункт 44 реестра) вылечил там молчание — скрипт стал честно падать при ненулевом коде, — но **переобработать окно по-прежнему было нельзя**, и выглядело это как «админка не пускает». Питонья половина, `scripts/admin_api_auth.py` → `DEFAULT_ADMIN_USER = "admin"`, дефолт держала с самого начала: две реализации одного и того же разъехались.

**Правильная форма в shell:**
```sh
admin_user="$(read_env_value ADMIN_USER)"
admin_user="${admin_user:-admin}"
admin_password="$(read_env_value ADMIN_PASSWORD)"
```
Креды отдавать `curl` через `--config -` (stdin), а не `-u` — иначе они попадут в `argv` и будут видны в `ps`.

Инвариант держит `tests/test_ops_scripts_contract.py::test_shell_callers_default_the_admin_username`; мутация проверена.

**Проверка гипотезы «дело в имени, а не в пароле»** — один и тот же запрос дважды:
пустое имя → 401, `admin` → 200.

Связано: [[ops_env_no_inline_comments]], [[project_audit_2026_08_06]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

ADMIN_USER в серверном .env НЕТ, сервис подставляет «admin»; скрипт, читающий переменную буквально, получает 401
