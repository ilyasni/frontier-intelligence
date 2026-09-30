---
name: ops_ntfy_message_size_strict_limit
description: "ntfy 2.28.0 считает тело РОВНО 4096 байт вложением (util.Peek read==limit) → без attachment-cache HTTP 400 code 40014; кэп в коде 3800; проверено 11.09.26 живым sender'ом"
metadata: 
  node_type: memory
  type: project
  originSessionId: d300e08b-77cb-4d42-a70c-f67fcb70bda0
  modified: 2026-09-11T07:59:10.960Z
---

11.09.2026: `alert-triage-deliver.sh send` упал с `HTTP 400` — дайджест 5595 байт усекался
до `_MAX_MESSAGE_BYTES = 4096` и уходил ровно 4096-байтным телом. Замер живым sender'ом
из admin: **4096 → 400** `{"code":40014,"error":"invalid request: attachments not allowed"}`,
**4095 → 200**. Причина в ntfy: `util.Peek(body, message-size-limit)` ставит
`LimitReached: read == limit`, и `handlePublishBody` уводит такое тело в attachment-ветку;
на VPS 109 (`ntfy.produman.studio`, root по ключу, ntfy 2.28.0) attachment-cache выключен.

Проверка масштаба по nginx на VPS 109: за всю историю ровно один 400 от python-httpx —
гипотеза «все send с 09.09 потеряны» опровергнута (10.09 был skip-режим, 09.09 — до деплоя).

**Why:** граница у ntfy строгая (`<`, не `<=`), а sender до фикса выбрасывал только HTTP-код —
диагностика шла догадкой.

**How to apply:** кэп `_MAX_MESSAGE_BYTES = 3800` в `admin/backend/services/ntfy_alerts.py`
и `MAX_MESSAGE_BYTES = 3800` в `scripts/notify_ntfy.py`; тест
`test_message_cap_is_strictly_below_ntfy_server_limit` пинит `< 4096`. Sender теперь пишет
`code`/`error` из JSON-ответа ntfy в лог и в текст ошибки — при следующем 400 смотреть их,
а не гадать. Admin — образ: правка Python требует `server-build-stack.sh admin` + recreate
(см. [[ops_code_deploy_needs_image_rebuild]], [[ops_compose_recreate_name_conflict]]).
Копия `notify_ntfy.py` в `pve_orchestrator/scripts/netwatch/` всё ещё проверяет `> 4096`.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

11.09.26 ntfy 2.28.0: тело РОВНО 4096 байт = вложение → 400 code 40014 (attachment-cache выключен); 4095 проходит; кэп 3800 в admin sender и notify_ntfy.py; за всю историю потерян ОДИН дайджест (nginx VPS 109), не все с 09.09; sender теперь пишет code/error ntfy
