---
name: ops-three-bashes-on-path
description: "На этой машине три разных bash в PATH; из python subprocess `bash` уезжает в WSL, где /c/... не существует → exit 127, который читается как «команда не найдена» и маскирует поломку харнесса. Пришпиливать C:\\Program Files\\Git\\bin\\bash.exe"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 861291f8-2e0d-4eaa-808f-bd4feb49322a
  modified: 2026-08-16T19:23:27.195Z
---

`where.exe bash` даёт три штуки:

```
C:\Program Files\Git\usr\bin\bash.exe      # Git Bash — им Claude Code исполняет хуки
C:\Windows\System32\bash.exe               # WSL
C:\Users\promo\AppData\Local\...\bash.exe  # App Execution Alias
```

`subprocess.run(["bash", ...])` из Python уезжает **не** в Git Bash. В WSL диск
смонтирован как `/mnt/c/...`, поэтому скрипт по пути `/c/Users/...` (или
`C:/Users/...`) просто не находится, и bash возвращает **127** — тот же код,
что «команда не найдена».

Чем это опасно: 127 не отличается от «сторож не сработал». Набор проверок хука
16.08.26 дважды показал «13 из 24 ok» — половина случаев ждала молчания и
«сходилась» на полностью нерабочем запуске. Лечится не догадками, а
самопроверкой харнесса: заведомый блок обязан дать 2, заведомый пропуск — 0,
и это проверяется ДО измерения.

Правильно: пришпилить интерпретатор `C:\Program Files\Git\bin\bash.exe` и
переводить путь в `/c/...`. Тот же зоопарк — причина, по которой rsync здесь
ходит через `wsl` (см. [[feedback_file_transfer]]).

Связано: [[ops_git_guard_hook]], [[ops_crlf_shell_scripts]], [[ops_powershell_utf8_bom]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

три разных bash в PATH: из python subprocess `bash` уезжает в WSL → exit 127 маскируется под «не сработало»; пришпиливать Git bash
