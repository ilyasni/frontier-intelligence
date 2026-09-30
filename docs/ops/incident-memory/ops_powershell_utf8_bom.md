---
name: ops_powershell_utf8_bom
description: .ps1 в UTF-8 без BOM ломается в PowerShell 5.1 — байт 0x94 из кириллицы/тире читается как «умная кавычка» и рвёт строку; sync-pull.ps1 не запускался вообще
metadata: 
  node_type: memory
  type: reference
  originSessionId: 6c35eeba-7583-4412-abca-3fea83f47cab
  modified: 2026-08-04T09:58:38.164Z
---

**PowerShell 5.1 (`powershell.exe`) читает `.ps1` без BOM как однобайтовую ANSI-кодировку, а не UTF-8.** Кириллица и типографика распадаются на пары байт, и `0x94` в этой таблице — закрывающая «умная» кавычка `”`. PowerShell принимает её за **строковый разделитель**, поэтому строка рвётся посреди `Write-Host`, а ошибка вылезает в неожиданном месте и выглядит не связанной с кодировкой.

Симптом: `The string is missing the terminator: '.` и `Missing argument in parameter list` на строках, где визуально всё правильно.

Диагностика без запуска — сравнить два разбора одного файла:
```powershell
$e1=$null; [void][System.Management.Automation.Language.Parser]::ParseFile($p,[ref]$null,[ref]$e1)
$utf8=[System.IO.File]::ReadAllText($p,(New-Object System.Text.UTF8Encoding $false))
$e2=$null; [void][System.Management.Automation.Language.Parser]::ParseInput($utf8,[ref]$null,[ref]$e2)
"ParseFile=$($e1.Count)  ParseAsUTF8=$($e2.Count)"
```
`ParseFile > 0` при `ParseAsUTF8 = 0` — это ровно она.

Лечение — дописать BOM:
```powershell
$t=[System.IO.File]::ReadAllText($p,(New-Object System.Text.UTF8Encoding $false))
[System.IO.File]::WriteAllText($p,$t,(New-Object System.Text.UTF8Encoding $true))
```

## Живой случай 2026-08-04

`scripts/sync-pull.ps1` (задача Cursor «Sync ← Server») **не запускался ни разу** — две независимые поломки:

1. Висячая запятая после последнего элемента массива, следующей строкой комментарий вместо элемента → `Missing expression after ','`.
2. Отсутствие BOM (описано выше).

Соседний `sync-push.ps1` лежит в той же кодировке и **работает** — ему повезло, что его тире и `→` стоят в комментариях, а не внутри строк. То есть «работает» здесь не значит «безопасен». На 2026-08-04 ещё **восемь** `.ps1` в `scripts/` лежат без BOM с кириллицей и ждут своей строки с тире.

Не путать с [[ops_crlf_shell_scripts]] — там про CRLF в `.sh` на Linux, здесь про кодировку `.ps1` на Windows.

Связано: [[project_docs_audit_2026_08_04]], [[feedback_file_transfer]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

.ps1 без BOM: PS 5.1 читает как ANSI, кириллица рвёт строку; sync-pull.ps1 не запускался вообще
