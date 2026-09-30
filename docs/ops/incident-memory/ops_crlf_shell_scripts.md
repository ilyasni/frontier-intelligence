---
name: ops_crlf_shell_scripts
description: Часть .sh в scripts/ имеют CRLF локально и ломаются на сервере при запуске через bash
metadata: 
  node_type: memory
  type: feedback
  originSessionId: 3d254053-c96a-4031-96f0-067299f2892d
---

Несколько shell-скриптов в `scripts/` хранятся с CRLF-окончаниями в локальном Windows-чекауте (на 2026-06-27: `server-build-stack.sh`, `server-deploy-rebuild.sh`, `server_checks.sh`, `verify_worker_crawl_images.sh`; остальные — LF). После `sync-push` они попадают на сервер как есть и при запуске `bash scripts/server-build-stack.sh` падают с `set: pipefail: invalid option name` (это `\r`, прицепленный к аргументу, а не реальный bash-баг — bash на сервере настоящий, 5.1).

**Why:** rsync переносит файлы байт-в-байт, line endings не нормализуются; репозиторий не под git локально (`Is a git repository: false`), поэтому нет .gitattributes-нормализации.

**How to apply:** запускать такой скрипт через strip CR на лету, не меняя файл:
`ssh frontier-intelligence 'cd /opt/frontier-intelligence && tr -d "\r" < scripts/server-build-stack.sh | bash -s -- worker admin mcp'`.
Постоянное решение — перевести эти 4 файла в LF локально (тогда обычный `bash scripts/...` снова работает). Связано с [[ops_code_deploy_needs_image_rebuild]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

некоторые scripts/*.sh с CRLF → падают на сервере (set: pipefail); запускать через `tr -d '\r' | bash -s --`
