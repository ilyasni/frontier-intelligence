# Handoff: серверные скрипты на compose-profiles.sh

base_sha: cd1202a
written_by: claude-code
state: done · verified with docker compose --dry-run

## Понимание задачи

Владелец попросил перевести серверные скрипты с инлайновых `--profile` на единое определение наборов
`scripts/compose-profiles.sh` (после исправления `server-recreate-admin.sh`, `01d007d`).

## Сделано

15 скриптов: после `cd` — `. ./scripts/compose-profiles.sh` и `frontier_assert_profiles`, инлайновые
`--profile` убраны (действует `COMPOSE_PROFILES`, по умолчанию полный набор; у `server-build-stack.sh` —
`FRONTIER_PROFILES_BUILD`). `-f` там, где его не было, не добавлялся (override-файла на сервере нет).

- `server-compose-build-with-fix.sh` был **реально сломан**: `--profile core --profile ingest` падал на разборе
  проекта (`ingest depends on undefined service "xray"`) при сборке любого сервиса.
- Остальные старые команды работали (compose сам включает профиль явно названного сервиса; ломается,
  только если не включён профиль его зависимости — как было у `up admin` без `xray`).
- `server-apply-sql-migrations.sh`: сбой рестарта теперь печатает предупреждение вместо `2>/dev/null`.
- `server-prewarm-fastembed.sh`: от case с профилями осталась проверка допустимого сервиса (worker|mcp).
- `server-apply-runtime-mode.sh`: печатает фактический `COMPOSE_PROFILES` вместе с командой.

## Validation

- `bash -n` всех 15 — ok; CR-байтов 0; инлайновых `--profile` вне комментариев не осталось.
- `docker compose --dry-run` новых команд: restart worker/ingest/crawl4ai/admin, up xray+ingest, up paddleocr,
  up worker, build ingest/mcp/paddleocr/worker — ok. `run`/`exec` dry-run не поддерживает: проверено, что
  сервисы разрешаются. `server-apply-runtime-mode.sh no-vision|full-vision --dry-run` — ok.

## Makefile (тот же день, по просьбе владельца)

- В `compose-profiles.sh` добавлены `FRONTIER_PROFILES_CORE`, `_INGEST` (core,ingest,xray), `_ADMIN` (core,admin,xray).
- Все 8 наборов Makefile читаются из скрипта функцией `profile_set` (`:=`, один раз при разборе).
- `export COMPOSE_PROFILES ?= $(ALL_PROFILES)`: цели без своего набора (logs, ps, restart-%, shell-%, init, healthz)
  получают полный. **`make logs` был сломан:** без набора compose не видит ни одного сервиса — 0 строк;
  теперь 18. Заданный в окружении `COMPOSE_PROFILES` сохраняется.
- Проверено на сервере: `make check-profiles` — 8/8 OK; `make -n up-*`/`down` — верные наборы.

## Что дальше

- Локальная копия `scripts/server-deploy-rebuild.sh` содержит CR (серверная — нет): при rsync-push проверить.
