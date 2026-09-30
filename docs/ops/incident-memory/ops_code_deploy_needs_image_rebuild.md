---
name: ops_code_deploy_needs_image_rebuild
description: "Изменения Python-кода на сервере требуют ПЕРЕСБОРКИ образа (worker/admin/mcp), не только rsync+restart — код запечён в /app, тома кода нет."
metadata: 
  node_type: memory
  type: reference
  originSessionId: b69c9e3d-4231-4552-a5c7-a2cdc1467d35
  modified: 2026-08-04T15:07:28.483Z
---

Контейнеры worker/admin/mcp запускают код из **запечённого образа** (`/app/...`), тома с кодом НЕТ (единственный mount у worker — fastembed_cache → /cache). Поэтому `rsync` на хост + `docker compose restart` **НЕ обновляет код** в контейнере — `restart` переиспользует старый образ.

Чтобы код реально поехал:
1. rsync файлов на хост (`/opt/frontier-intelligence/`).
2. `bash scripts/server-build-stack.sh worker admin mcp` (DOCKER_BUILDKIT=0; есть overlay-fallback для worker/admin/mcp как обход BuildKit+AppArmor — см. [[ops_worker_recreate_profiles]] и docs/ops-server-troubleshooting.md).
3. `docker compose ... up -d --force-recreate worker admin mcp` (нужны профили core+xray+admin для admin; см. [[ops_worker_recreate_profiles]]).

Проверка, что код в контейнере: `docker exec <c> python -c "import mod; print(hasattr(mod,'new_symbol'))"`.

**Что меняет код (требует rebuild):** worker/* (enrichment, semantic_clustering), admin/* , mcp/*, shared/* . **Что НЕ требует rebuild:** SQL-миграции (psql напрямую), env в docker-compose.yml (применяется при recreate контейнера).

## 🔴 `config/*.yml` ТОЖЕ ЗАПЕЧЁН (проверено 04.08.2026)

Прежняя оговорка «config/*.yml если читается с хоста» вводила в заблуждение: **с хоста он не читается**. У `admin` смонтированы только `runtime/` и `admin/frontend`; `config/` лежит в образе. Значит правка `config/workspaces.yml` локально + rsync **не меняет ничего**, потому что `bootstrap_workspaces_from_config()` читает `/app/config/workspaces.yml` ИЗ ОБРАЗА.

Опаснее всего то, что bootstrap при этом **рапортует успехом**: `{"status":"ok","bootstrapped":["disruption",...]}` — и записывает в БД содержимое устаревшего файла (у меня — пустой `extra` вместо нового блока). На 04.08 на диске, в образе `admin` и в образе `worker` лежали **три разные версии** `workspaces.yml`.

Обход без пересборки:
```bash
docker cp config/workspaces.yml frontier-intelligence-admin-1:/app/config/workspaces.yml
docker cp config/workspaces.yml frontier-intelligence-worker-1:/app/config/workspaces.yml
# затем bootstrap; ОБЯЗАТЕЛЬНО </dev/null, иначе docker exec -i вычитает остаток скрипта
docker exec -i frontier-intelligence-admin-1 python -c "..." </dev/null
```
**Проверять по `md5sum` на диске и в контейнере, а не по отчёту bootstrap.**

**🔴 ГРАБЛЯ CRLF при полном sync-push (2026-06-26):** Windows-локаль держит .sh с CRLF. Полный `sync-push.ps1` (mtime-based -avz) залил их на сервер → `bash scripts/server-build-stack.sh` упал на `set -euo pipefail\r` («pipefail: invalid option name») и СБОРКА МОЛЧА не происходила (образ оставался старый, exit 0 от tail). Это сломало мой вывод из №2-divergence «полный sync безопасен» — НЕ безопасен из-за CRLF (checksum-dry-run 0-diff это НЕ поймал). Фикс: `sed -i 's/\r$//' scripts/*.sh` и на сервере, и локально. ВЫВОД: предпочитать ТОЧЕЧНЫЙ push (как делал всю сессию); полный sync рискует CRLF на .sh. Нет .gitattributes (репо не git). После сборки всегда проверять `docker run --rm --entrypoint sh <img>:latest -c 'grep -c <symbol> /app/...'` что новый код реально в образе.

**ГРАБЛЯ single-file bind-mount + rsync (2026-06-26):** prometheus монтирует ОТДЕЛЬНЫЕ файлы (prometheus.yml, alerts.yml) как bind по ИНОДЕ. rsync заменяет файл новым инодом → контейнер видит СТАРОЕ содержимое, `curl -X POST /-/reload` возвращает 200, но грузит старый файл (старый инод). Фикс: `docker compose --profile core --profile xray --profile admin --profile monitor up -d --force-recreate prometheus` (recreate пере-привязывает инод; restart/reload НЕ помогают). Профили нужны т.к. alertmanager depends_on admin. Касается любого single-file bind-mount, правленного через rsync. Связано с [[project_rsi_retrospective_loop]].
