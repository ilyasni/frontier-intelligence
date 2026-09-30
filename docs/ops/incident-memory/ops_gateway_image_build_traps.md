---
name: ops_gateway_image_build_traps
description: "Пересборка образа mcp-gateway 06.08.26 вскрыла две мины: server-build-stack.sh не передавал зеркало PyPI (прямой pypi.org мёртв), а незапиненный mcp[cli] подтянул v2 без mcp.server.fastmcp"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5162e2f9-5cb5-4e98-ba24-996b104915e8
  modified: 2026-08-06T21:04:37.828Z
---

**2026-08-06.** Обе мины выстрелили за одну пересборку и обе не имели отношения к тому, что менялось (добавлялся `prometheus-client`).

## 1. Зеркало PyPI не доезжало до сборки

`scripts/server-build-stack.sh` полагался на интерполяцию `${PIP_INDEX_URL:-}` из `docker-compose.yml` — и сборка ушла на **pypi.org**, недоступный с этого хоста (`ReadTimeout`, тот же класс, что Docker Hub и Cloudflare). Соседний `scripts/server-build-mcp.sh` передавал `--build-arg` с самого начала: две реализации одного и того же разъехались.

**Дефект был невидим месяцами**, потому что слой `pip install` у всех образов закэширован: скрипт успешно «пересобирал» что угодно ровно до первого изменения зависимостей.

Рабочее зеркало — `https://mirrors.aliyun.com/pypi/simple/`, проверяется так:
```bash
ssh frontier-intelligence "docker run --rm --entrypoint sh <образ> -c 'pip download -d /tmp/x prometheus-client -i https://mirrors.aliyun.com/pypi/simple/ 2>&1 | tail -3'"
```
Починено: `--build-arg` явным аргументом + дефолт на зеркало; держит `tests/test_ops_scripts_contract.py::test_build_entrypoints_pass_the_pypi_mirror`.

## 2. `mcp[cli]` без верхней границы подтянул мажор v2

Ограничение в `mcp/Dockerfile.gateway` было `>=1.0.0`. Как только слой перестал быть закэшированным, установился **mcp 2.0.0**, где `mcp.server.fastmcp` удалён — переименован в `mcp.server.mcpserver.MCPServer`. Контейнер ушёл в рестарт-луп с `ModuleNotFoundError`, `8102` отдавал connection refused.

Запинено `>=1.0.0,<2.0.0`; в образе теперь **1.29.0**. Переход на v2 — отдельная работа с правкой кода, а не побочный эффект сборки.

**Что НЕ пострадало:** сервис `mcp` (REST, 8100) — он не импортирует `fastmcp` и всё время отдавал 200 и 32 инструмента. То есть авария была ограничена шлюзом.

## Порядок раската шлюза, который сработал

```bash
export PIP_INDEX_URL='https://mirrors.aliyun.com/pypi/simple/'
bash scripts/server-build-stack.sh mcp-gateway
. ./scripts/compose-profiles.sh
COMPOSE_PROFILES="$FRONTIER_PROFILES_MCP" docker compose up -d --force-recreate mcp-gateway
```

Связано: [[ops_code_deploy_needs_image_rebuild]], [[ops_running_tests]], [[project_mcp_gateway]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

пересборка шлюза 06.08: не передавалось зеркало PyPI (pypi.org мёртв, aliyun жив), незапиненный mcp[cli] подтянул v2 → рестарт-луп
