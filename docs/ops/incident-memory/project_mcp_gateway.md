---
name: project_mcp_gateway
description: "Frontier MCP-шлюз — где прописан, какие клиенты его видят и почему он принципиально недоступен из проектов claude.ai"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5ff79ec1-19cf-4dc9-a9c4-2437f7d2b3f9
  modified: 2026-08-02T09:56:22.046Z
---

MCP-шлюз работает Docker-контейнером `mcp-gateway` (порт 8102). Проверено 2026-08-02: `initialize` отдаёт `serverInfo: Frontier Intelligence 1.28.1`, авторизации нет вообще.

**Точка входа:** `http://192.168.31.222:8102/mcp` (streamable HTTP). Раньше в этой памяти значился `/sse` — актуальные конфиги используют `/mcp`.

**Инструментов ~19, а не 2.** Прежняя запись «только search_frontier + ingest_url» устарела: шлюз проксирует полный набор — `get_frontier_brief`, `search_balanced`, `search_by_vision`, `list_clusters`, `get_concept_graph`, `get_pipeline_stats`, `list_sources_health`, `list_workspaces` и т.д.

**Где прописан — и это ключевое:**

| Конфиг | Клиент | Видит frontier |
|---|---|---|
| `C:\Users\promo\.claude\settings.json` → `mcpServers.frontier` (type http) | Claude Code | да |
| `AppData\Roaming\Claude\claude_desktop_config.json` → `npx mcp-remote ... --allow-http` | Claude Desktop | да |
| коннекторы claude.ai | проекты на claude.ai | **нет** |

**Why:** Адрес `192.168.31.222` — приватный RFC1918 в домашней сети, отдаётся по plain HTTP. Коннекторы проектов claude.ai исполняются на инфраструктуре Anthropic и до этого адреса не достучатся в принципе, плюс требуется HTTPS. Туннеля/обратного прокси на сервере нет (проверено: cloudflared/tailscale/frp/nginx/caddy/traefik не запущены, tunnel-контейнеров нет). Поэтому «frontier пропал в проекте» — это не сбой стека, а отсутствующее подключение; сервер при этом может быть полностью здоров. Не начинать диагностику с контейнеров — сначала выяснить, из какого клиента смотрят.

**How to apply:** Если frontier не виден — определи поверхность. Claude Code/Desktop → чинить локальный конфиг. Проект claude.ai → инструментов там не будет никогда без публикации наружу. Публиковать 8102 в интернет как есть НЕЛЬЗЯ: аутентификации нет, `initialize` проходит без токена, порт слушает `0.0.0.0`. Сначала auth, потом домен+TLS, потом custom connector. Обходной путь без новой инфраструктуры — мост `claude-code-remote` (см. [[project_daily_alert_triage_loop]] про то, что `.claude/` считается sensitive).

Прокси-переменные уровня User (`HTTP_PROXY=192.168.31.8:1080`) на шлюз не влияют — `NO_PROXY` уже содержит `192.168.31.222`. См. также [[ops_proxy_egress_cloudflare]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

MCP-шлюз 8102 (~19 инструментов, без auth); в проектах claude.ai недоступен принципиально (LAN) — выясняй клиента, а не чини стек
