---
name: ref_scheduler_stores
description: У пользователя ТРИ независимых хранилища запланированных задач; создание через MCP scheduled-tasks не появляется в панели десктопа
metadata: 
  node_type: memory
  type: reference
  originSessionId: 5ff79ec1-19cf-4dc9-a9c4-2437f7d2b3f9
  modified: 2026-08-02T12:01:26.306Z
---

Установлено 2026-08-02 при переносе «Еженедельного трендового радара» на локальный запуск.

| Хранилище | Чем создаётся/читается | Где видно | Frontier MCP |
|---|---|---|---|
| `C:\Users\promo\.claude\scheduled-tasks\<id>\SKILL.md` | `mcp__scheduled-tasks__*` (create/update/delete/list) | планировщик Claude Code | да, напрямую `mcp__frontier__*` |
| claude.ai triggers API `/v1/code/triggers` | `RemoteTrigger` (list/get/create/update/run; **удалять нельзя**) | claude.ai/code/routines, карточка с иконкой облака | нет — исполняется в облаке Anthropic, LAN-адрес недостижим |
| Панель «Scheduled tasks» десктоп-приложения | **инструмента нет** | десктоп-приложение; карточки с иконкой ноутбука = «On your computer», тумблер «Keep awake» | зависит от того, какой набор MCP получает локальный агент |

**Why:** это разные системы, а не одна. Задача, созданная через `mcp__scheduled-tasks__create_scheduled_task`, в панели десктопа НЕ появляется — и наоборот. Проверено: задачи панели (`Design visionary weekly digest`, `Auto disrupt weekly digest`) отсутствуют в `~\.claude\scheduled-tasks\`, а `RemoteTrigger list` вернул только одну облачную рутину. Определения задач панели на локальном диске не лежат — поиск по `%APPDATA%\Claude` нашёл имена только в транскриптах прошлых прогонов (`local-agent-mode-sessions`), то есть регистрация на стороне аккаунта, а исполнение на машине через мост устройств (`remoteToolsDeviceName`, `ccRemoteControlDefaultEnabled`).

**How to apply:** прежде чем «создать запланированную задачу», спроси, в какой из трёх она нужна — иначе она уедет не туда, и пользователь её не найдёт. Для панели десктопа отдавай готовый текст промпта на вставку вручную (New task → «On your computer»), записать туда нельзя. Для облачной рутины помни: до `192.168.31.222` она не достучится в принципе — см. [[project_mcp_gateway]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

ТРИ независимых хранилища запланированных задач; созданное через MCP в панели десктопа НЕ появляется — спрашивай, куда именно нужна задача
