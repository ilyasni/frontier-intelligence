---
name: ops-pipeline-stats-missing-index-regex
description: "23.08.26 get_pipeline_stats падал двумя разными способами; главный — нет индекса на posts.created_at, из-за чего REGEXP_REPLACE считался на 296k строк ради 20; 67-111с → 0.3с"
metadata: 
  node_type: memory
  type: project
  originSessionId: d7b6d585-0e55-420f-b8b9-22814fb84982
  modified: 2026-08-23T17:54:28.226Z
---

`get_pipeline_stats` отказывал **двумя не связанными способами**, и их легко было спутать.

## 1. HTTP 500 — исчерпание /dev/shm
Полнотабличный агрегат уходил в `Parallel Hash Join`, разделяемая память не влезала в
64 МБ, которые Docker даёт контейнеру по умолчанию. Подробности и фикс: [[ops-postgres-shm-size-docker]].

## 2. Пустое сообщение об ошибке — таймаут на 30с (главная причина)
`Error executing tool get_pipeline_stats:` — и ничего после двоеточия.

**Механизм.** У `posts` **нет индекса на `created_at`**. `idx_posts_published` — на
`published_at`, это другая колонка (ловушка: имя похоже). Без подходящего индекса
`ORDER BY p.created_at DESC LIMIT 20` не может остановиться рано:
`Parallel Seq Scan` + top-N heapsort по всей выборке. А поскольку проекция считается
на узле `Hash Left Join` **под** сортировкой, двойной `REGEXP_REPLACE` для поля
`preview` выполнялся на **всех 296k строк (230 МБ контента)** ради 20 строк ответа.

Замер: тот же запрос без регулярок — 3,0 с, с регулярками — 64,6 с. Латентность росла
строго с размером воркспейса: `auto_hmi` (194 строки) 0,29 с · `design` (6 731) 0,50 с ·
`ai_trends` (22 319) 0,95 с · `disruption` (296 205) **65,8–107,9 с**. Это подпись
отсутствия ранней остановки.

Бюджет httpx в шлюзе — 30 с, `statement_timeout` не задан, поэтому запрос дожёвывался
в Postgres, а шлюз сдавался раньше. httpx поднимает таймауты с **пустым** `args`,
`str(exc) == ""`, FastMCP печатает `f"Error executing tool {name}: {e}"` — отсюда
строка, оборванная на двоеточии.

**Фикс (DDL, без пересборки образа):**
```sql
CREATE INDEX CONCURRENTLY idx_posts_ws_created ON posts (workspace_id, created_at DESC);
CREATE INDEX CONCURRENTLY idx_posts_created    ON posts (created_at DESC);
```
Второй обязателен: составной индекс **не** обслуживает путь без воркспейса — с
несвязанной ведущей колонкой он не даёт порядка.

**Результат:** запрос `recent` 65 800–107 900 мс → **10,3 мс**; эндпоинт целиком
67–111 с → **0,29–0,33 с**. Побочно: `get_workspace_overview` (он зовёт
`get_pipeline_stats` дважды) → 4,1 с, `get_frontier_brief` → 4,2 с.

## Фикс пустого сообщения — задеплоен 23.08.2026

В `mcp/mcp_gateway.py` добавлен декоратор `_guard` + `_guarded_tool`, им обёрнуты **все 32**
инструмента (`@mcp.tool(` → `@_guarded_tool(`). Ловит `httpx.TransportError`, инкрементит
`TOOL_CALLS` с `outcome=timeout|transport_error`, пишет `log.exception` (логгера в модуле
не было вовсе на 884 строки) и поднимает `RuntimeError` с непустым текстом.
`HTTPStatusError` не наследник `TransportError`, поэтому обогащённые сообщения
из `_raise_for_status_with_detail` проходят мимо guard'а нетронутыми.

Ключевая проверка перед деплоем: `functools.wraps` сохраняет сигнатуру, и FastMCP
по-прежнему строит схему — после деплоя `list_tools()` отдаёт **32** инструмента
с целыми параметрами и описаниями. Проверено на реальном транспортном отказе
(`MCP_REST_BASE` на нероутируемый адрес в отдельном процессе, прод не трогая):

`Error executing tool get_pipeline_stats: REST на … не ответил (ConnectTimeout, outcome=timeout); у httpx текст такого исключения пуст…`

Пересборка шлюза прошла без приключений: верхняя граница `mcp[cli]<2.0.0` уже стояла,
слой pip взялся из кэша, то есть зависимости не поехали — ровно та ловушка, что
устроила рестарт-луп 06.08 ([[ops-gateway-image-build-traps]]). Откат: образ
`frontier-intelligence-mcp-gateway:pre-guard-20260823`.

## Грабли, которые стоят отдельного упоминания
- `DESC NULLS LAST` в `ORDER BY` **не** матчится с `btree (col DESC)` — DESC подразумевает
  NULLS FIRST. Несовпавший индекс молча не используется.
- Счётчик `frontier_mcp_tool_calls_total` инкрементился внутри `_finish`, а `_finish`
  стоит ПОСЛЕ `client.post` — значит транспортные отказы (таймаут, обрыв) не считались
  **вообще**, при том что HTTP-ошибки считались. Именно по этой асимметрии я развёл два
  отказа: утренние 500 дали `outcome=error=2`, а таймаут не дал ничего. **Дыра закрыта
  guard'ом** (`outcome=timeout|transport_error`), но помнить стоит: алерт на отказы
  инструментов до 23.08.2026 был структурно слеп к самому частому виду отказа.
- Алерт на этот счётчик нельзя вешать как `outcome!="ok"`: туда попадает `outcome=error`,
  то есть обычная ошибка пользователя (неизвестный воркспейс → 400). Нужен
  `outcome=~"timeout|transport_error"`.

Связано: [[ops-postgres-shm-size-docker]], [[ops-mcp-pipeline-stats-workspace-required]],
[[project-mcp-gateway]], [[ops-code-deploy-needs-image-rebuild]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

нет индекса на posts.created_at → REGEXP_REPLACE считался на 296k строк ради 20; 67-111с → 0.3с двумя CREATE INDEX. Транспортные отказы шлюза не считаются метрикой вообще
