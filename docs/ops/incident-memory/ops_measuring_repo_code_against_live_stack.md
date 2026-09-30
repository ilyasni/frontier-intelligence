---
name: ops-measuring-repo-code-against-live-stack
description: "Как честно мерить/профилировать НЕзакоммиченный код против живых сервисов — docker compose run с bind-mount репозитория; три ловушки, каждая даёт молча неверный результат"
metadata: 
  node_type: memory
  type: reference
  originSessionId: 8d5b93ff-0c13-4ea3-b488-be9113ad56ef
  modified: 2026-08-16T20:09:15.961Z
---

Профилировать правки, которых ещё нет в образе (см. [[ops-code-deploy-needs-image-rebuild]]),
нужно так — одноразовый контейнер сервиса с примонтированным кодом репозитория:

```bash
cd /opt/frontier-intelligence
export COMPOSE_PROFILES="core,ingest,xray,worker,crawl,paddleocr,mcp,admin,searxng,monitor"
docker compose run --rm -T \
  -v /opt/frontier-intelligence/shared:/app/shared:ro \
  -v /opt/frontier-intelligence/worker:/app/worker:ro \
  -v /tmp/prof.py:/tmp/prof.py:ro \
  -e PYTHONDONTWRITEBYTECODE=1 \
  admin python /tmp/prof.py
```

`compose run` сам подставляет сеть и env сервиса — в отличие от `docker run`, которому
пришлось бы отдавать `--env-file` (а `--network` вдобавок блокируется хуком: его regex
ловит подстроку `-n` в любом флаге, включая `--no-deps`, `--no-header`, `sed -n`, `grep -n`).
Лимит памяти берётся из сервиса: у admin 4 ГБ, у worker 2 ГБ — полное окно disruption
(9520 кластеров / 11545 постов) грузится в 2.6 ГБ и в worker падает по SIGKILL (exit 137).

Три ловушки, каждая даёт не ошибку, а **тихо неверный ответ**:

1. **Контейнер крутит код образа, а не репозитория.** `docker compose exec admin python ...`
   импортирует `/app` из образа. Замер «до/после» без монтирования сравнивает старый код
   со старым — я так получил «identical=True, speedup=1.0x» и почти поверил.
   Проверка одной строкой: `docker exec <c> md5sum /app/shared/x.py` против `md5sum shared/x.py`.
2. **`docker compose exec <service>` может попасть в ЧУЖОЙ контейнер.** Пока жив контейнер
   от `docker run` из того же образа, exec уходил в него: адрес 172.17.x (default bridge)
   вместо 172.18.x (сеть стека), и оттуда не резолвятся `postgres`/`qdrant`/`redis` —
   выглядит как «флапнул DNS». Адресуй контейнер по имени: `docker exec frontier-intelligence-admin-1`.
   Симптом-маркер: `hostname -i` даёт 172.17.x.
3. **Стухший `__pycache__`.** Мутационный прогон (правим файл → гоняем тесты) в контейнере
   отдавал 3 мутанта как «SURVIVED», потому что читался старый `.pyc`. Лечится
   `PYTHONDONTWRITEBYTECODE=1`; в копии каталога — `rsync -a --exclude __pycache__`
   (простой `cp -r` тащит .pyc, а созданные из контейнера принадлежат root и не удаляются).
   Мутационная проверка обязана читать файл обратно с диска и убеждаться, что мутация легла.

Мерить арм за армом отдельными процессами: два прогона в одном процессе греют друг друга
(8.1с против 8.34/8.50с в честном замере). Хост — 3 ядра, посторонняя нагрузка искажает вдвое.
Но сравнивать вывод — наоборот, только ВНУТРИ одного процесса: см. [[ops-signal-analysis-clock-dependence]].
Держать в памяти два полных набора результатов при этом нельзя — полное окно даёт SIGKILL
на лимите admin 4 ГБ; хэшировать построчно и отпускать объекты первого арма перед вторым.

**`frontier/python-base:3.11-slim` — не базовый образ питона.** Внутри лежит слепок дерева
проекта (`/app/{admin,config,scripts,shared,worker}`) от **08.05.2026**. У кого в Dockerfile
есть свой `COPY shared/ /app/shared/` (worker, admin, mcp) — слепок перекрыт, всё честно.
У `mcp/Dockerfile.gateway` такого COPY нет вообще (копируется один `mcp/mcp_gateway.py`),
поэтому шлюз таскает майское дерево целиком — там, например, нет `shared/provenance.py`.
Сегодня это безвредно: `mcp_gateway.py` из `shared/` не импортирует ничего. Но пересборка
шлюза его `shared/` НЕ обновляет, и удалённые из репозитория модули живут в образах
призраками (COPY не удаляет). Проверять надо `docker run --rm --entrypoint md5sum <img> <файл>`,
а не верить факту успешной сборки.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

как мерить незакоммиченный код против живых сервисов; три ловушки тихо неверного замера (код образа, чужой контейнер, стухший `__pycache__` → SURVIVED)
