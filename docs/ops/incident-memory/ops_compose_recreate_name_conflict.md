---
name: ops_compose_recreate_name_conflict
description: "`docker compose up -d --force-recreate admin` дважды за сессию падал на конфликте имени контейнера и оставлял сервис лежать; лечение — снести два остатка и поднять без --force-recreate"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5162e2f9-5cb5-4e98-ba24-996b104915e8
  modified: 2026-08-16T13:20:34.591Z
---

**2026-08-07, воспроизвелось дважды за одну сессию** при раскате пересобранного образа `admin`.

## Симптом

```
Container sweet_diffie  Error response from daemon: Error when allocating new name:
Conflict. The container name "/frontier-intelligence-admin-1" is already in use by
container "8a198e2ab28c...". You have to remove (or rename) that container...
Container frontier-intelligence-admin-1  Error Error while Stopping
```

После этого `curl 127.0.0.1:8101/api/health` → **connection refused**: сервис лежит, compose остановился на полпути.

## Что на самом деле в этот момент есть

```bash
docker ps -a --filter 'name=frontier-intelligence-admin-1' --format '{{.ID}} | {{.Names}} | {{.Status}}'
```
→ **два** контейнера:
- `2b794c263ee2_frontier-intelligence-admin-1` в статусе `Created` — новый, созданный под временным именем;
- `frontier-intelligence-admin-1` в статусе `Exited (0)` — старый, уже остановленный, но всё ещё держащий имя.

То есть `--force-recreate` остановил старый, переименовал его, начал создавать новый и упёрся в занятое имя.

## Лечение

Оба контейнера НЕ запущены, удаление ничего не теряет — данные живут в volume'ах и bind-mount'ах:

```bash
docker rm <id-нового-Created> <id-старого-Exited>
. ./scripts/compose-profiles.sh
COMPOSE_PROFILES="$FRONTIER_PROFILES_BUILD" docker compose up -d admin
```

**Без `--force-recreate`**: образ сменился, поэтому `up -d` и так пересоздаёт контейнер. Во второй раз тот же флаг отработал чисто — значит он не гарантированный триггер, но при повторе убирать первым делом именно его.

Проверка после: `docker inspect frontier-intelligence-admin-1 --format 'restarts={{.RestartCount}} state={{.State.Status}}'` и `/api/health` = 200.

## Третий раз, 2026-08-16: триггер оказался другой — остатки `compose run`

Тот же исход (admin снесён и не поднят, worker `Exited (137)`, по два контейнера на сервис),
но **без** `--force-recreate`: обычный `docker compose up -d worker admin`. Причина — мои же
одноразовые контейнеры от `docker compose run --rm -T ... worker <cmd>`, которыми я гонял
замеры и pytest. Compose считает их принадлежащими сервису `worker`, поэтому при `up`
пытается пересоздать и их тоже:

```
Container jolly_booth  Recreate
Container jolly_booth  Error response from daemon: removal of container d737f81... is already in progress
```

Гонка удаления валит всю команду, и admin остаётся снесённым. `--rm` тут не спасает:
контейнер числится за сервисом до фактической уборки.

Лечение то же — `docker rm -f` всем остаткам (и `<hash>_frontier-intelligence-*-1` в статусе
`Created`, и старым `Exited`), потом чистый `up -d`. **Правило: перед раскатом проверить
`docker ps -a | grep -- -run-` и убрать хвосты `compose run`.**

**Что важно помнить:** пока admin лежит, стоит ВЕСЬ планировщик — ночная кластеризация, RSI-джобы, обновление балансов — и пропадает `job="admin"` из скрейпа Prometheus. Минута простоя безобидна, но раскатывать admin в окно 03:30–05:15 (бэкап и кластеризация) не стоит.

Связано: [[ops_worker_recreate_profiles]], [[ops_code_deploy_needs_image_rebuild]], [[ops_gateway_image_build_traps]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

`up -d --force-recreate admin` падает на конфликте имени и оставляет сервис лежать; в `docker ps -a` ДВА контейнера — снести оба и поднять без --force-recreate
