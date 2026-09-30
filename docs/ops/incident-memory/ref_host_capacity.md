---
name: ref_host_capacity
description: Сервер frontier-intelligence — 3 ядра / 22Gi RAM; влияет на cgroup-лимиты сервисов в compose
metadata: 
  node_type: memory
  type: reference
  originSessionId: 9ff42ba3-12cb-4244-a3bf-842f87220ba6
  modified: 2026-08-02T10:40:01.429Z
---

Хост `frontier-intelligence` (Docker-сервер): **3 CPU-ядра, 22Gi RAM** (на 2026-06-30 ~13Gi free, swap 4Gi почти полный). Маленький box — все co-located сервисы (postgres/neo4j/qdrant/redis/mcp/worker/admin) делят 3 ядра, поэтому cgroup-лимиты надо ставить консервативно.

Текущие лимиты (`docker-compose.yml`, `deploy.resources.limits`): worker `memory: 2g` (без cpus), paddleocr `4g`, crawl4ai `1g`, **admin `memory: 4g` + `cpus: "1.5"`**.

**Правка admin 2g → 4g (2026-08-02).** На 2g `run_signal_analysis` для workspace=disruption стабильно ловил memcg-OOM каждые 8ч: subprocess убивался SIGKILL, но контейнер оставался `RestartCount=0` с health 200 — отказ был бесшумным. Замеренный пик после фикса — **2 805 637 120 байт (2.61 GiB)**, т.е. 2g был реальным потолком, а не запасом; 4g даёт ~1.4 GiB headroom. Хост при этом держит 17Gi available, так что запас есть. Подтверждено `docker inspect`: Memory=4294967296, NanoCpus=1500000000, и `memory.events` после прогона `oom_kill 0`.

Диагностика OOM субпроцесса: `docker exec <container> cat /sys/fs/cgroup/memory.events` (счётчик `oom_kill`) и `memory.peak` — надёжнее, чем `docker inspect .State.OOMKilled`, который показывает только смерть самого контейнера, а не его дочерних процессов.

При сайзинге новых лимитов помни про потолок в 3 ядра: одному сервису не давать больше ~1.5–2.0 cpus. См. [[ops_code_deploy_needs_image_rebuild]] — но это был compose-only change, пересборка образа не нужна.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

сервер 3 ядра / 22Gi; compose-лимиты: worker/admin 2g, admin cpus 1.5, paddleocr 4g, crawl4ai 1g
