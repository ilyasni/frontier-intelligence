---
name: ops-rsync-delete-bind-mount
description: "sync-push --delete сносит серверные generated-файлы; dry-run их НЕ показывал (исправлено 03.08.26); удаление bind-mount каталога требует recreate контейнера, не restart"
metadata: 
  node_type: memory
  type: project
  originSessionId: a1fd9124-81a2-4994-93fd-60ae5264b788
  modified: 2026-08-03T16:35:37.044Z
---

03.08.2026. Обычный `sync-push.ps1` (push двух правленых .py) удалил с сервера три посторонних объекта: `prometheus/textfile/` (+ `frontier_analysis.prom`) и `searxng/settings.yml.bak-before-engines-20260803`. Второй невосстановим — существовал только на сервере.

**Почему не увидел заранее:** в `scripts/sync-push.ps1` было `if (-not $NoDelete -and -not $DryRun) { $args += "--delete" }`. Под `--dry-run` rsync ничего не пишет, но без `--delete` он и не *считает* удаления — предпросмотр показывал только передаваемые файлы и молчал про снос. Исправлено: `--delete` теперь добавляется и в dry-run.

**Вторая, более коварная часть.** `prometheus/textfile` — bind-mount в node-exporter. Cron (`*/10`, `scripts/export-analysis-freshness.sh`) имеет `mkdir -p` и пересоздал каталог с файлом за минуту. Но работающий контейнер держал ссылку на УДАЛЁННЫЙ inode, а новый каталог — другой объект. Снаружи всё цело: файл на месте, содержимое верное, cron отработал — а `node-exporter:9100/metrics` отдавал 0 строк и серия в Prometheus была пуста. `docker compose restart` НЕ помогает (тот же контейнер, тот же mount namespace). Нужен `up -d --force-recreate`.

**Грабля при recreate node-exporter:** цепочка `monitor → alertmanager → admin → xray` требует перечислить профили, иначе `invalid compose project`. Сработало:
`docker compose --profile monitor --profile admin --profile xray --profile core --profile worker --profile ingest --profile mcp --profile crawl --profile paddleocr --profile searxng up -d --force-recreate node-exporter`

**Что спасло:** алерт `FrontierAnalysisFreshnessExporterDown` = `absent(...)` заведён именно на исчезновение серии. Без него тишина неотличима от нормы — см. [[ops_prometheus_alert_deploy]] и [[ops_silent_analysis_failure]].

**Закрыто в `.rsync-exclude`:** добавлены `prometheus/textfile/`, `*.bak`, `*.bak-*`.

**How to apply:** перед `sync-push` без `-DryRun` помни, что `--delete` сносит всё серверное, чего нет локально — generated-файлы и ручные `.bak`-снапшоты надо заранее вносить в `.rsync-exclude`. Если удалил каталог, смонтированный в контейнер, — пересоздавай контейнер, проверки «файл на месте» недостаточно. Связано с [[feedback_file_transfer]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

sync-push --delete снёс prometheus/textfile; dry-run их НЕ показывал (исправлено); удалённый bind-mount требует --force-recreate
