---
name: project_daily_alert_triage_loop
description: "Ежедневный loop разбора алертов — collect(сервер)→диагноз(Claude)→ntfy+лог (до 09.09 Telegram); собран 2026-07-19, грабли -n/socks5/.claude; слот зависит от включённой станции — 25–27.09 пропали сутки подряд"
metadata: 
  node_type: memory
  type: project
  originSessionId: c9051f6c-188e-4131-97af-037da5fa466e
  modified: 2026-09-27T13:45:00.000Z
---

Ежедневный автоматический разбор алертов Frontier. Собран и провалидирован end-to-end 2026-07-19.

**Поток**: Windows Task Scheduler (задача `FrontierAlertTriage`, ежедневно 09:15 local, LogonType Interactive)
→ `.claude/run-alert-triage.ps1` → `claude -p "/alert-triage"` (headless, `--allowedTools "Bash Read Grep Glob Write"`, `--max-budget-usd 2`)
→ ssh: `scripts/alert-triage-collect.sh` (read-only бандл: firing/24h алерты Prometheus+Alertmanager, containers, host, key_metrics через host-`curl 127.0.0.1:9090/9093`)
→ точечная диагностика по горящим алертам + сверка с памятью
→ дайджест (TL;DR первым) → ssh: `scripts/alert-triage-deliver.sh <digest> <mode>` → сохранить в `docs/ops/alert-digests/<UTC>.md` (всегда) + Telegram (только при `send`).

**Гейтинг Telegram (с 2026-07-19)**: `deliver.sh` 2-й арг `send|skip`. Команда шлёт `send`, только если в now_firing есть `state=firing` && severity∈{critical,warning}; иначе `skip` (лог пишется, пуша нет). Fail-safe: дефолт `deliver.sh`=`send` — забытый арг = лишний пинг, не проглоченный алерт.

**Компоненты**: команда-мозг `.claude/commands/alert-triage.md` (карта «алерт→диагностика»), обёртка `.claude/run-alert-triage.ps1` (обе локальные, `.claude/` в `.rsync-exclude`); серверные `scripts/alert-triage-collect.sh` + `alert-triage-deliver.sh` (синкаются). Runbook: `docs/runbooks/alert-triage-daily.md`. Почему локально: Prometheus/Alertmanager только на loopback сервера, дотянуться лишь через `ssh frontier-intelligence`.

**Грабли (важно)**:
1. Bash-хук проекта блокирует подстроку `-n` в любой команде → файл нельзя звать `*-notify.sh` (`-n`!); назван `deliver`. В командах избегать короткого `-n` (юзать `--tail=`, `head -N`). Хук бьёт и по headless-прогону.
2. Telegram-прокси = `socks5://xray:...` резолвится ТОЛЬКО в docker-сети. Host-`curl` даёт HTTP 000 (мгновенно — `xray` не резолвится; прямой путь = RU-блок, таймаут). Решение: слать через штатный `send_telegram_alert_message` внутри контейнера `admin` (`docker compose exec -T admin python -c ...`), не дублировать curl.
3. Headless-агент помечает `.claude/` как sensitive и НЕ пишет туда → локальный файл дайджеста кладём в `tmp/alert-digest-latest.md` (исключён из синка), не в `.claude/`.
4. Лог дайджестов `docs/ops/alert-digests/` добавлен в `.rsync-exclude`, иначе `sync-push --delete` сотрёт историю (её нет локально).

Управление: `Get/Start/Set/Unregister-ScheduledTask -TaskName FrontierAlertTriage`. Смена времени — `Set-ScheduledTask ... -Trigger (New-ScheduledTaskTrigger -Daily -At 08:00)`.

**⚠️ 2026-08-17 — петля молчала 11 суток, причина НЕ в стеке.** `FrontierAlertTriageStale` горел с 07.08. Задача исправна и запускалась ежедневно (`LastRunTime` свежий, `NumberOfMissedRuns=0`), но `LastTaskResult=1`: в `.claude/alert-triage.log` каждый прогон — `Not logged in. Please run /login`, старт и exit=1 в пределах 3 секунд. Mtime `%USERPROFILE%\.claude\.credentials.json` совпадает секунда-в-секунду с первым упавшим прогоном (07.08 09:15:03) — сессия CLI разлогинилась и headless-прогон сам её восстановить не может. **Лечится только интерактивно: `claude` → `/login` на рабочей машине**, потом `Start-ScheduledTask -TaskName FrontierAlertTriage` для проверки.

Отсюда правило диагностики: `Get-ScheduledTaskInfo` показывает, что задача *запускалась*, и это легко принять за «всё работает» — смотреть надо `LastTaskResult` и хвост лога. Быстрый exit=1 при живом расписании = проблема авторизации, а не стека. Побочный вывод: пока петля мертва, деградации копятся молча — S3-квота росла эти же 11 дней и дошла до critical ([[ops_s3_bucket_quota_backups]]).

**Закрыто наблюдаемостью 17.08.26 (коммит `47ae1c3`).** Ключевая мысль: `FrontierAlertTriageStale` НЕ был сломан — он честно горел все 11 суток. Он отвечает «результата давно нет» и не отличает «не запускалась» от «запустилась и упала», а лечатся эти два случая по-разному. Добавлен `FrontierAlertTriageRunFailing`: раннер после КАЖДОГО прогона кладёт по ssh `runtime/alert-triage-last-run` (`exit_code`/`duration_seconds`/`finished_at`), `export-analysis-freshness.sh` превращает это в три gauge на своём 10-минутном кроне. Срабатывание — минуты вместо 26 часов.

Три решения, которые тут несущие:
- **Два шага, а не запись `.prom` прямо из PowerShell.** Раннер вне репозитория (`.claude/` в gitignore+rsync-exclude), а `tests/test_alert_rules_contract.py` требует, чтобы имя метрики производилось кодом репозитория; иначе пришлось бы вписать её в `EXTERNAL_METRICS` — ровно та лазейка, о которой сам файл предупреждает («опечатка оправдается мнимой внешностью»).
- **`$value` — это ДЛИТЕЛЬНОСТЬ, а не код возврата** (`frontier_alert_triage_last_duration_seconds and (…last_exit_code != 0)`). Штатный разбор идёт минуты, отказ авторизации — секунды, так что уведомление отвечает «что делать», а не только «что сломалось».
- **Намеренно без `absent()`**: нет отчёта — правило молчит, этот случай за Stale; иначе висело бы firing от раската до первого прогона.

Проверено на четырёх полюсах вживую: 1/3с → firing value=3; 0/420с → тишина; 1/418с → firing value=418 (читается как «не авторизация»); отчёт из `abc` и `;rm -rf /` → метрик нет, `node_textfile_scrape_error=0`, все 53 ряда целы (поля валидируются на целочисленность, потому что один битый сэмпл заставляет node-exporter выбросить ВЕСЬ файл). Грабля раската: `alerts.yml` смонтирован одиночным файлом, reload читает старый inode — нужен restart prometheus. И грабля замера: порт node-exporter 9100 на хост не опубликован, `curl 127.0.0.1:9100` даёт пустоту, которую легко принять за «метрики пропали» — правду смотреть через Prometheus.
Связано: [[ops_proxy_egress_cloudflare]] (NoNewPosts ai_research/design), [[ops_prometheus_alert_deploy]] (плоский порог фолзит), [[ref_openrouter_credit_metric]], [[ops_crlf_shell_scripts]] (скрипты зовём через `tr -d '\r' | bash`).

**⚠️ 18.08.26 — режим доставки считается по устаревшему снимку.** Бандл собирается ОДИН раз в начале прогона, а `send|skip` определяется по его секции `now_firing` — при этом сам разбор идёт минуты, а ssh-диагностика растягивает прогон на часы. 18.08 бандл собран в 06:36 UTC, а в 08:18 `FrontierWormsoftLocalThrottleBurst` (warning) уже горел по `/api/v1/rules`, к 08:20 погас сам. В бандл он не попал, дайджест ушёл со `skip` — сегодня верно по факту (алерт погас), но при живом burst-е предупреждение было бы проглочено.

Механика: правила с окном `[15m]` и `for: 10m` (`*FallbackBurst`, `*ThrottleBurst`) живут ~25 минут целиком. Разрыв между сбором и доставкой их шире. Отсюда правило разбора: **перед шагом доставки перечитывать `/api/v1/alerts` заново** и режим считать по свежему ответу, а не по `now_firing` из бандла. Дешевле, чем чинить: один `curl` против пропущенного warning.

Смежная грабля наблюдения: `/api/v1/rules` отдаёт `state` ПРАВИЛА, а `/api/v1/alerts` — активные ИНСТАНСЫ, и они расходятся на секунды у гаснущего алерта. Правду о том, что уйдёт в Telegram, говорит `/api/v1/alerts` (+ Alertmanager `receivers`, где `notify=never` уводит в blackhole).

**⚠️ 18.08.26 — петля переехала целиком, Windows-задача снята.** До этого дня расписаний было ДВА: windows-задача `FrontierAlertTriage` (09:15, раннер `.claude/run-alert-triage.ps1` → `claude -p /alert-triage` → репозиторная команда `.claude/commands/alert-triage.md`) и задача планировщика Claude Code `frontier-alert-triage` (09:36, `~/.claude/scheduled-tasks/frontier-alert-triage/SKILL.md`). Обе enabled, обе ежедневные — 18.08 разбор отработал дважды.

Windows-задача при этом была МЕРТВА: прогоны 18.08 в 09:24 (штатный) и 12:01 (ручной) умирали за ~20 с с `LastTaskResult=3221225786` (0xC000013A, завершение извне), в лог не попадало ни строки после `start`. Тот же `run-alert-triage.ps1`, запущенный из интерактивной оболочки, отрабатывает нормально (exit 0, 196 с) — то есть ни авторизация, ни `claude -p` ни при чём, причина именно в запуске под Task Scheduler и НЕ установлена. Задача снята (`Unregister-ScheduledTask`), XML выгружен в `.claude/FrontierAlertTriage.task.xml` для отката. Единственное расписание теперь — планировщик Claude Code.

**Последствие, которое надо закрыть:** гейджи `frontier_alert_triage_last_exit_code` / `_last_duration_seconds` / `_last_run_timestamp_seconds` писал ТОЛЬКО ps1-раннер (последней строкой, через ssh в `runtime/alert-triage-last-run`). Задача Claude Code раннер не зовёт → файл заморожен на значениях 17.08 15:02 (`exit_code=0`), и `FrontierAlertTriageRunFailing` стал вечно молчащим: он читает нули от давно прошедшего успешного прогона. Backstop остался один — `FrontierAlertTriageStale` по возрасту дайджеста (его пишет серверный `deliver.sh`, он живой). Это ровно тот же класс, что и 17.08: правило верное и бессильное.

Отдельная грабля того же дня: убитый прогон не оставляет следов В ПРИНЦИПЕ, потому что отчёт пушится ПОСЛЕ агента. Правильный порядок — писать `exit_code` заведомо ненулевым ДО запуска и обнулять по успеху; тогда «убито на середине» читается как отказ, а не как тишина.

**Дыра закрыта в тот же день — отчёт перевёрнут.** В `SKILL.md` добавлены Шаг 0.5 (сразу после сбора пишем на сервер `exit_code=1, duration_seconds=0`) и Шаг 7 (последним действием переписываем в `exit_code=0` с реальной длительностью). Длительность считается из `finished_at` пометки старта прямо на сервере — агенту нечего помнить между шагами. Оба через `.tmp` + `mv`, значения целые.

Несущая мысль: прежний раннер писал отчёт ТОЛЬКО в конце, поэтому убитый прогон не отличался от неслучившегося, а метрики показывали успех предыдущего дня. Пометка на старте переворачивает умолчание — молчание теперь читается как отказ. `$value` = длительность и она же диагноз: 0 с = убит до отчёта, секунды = отказ на старте (разлогин), минуты = отказ внутри разбора.

Проверено вживую 18.08: пометка 1/0 → снятие 0/7, `.tmp` не остаётся, экспортёр отдал все три гейджа, `node_textfile_scrape_error=0`, `FrontierAlertTriageRunFailing` = inactive. Ложных срабатываний не будет, пока `for: 15m` больше длительности разбора (сейчас 3–4 мин) — при росте разбора поднимать `for`, а не выбрасывать пометку.

Репозиторная копия `.claude/commands/alert-triage.md` осталась без шагов 0.5/7 и помечена шапкой «ни к чему не подключена» — она больше не исполняется ничем.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

ежедневный loop разбора алертов (Task Scheduler → claude -p /alert-triage → Telegram+лог); грабли `-n`/socks5/`.claude` sensitive. **17.08:** молчал 11 суток на `Not logged in` — задача запускалась исправно, ловится по LastTaskResult=1; закрыто алертом FrontierAlertTriageRunFailing (Stale не был сломан — он не отличал «не запускалась» от «упала»), `$value` = длительность как диагноз **18.08:** режим send/skip считается по бандлу из начала прогона, а burst-правила (окно 15м) успевают вспыхнуть и погаснуть между сбором и доставкой — перечитывать /api/v1/alerts перед доставкой **18.08:** windows-задача снята, расписание одно (планировщик Claude Code); её раннер был единственным писателем гейджей last_exit_code/duration → RunFailing стал вечно молчащим, backstop только Stale

**⚠️ 27.09.26 — слот держится, только пока включена станция; 25–27.09 пропали целые сутки подряд.** Расписание живёт в планировщике Claude Code на десктопе, а десктоп ночью выключается. Поэтому задача меряет не только себя, но и то, включён ли компьютер. В августе прогон опаздывал внутри тех же суток: 22.08 пропуск, 23.08 +5,5ч, 29.08 +11ч, 30.08 +3,5ч, 31.08 +~12ч. В сентябре пропали сутки целиком: после `docs/ops/alert-digests/2026-09-24.md` за 25-е и 26-е ничего не легло. `FrontierAlertTriageStale` горел с 25.09 08:34Z непрерывно, так что к разбору возраст дайджеста был ~78,5ч, и пуш три дня никто не читал. Прогон 27.09 стартовал в 13:08Z вместо ~06:36Z, отработал за 97 с и снял алерт.

Как читать: **Stale + здоровый стек (targets_down пуст, Redis 0, контейнеры Up) = станцию включили поздно или не включали**, а не «петля сломалась». От `FrontierAlertTriageRunFailing` это отличается тем, что там прогон состоялся и отчитался об отказе, а здесь прогона не было вовсе. Порог Stale (26ч, `for: 30m`) не трогать: при дрейфе внутри суток он звонит примерно через день, и звонит правильно. Лечить можно только отвязкой от станции (облачная routine упирается в ручной аппрув каждой команды в bridge; ключ для `scripts/triage-ssh-gate.sh` не заведён). Подробная таблица дрейфа в памяти pve_orchestrator: `frontier-alert-triage-local-schedule.md`.

**Доставка с 09.09 идёт в ntfy, а не в Telegram** (миграция Codex, `docs/handoff/2026-09-09-codex-ntfy-alert-migration.md`; лимит 3800 **байт** — коммит `880a7bc`, [[ops_ntfy_message_size_strict_limit]]). `deliver.sh` отвечает `ntfy sent (via admin sender)` / `ntfy skipped (mode=skip …)` / `ntfy send FAILED`, а в последнем случае всё равно выходит с 0. Миграция затронула только серверную часть. `~/.claude/scheduled-tasks/frontier-alert-triage/SKILL.md` и локальная `.claude/commands/alert-triage.md` до 27.09 ждали `telegram sent`, 27.09 обе поправлены. `.claude/` на сервере в `.gitignore` (строка 88), поэтому обе копии живут только на станции и в git не попадают. Грабля, сработавшая ещё раз: правка серверного контракта не доезжает до локальных промптов сама. После смены `deliver.sh` грепать `SKILL.md` руками. Шаг пометки старта в `SKILL.md` теперь стоит ПЕРЕД сбором бандла (Шаг 1), а не после него, как описано 18.08 выше.
