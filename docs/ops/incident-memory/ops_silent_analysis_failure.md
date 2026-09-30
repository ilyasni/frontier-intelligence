---
name: ops_silent_analysis_failure
description: "Отказ аналитического слоя 31.07–02.08.2026 — код уехал без миграции, провалы писались как успех; где искать первопричину и чем перезапускать задачи"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5ff79ec1-19cf-4dc9-a9c4-2437f7d2b3f9
  modified: 2026-08-02T10:56:48.511Z
---

Инцидент 2026-07-31 06:32 → 2026-08-02 10:24 (~54ч). Задеплоен код, читающий и пишущий 6 колонок provenance-слоя, а миграция `storage/postgres/migrations/20260714_provenance_dedup.sql` осталась неприменённой.

**Два следствия из одной причины:**
- чтение — `get_frontier_brief`, `get_workspace_overview`, `list_clusters`, `list_emerging_signals` отдавали HTTP 500 (4 из 19 инструментов gateway);
- запись — `run_semantic_clusters` и `run_signal_analysis` падали на всех 5 workspace каждый прогон, `emerging_signals` и `semantic_clusters` заморозились на 31.07 03:40.

**Почему прошло незамеченным — это главное.** Обработчик ошибки в `admin/backend/scheduler.py` пишет `UPDATE cluster_runs SET status='error'` в уже аборченной транзакции. Он падает сам на `InFailedSQLTransactionError`, затирая исходное исключение; прогон навсегда остаётся в `status='running'`; APScheduler логирует job как `executed successfully`. За 3 дня: 47 строк `running`, 0 строк `error`. Алерта нет — единственное правило `FrontierManualSignalJobFailedRecently` смотрит на `admin_manual_jobs` (manual-путь), куда scheduled-задачи не пишут; в той таблице одна строка от 10.04.2026.

**Where to look:** первопричина ошибок схемы видна ТОЛЬКО в `docker logs frontier-intelligence-postgres-1` — в логах admin её нет вообще (0 вхождений против 36 у mcp). Не начинай с логов admin.

**Уточнение 2026-08-02 (при чистке таблицы).** Обработчик ошибки ломается не всегда — он работает, когда отказ быстрый и не портит транзакцию: 9 честных строк `error` за 30.03–01.04 по `disruption`, все закрыты за ~8 мс. Не записывается статус в двух случаях: (1) субпроцесс убит SIGKILL по OOM — писать некому; (2) ошибка БД аборчивает транзакцию — обработчик падает сам. Поэтому «ноль error-строк» надо читать как «ноль за последние 3 дня», а не за всю историю.

**OOM на `disruption` гораздо старше, чем казалось:** зависшие строки идут с **04.04.2026**, а не с конца июля. По месяцам: апрель 6, май 5, июль 38, август 6. То есть signal-analysis для `disruption` падал почти четыре месяца, и это не заметили — ровно потому, что провал писался как успех.

**How to apply.**
Применить миграцию (аддитивная, `ADD COLUMN IF NOT EXISTS`, `source_count` не трогает):
```
docker cp storage/postgres/migrations/<файл>.sql frontier-intelligence-postgres-1:/tmp/m.sql
docker exec frontier-intelligence-postgres-1 sh -c 'psql -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB -f /tmp/m.sql'
```
Перезапуск задач анализа вручную (не ждать cron 03:35 / */8h :20):
```
docker exec frontier-intelligence-admin-1 python -m admin.backend.manual_jobs <job> <workspace|__all__>
```
job = `run_semantic_clusters` | `run_signal_analysis` | `run_missing_signals` | `run_novelty_judge` и др. (полный список — `_dispatch` в `admin/backend/manual_jobs.py`). Возвращает одну строку JSON со `status`.

Проверка, что ожило: `SELECT max(updated_at) FROM emerging_signals` должен сдвинуться, и 4 инструмента отвечать 200 на `POST http://127.0.0.1:8100/tools/<name>` с телом `{"workspace":"design"}`.

**Закрыто 2026-08-02:**
- миграция применена, все 5 workspace пересчитаны, 19/19 MCP-инструментов отвечают 200;
- лимит admin поднят 2g → 4g, OOM на `disruption` снят (пик 2.61 GiB) — см. [[ref_host_capacity]];
- добавлена группа алертов `frontier_analysis_freshness` (`FrontierAnalysisStale` 48ч / `...Critical` 96ч / `...ExporterDown` на `absent()`), метрика через textfile collector — см. [[ops_prometheus_alert_deploy]].

Алерт намеренно построен **на свежести данных, а не на статусе джоба**: статус врёт (пишет success при полном отказе), а `max(updated_at)` — нет. Это ловит любую причину заморозки, включая ещё не найденные.

Чистка сирот выполнена 02.08.2026: 93 строки переведены `running` → `error` с маркером `summary->>'retro_closed'`, `finished_at` выставлен равным `started_at` как заглушка (реальное время отказа неизвестно). Бэкап: `backups/cluster_runs_orphans_backup_20260802.csv` на сервере. Скрипт идемпотентный, с транзакцией и `\copy`-бэкапом — `scripts/close-orphan-cluster-runs.sql`; повторять по мере накопления сирот, пока не исправлен сам баг:
```
docker cp scripts/close-orphan-cluster-runs.sql frontier-intelligence-postgres-1:/tmp/c.sql
docker exec frontier-intelligence-postgres-1 psql -v ON_ERROR_STOP=1 -U frontier -d frontier -f /tmp/c.sql
```
Перед запуском убедиться, что активных job-субпроцессов нет: `docker exec frontier-intelligence-admin-1 ps aux | grep manual_jobs`.

**✅ Баг записи статуса исправлен и задеплоен 2026-08-02** (образы admin+worker пересобраны, контейнеры пересозданы):
- `worker/services/semantic_clustering.py` — хелпер `_mark_run_failed`: `rollback()` перед записью, тип и текст первопричины в `summary`, собственный сбой глушится в лог и не подменяет исходное исключение; первопричина логируется ДО recovery-записи. Применён в обоих местах (`run_semantic_clustering`, `run_signal_analysis`).
- `admin/backend/scheduler.py` — `_describe_returncode()`: SIGKILL теперь отличим от логической ошибки (`killed_by=SIGKILL exit_code=-9`), раньше было безликое `job_subprocess_failed`. Плюс `_run_for_active_workspaces` возвращает `status="error"` и `failed_count` при любом упавшем workspace вместо безусловного `"ok"`, и текст ошибки попадает в `results`.
- Регрессионные тесты: `tests/test_cluster_run_status.py` + два в `tests/test_admin_scheduler.py`. Существующий тест `test_run_for_active_workspaces_isolates_workspace_failure` закреплял неверный контракт (`status == "ok"` при падении) — поправлен.
- Проверено на живой БД скриптом, воспроизводящим аборт транзакции: `status='error'`, `finished_at` записан, `error_type=ProgrammingError` в summary.

**Осталось незакрытым:** генерация тем missing_signals падает на не-JSON от LLM (`worker/services/missing_signals.py:197`, воспроизводится на ai_trends и ai_products_media, на статус задачи не влияет). См. [[ops_code_deploy_needs_image_rebuild]] — правки Python требуют пересборки образа.

---

## ✅ 2026-08-17 — вторая половина плановых задач вообще не отдавала исход (коммит `0a1555a`)

Замер: из **16** задач планировщика админки исход отдавали ровно **8**. Тяжёлые пишут его внутри `_run_job_subprocess`, по одному разу НА ВОРКСПЕЙС (отсюда и формулировка алерта «счётчик считает по воркспейсам»). Лёгкие восемь — балансы провайдеров, каталог/ключ/health/reconcile OpenRouter, xray, срочные тренды — идут прямо в event loop мимо субпроцесса и не оставляли **ничего**. Исключения они не глотают: отказ улетает в APScheduler и попадает в лог, но лог, который никто не грепает, равен тишине.

**Главный вывод — про диагностику молчащих алертов.** Новых правил не потребовалось: `FrontierAdminJobFailing` и `…Daily` фильтруют по `outcome`, а НЕ по имени задачи, то есть покрывали эти восемь с первого дня — считать было нечего. Правило было одновременно верным и бессильным, и снаружи это неотличимо от «всё хорошо». У молчащей сигнализации две причины с противоположным лечением: правило не то либо данных под правилом нет. Отличать — вопросом «кто производит величину, на которую смотрит правило» (тот же принцип, что и в `tests/test_alert_rules_contract.py`).

**Решение:** декоратор `_records_run_outcome(job_name)` на лёгких задачах — пишет `ok`/`skipped`/`failed` и **пробрасывает исключение дальше** (метрика дополняет лог, а не заменяет). Возврат `{"status": "error"}` без исключения тоже → `failed`, иначе отказ статусом невидим для правила `failed|timeout`. `skipped` пишется намеренно: задача, пропускающая КАЖДЫЙ прогон (нет ключа провайдера), выглядит здоровой ровно пока этого не видно — две такие нашлись в первую минуту.

**Развилка объявлена явно:** `_PER_WORKSPACE_OUTCOME_JOBS` (8 самоотчётных) против декоратора, а `tests/test_scheduler_job_outcomes.py` требует, чтобы каждая зарегистрированная задача была покрыта РОВНО одним механизмом. Без этого семнадцатая задача приехала бы молчащей — так эти восемь и возникли. Плюс проверки: имя в декораторе = `id=` в `add_job` (расхождение приписывает исход чужой задаче — метрика есть, непустая и врёт); не оба механизма сразу (двойной счёт срабатывает порогом «≥2 отказа» с одного); нет фантомов в списке после переименования.

**Грабля разбора (тест поймал сам себя):** константа объявлена с аннотацией, то есть это `ast.AnnAssign`, а не `ast.Assign` — разбор, знающий только `Assign`, возвращал пустое множество, и все восемь тяжёлых выглядели непокрытыми. Подсветила проверка «а разбор вообще что-нибудь нашёл». Мутаций 4, убито 4.

**Деплой:** пересборка `server-build-stack.sh admin` + `docker compose up -d admin` **без** `--force-recreate` (см. [[ops_compose_recreate_name_conflict]]). После пересоздания счётчики обнуляются: сразу видны только 8 новых, тяжёлые возвращаются на своём кроне — не принимать за регрессию.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

31.07–02.08 код уехал без миграции: аналитика заморожена 54ч, провалы писались как success — ИСПРАВЛЕНО 02.08; первопричину схемных ошибок искать в логах postgres, не admin. **17.08:** 8 из 16 крон-задач не отдавали исход ВООБЩЕ — при этом правила уже фильтровали по outcome, а не по имени, т.е. были верны и бессильны разом; декоратор `_records_run_outcome` + тест на покрытие развилки, `skipped` пишется намеренно
