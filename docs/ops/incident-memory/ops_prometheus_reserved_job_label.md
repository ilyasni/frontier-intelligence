---
name: ops_prometheus_reserved_job_label
description: "Метка `job` зарезервирована Prometheus под имя скрейп-задачи: одноимённая метка приложения уезжает в exported_job, и `sum by (job)` схлопывает все джобы в один ряд. В проекте принято имя job_name"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5162e2f9-5cb5-4e98-ba24-996b104915e8
  modified: 2026-08-06T19:54:59.363Z
---

**2026-08-06.** `frontier_admin_job_runs_total` был объявлен с меткой `job` (имя джоба планировщика). При скрейпе Prometheus проставляет свою метку `job` (имя скрейп-задачи), а одноимённую метку приложения при `honor_labels: false` — по умолчанию — **молча переименовывает в `exported_job`**.

Измеряется так:

```bash
ssh frontier-intelligence "curl -sS --get 'http://127.0.0.1:9090/api/v1/query' --data-urlencode 'query=frontier_admin_job_runs_total' | python3 -c \"import sys,json;[print(r['metric']) for r in json.load(sys.stdin)['data']['result'][:3]]\""
```
→ в метках видно `'exported_job': 'run_retrospective_review', 'job': 'admin'`.

**Два следствия, второе хуже.** `sum by (job)` в правиле возвращал **один ряд** `{job="admin"}` при девяти рядах на `/metrics` сервиса — то есть отказы разных джобов складывались между собой. И `{{ $labels.job }}` в тексте уведомления печатал «Джоб **admin** падает повторно», что для триажа бесполезно.

**Как в проекте правильно:** метка называется `job_name`. Это уже было принято в соседних метриках (`frontier_admin_manual_job_oldest_running_age_seconds`, `frontier_admin_manual_jobs_recent_failures`) и в белом списке меток `admin/backend/services/telegram_alerts.py`. То есть грабли знали — но не везде.

**Инвариант закреплён** тестом `tests/test_alert_rules_contract.py::test_no_rule_groups_own_metrics_by_the_reserved_job_label`: ни одно правило не имеет права группировать метрику с префиксом `frontier_` по `job`. Мутация проверена.

Связано: [[ops_prometheus_alert_deploy]], [[project_rsi_threshold_loop]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

метка `job` принадлежит Prometheus: своя уезжает в exported_job; в проекте принято `job_name`
