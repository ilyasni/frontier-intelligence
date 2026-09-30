---
name: project_ruptures_dead_branch
description: "Детектор точек разладки на ruptures не исполнился ни разу за всё время: два независимых отказа (пакет не в том образе + list вместо ndarray) под общим `except Exception`; удалён 16.08.2026, worker-образ похудел на 201 МБ"
metadata: 
  node_type: memory
  type: project
  originSessionId: cb299855-8c0b-4c2b-8f4d-b3f2a950f8cd
  modified: 2026-08-16T13:21:07.506Z
---

**2026-08-16.** В `_detect_change_points` (`worker/services/semantic_clustering.py`) первой стояла
ветка на `ruptures` (Pelt/Window), а разностный путь числился запасным. Ветка не отработала
**ни разу ни в одном образе** — отказов было два, и каждого хватало по отдельности:

1. `ruptures==1.1.9` стоял только в `worker/Dockerfile`, а обе кластерные задачи идут
   субпроцессом контейнера **admin** (`scheduler._run_job_subprocess` → `python -m
   admin.backend.manual_jobs`). В admin-образе пакета нет → `rpt is None`.
2. Там, где пакет есть (worker-образ и задокументированный ручной обход `docker compose exec
   worker python scripts/run_semantic_clustering.py`), `rpt.*.fit(signal)` получал **python-список**,
   а ruptures требует ndarray → `AttributeError: 'list' object has no attribute 'ndim'` на
   **282 реальных сериях из 282**.

`except Exception: breakpoints = []` глотал оба молча, а `_thresholds_from_cfg` три месяца писал
в `cluster_runs.thresholds` «change_point_method=window, penalty=auto» как параметры прогона.
Единственный тест на детектор подавал плоскую серию `[2,2,2,2]` и проверял `breakpoints == []` —
утверждение истинное при любом исходе, поэтому подмена была невидима.

## Замер, на котором принято решение (read-only, worker-образ)

- До детектора вообще доходят **282 серии из 41 566**: у 99.3% меньше 4 точек → ранний возврат.
  У disruption — 199.
- Если починить оба слоя: настроенный метод `window` находит точки в **5 из 282** и в
  **0 из 199** у disruption. `pelt` — 124/282. Разностный путь — 231/282.
- Время: 22 мс на все 282 серии. Цена варианта «добавить ruptures в admin» — **+119 МБ**
  (scipy 113 МБ тянется только им; в admin его нет при наличии fastembed/onnxruntime).

Вывод: библиотека не была рычагом ни для чего. Ветка и три настройки
(`CHANGE_POINT_METHOD/_PENALTY/_JUMP`) удалены, `ruptures` убран из `worker/Dockerfile` и
`requirements-dev.txt`. Образ worker **1.01 ГБ → 809 МБ (−201 МБ)**, сравнялся с admin.

## Что осталось живым и что открыто

- `CHANGE_POINT_MIN_SIZE` (порог длины серии `max(min_size*2, 4)`) и `CHANGE_POINT_RECENT_HOURS`
  — **живые**, их трогать нельзя.
- Открытая развилка: порог разностного детектора `max(1.5*mean|Δ|, 1.0)`. На целых `doc_count`
  константа 1.0 значит «движение на один документ = разладка», срабатывает на 231/282.
  `has_recent_change_point` гейтит стадию stable и отбор срочных телеграм-алертов, так что
  пересмотр порога — решение «каких сигналов станет меньше», а не техническая правка.
  В тесте `test_change_point_detector_pins_the_difference_rule` это поведение закреплено
  численно: при пересмотре порога тест обязан упасть.

## Проверка остальных образов (сделана заодно)

Жёсткий класс чист: `walk_packages` по `shared`+`worker`+`admin` внутри admin- и mcp-образов
(113 модулей), `shared`+`ingest` в ingest (59), `shared` в crawl4ai (47) — **0 отказов**.
Мягких (охраняемых `try/except ImportError`) в прод-коде всего шесть, и кроме ruptures все
закрыты: numpy, `qdrant_client.models.DatetimeRange`, telethon, prometheus_client — есть везде,
где исполняются. У `mcp/guards.py` комментарий «mcp-образ без PyYAML» **устарел**: yaml там есть
транзитивно, построчный разбор — мёртвый, но безвредный код.

Рядом: **mcp-gateway** несёт копии `shared/`, `worker/`, `admin/` от 8 мая, унаследованные от
`frontier/python-base` (его Dockerfile копирует только `mcp_gateway.py`), со своим незапиненным
стеком (starlette 1.4.1, pydantic 2.13.4 против 0.41.3 / 2.7.1 у остальных) — 12 модулей
`admin.backend.*` там не импортируются. Сегодня инертно: `mcp_gateway.py` не импортирует ни
строки из этих деревьев. Первый же `from shared...` в шлюзе это подорвёт.

Общий класс — тот же, что в [[ops_silent_analysis_failure]] и
[[ops_llm_truncation_silent_fallback]]: «загружено и валидно» ≠ «может сработать», а
проглоченное исключение превращает жёсткий отказ в правдоподобное число.

Связано: [[ops_code_deploy_needs_image_rebuild]], [[ops_admin_image_needs_worker_deps]],
[[ops_running_tests]], [[project_clustering_coverage]], [[ops_compose_recreate_name_conflict]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

детектор на ruptures не сработал НИ РАЗУ: два отказа под общим `except Exception`, а прогон писал в БД параметры как успех. Даже почини — 0 из 199 серий. Удалено 16.08
