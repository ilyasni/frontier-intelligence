# Handoff: секреты, запечённые в Docker-образы

base_sha: c1fb9bf
written_by: claude-code
state: deployed 2026-09-30 (одобрено владельцем) · загрязнённые образы удалены с хоста

## Понимание задачи

В образах frontier/python-base, admin, crawl4ai, ingest, mcp, mcp-gateway, worker, xray было по 75
переменных окружения в Config.Env, из них 14 секретов (ключи GigaChat/OpenRouter/Polza/Wormsoft, S3,
пароль БД и Neo4j, токены ботов, TG_API_HASH_*). Каждый контейнер нёс секреты всех сервисов:
mcp-gateway (0.0.0.0:8102 без аутентификации) — 13 чужих, xray — 13, crawl4ai и mcp — по 10.

## Механизм (установлен по истории образов, значения не читались)

2026-05-05 10:28–10:29 UTC два `docker commit` контейнера, запущенного `sleep 600` с окружением из
.env: слой 725 КБ (11 исходников admin/shared и 26 .pyc — ручной хотфикс, секретов в файлах нет) и
пустой слой; всё окружение контейнера ушло в Config.Env. Дальше наследование: `FROM` берёт Env
родителя; `server-ensure-python-base-image.sh` при недоступном Docker Hub тегировал базу из образа
admin/mcp/worker; overlay-сборки шли поверх прежних образов. Бэкапы образы не сохраняют — с хоста
они не уходили.

## Сделано

- `scripts/check_image_env.py` — проверка образа (только имена): секретоподобные переменные или > 15 переменных → exit 1. Тест: `tests/test_check_image_env.py`.
- `scripts/server-ensure-python-base-image.sh` — база только из чистого python:3.11-slim; подмены образом сервиса больше нет; грязная база → останов.
- `scripts/server-build-stack.sh` — проверка собранных образов; вызов базы без потери кода выхода.
- `scripts/server-build-overlay.sh` — отказ строить overlay поверх грязного образа.
- `scripts/strip_image_env.py` — копия образа с вычищенным Config.Env: слои побитно те же, CMD/ENTRYPOINT/WORKDIR/HEALTHCHECK/EXPOSE/LABEL/USER сверяются.
- `docker-compose.yml`, сервис mcp: объявлены 11 переменных, которые код mcp читает, а compose не
  передавал (OpenRouter/Polza ключи, адреса, модели; GIGACHAT_MODEL_RELEVANCE/CONCEPTS/VALENCE).
  Двумя агентами проверено: остальные сервисы фантомных переменных не читают.
  **Побочный эффект — исправление дрейфа:** mcp с мая работал на запечённых POLZA_TEXT_MODEL и
  POLZA_SYNTHESIS_MODEL, отличных от текущих в .env; GIGACHAT_MODEL_VALENCE из .env убрана, а в образе оставалась.

## Выкат

- Теги отката: `frontier-intelligence-{admin,crawl4ai,ingest,mcp,mcp-gateway,worker,xray}:pre-cleanenv-20260930`,
  `frontier/python-base:tainted-20260930`; `docker-compose.yml.bak-pre-cleanenv-20260930`.
- Чистый python:3.11-slim (3.11.16, digest e41613d4…) завезён `docker save | docker load`, стал `frontier/python-base:3.11-slim`.
- 7 образов очищены `strip_image_env.py` (75 → 6 env, crawl4ai 76 → 7), пересозданы по одному:
  все running, рестартов 0, ошибок в логах нет; необъявленных секретов в контейнерах 0
  (mcp-gateway: секретов 0 вместо 13). MCP-инструменты frontier отвечают, лаг потоков 0.

## Validation

- `py -3.12 -m pytest -q tests/test_check_image_env.py tests/test_gpt2giga_run_proxy.py` — passed.
- `python3 scripts/check_image_env.py frontier-intelligence-*:latest frontier/python-base:3.11-slim` — все ok.

## Удаление загрязнённых образов (2026-09-30, по просьбе владельца)

- 31 тег (`pre-*`, `overlay-base-*`, `predeploy-*`, `:pre-cleanenv-20260930`, `frontier/python-base:tainted-20260930`) и 1478 грязных образов без тегов (кэш classic-сборщика) — `docker rmi` без `-f`.
- 52 грязных предка держались за очищенные `:latest`: `docker load` привязал копии к ним как к Parent по префиксу слоёв. Убраны перезагрузкой: save → stop/rm 7 контейнеров → rmi → load → up; простой ~85 с (19:53:52–19:55:17 UTC). Parent у всех 7 пуст.
- Итог: на хосте 33 образа, грязный по эвристике один — `searxng/searxng:latest` (официальный образ, 18 собственных переменных, секретов нет; ложное срабатывание порога). Сервисы работают, конвейер обрабатывает посты.
- Откат на прежние образы больше невозможен — их нет (по решению владельца).

## Что дальше (владелец)

1. Ротация ключей — владелец решил 2026-09-30: пока не нужна. Варианты на случай признаков компрометации —
   context/proposals/2026-09-30-frontier-baked-image-env.md.
2. Следующая обычная сборка пойдёт на чистой базе 3.11.16: возможен дрейф непиннутых зависимостей.

## Риски отката

Отката на прежние образы нет: они удалены вместе с секретами. При сбое сервиса — пересборка на чистой
базе `scripts/server-build-stack.sh <svc>` (проверка `check_image_env.py` встроена). Compose до правки mcp —
`docker-compose.yml.bak-pre-cleanenv-20260930` на сервере.
