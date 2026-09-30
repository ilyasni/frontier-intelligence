# Handoff: проверка TLS к GigaChat (gpt2giga-proxy и admin)

base_sha: 88da1c5
written_by: claude-code
state: deployed 2026-09-30 (одобрено владельцем) · verified

## Понимание задачи

gpt2giga-proxy и admin (`gigachat_balance.py`) обменивали долгоживущий ключ авторизации GigaChat
на токен (`POST https://ngw.devices.sberbank.ru:9443/api/v2/oauth`) с выключенной проверкой TLS:
`PYTHONHTTPSVERIFY=0`, глобальный monkeypatch в `disable_ssl.py`, `GIGACHAT_VERIFY_SSL_CERTS=False`.
Причина отключения — хосты Сбера подписаны Russian Trusted Root CA, которого нет в certifi и Debian.
Плюс `pip install gpt2giga` без пина: на PyPI 0.3.x с переименованными переменными.

## Изменённые файлы (локальное дерево, на сервер не перенесены)

- `config/certs/russian_trusted_root_ca.crt`, `config/certs/README.md` — корень и отпечаток.
- `gpt2giga-proxy/Dockerfile` — без отключения TLS, `requirements.txt`, `ARG PIP_INDEX_URL`.
- `gpt2giga-proxy/requirements.txt` — снимок `pip freeze` живого контейнера (gpt2giga 0.1.5, gigachat 0.2.0).
- `gpt2giga-proxy/run_proxy.py` — проверка по умолчанию, `--gigachat.ca-bundle-file`; ключ больше не
  в argv (был виден `ps` на хосте); при явном `GIGACHAT_VERIFY_SSL_CERTS=False` убирает
  `GIGACHAT_CA_BUNDLE_FILE` из env (SDK иначе перекрывает opt-out бандлом).
- `gpt2giga-proxy/disable_ssl.py` — удалён.
- `shared/config.py` — `gigachat_verify_ssl_certs` по умолчанию True, `gigachat_ca_bundle_file`,
  свойство `gigachat_tls_verify`. Локальный файл пересобран из серверного (локальный отставал на 453b852).
- `admin/backend/services/gigachat_balance.py` — оба httpx-клиента на `settings.gigachat_tls_verify`.
- `docker-compose.yml` — только сервисы gpt2giga-proxy (env + volume с корнем) и admin (env).
  Файл целиком не копировать: локальный и серверный расходятся в чужих местах (postgres shm, neo4j retention).
- `.env.example` — `GIGACHAT_VERIFY_SSL_CERTS=True`.
- `tests/test_gpt2giga_run_proxy.py` — проверки по умолчанию, opt-out, ключ не в argv, `gigachat_tls_verify`.

## Validation

- `py -3.12 -m pytest -q tests/test_gpt2giga_run_proxy.py tests/test_admin_alert_notifications.py tests/test_provider_quota_guard.py` — 19 passed.
- Локальный образ прокси (чистый python:3.11-slim): httpx с корнем → HTTP 405/401 от ngw, gigachat.devices,
  api.giga.chat; с certifi → CERTIFICATE_VERIFY_FAILED. Прокси с фиктивным ключом только в env →
  OAuth 401 `clientId is absent in db` (TLS прошёл, ключ прочитан из env); в `/proc/*/cmdline` ключа нет;
  opt-out → `verify_ssl_certs False, ca_bundle_file None`.
- Независимое ревью: 2 дефекта и 9 рисков, все закрыты правками или шагами выката ниже.

## Выкат (выполнен 2026-09-30, ~18:46–18:55 UTC)

- Корень положен в `config/certs/`, отпечаток сверен. Образы для отката: `frontier-intelligence-gpt2giga-proxy:pre-tls-20260930`, `frontier-intelligence-admin:pre-tls-20260930`. Бэкапы: `.env.bak-pre-tls-20260930` (600, gitignored), `docker-compose.yml.bak-pre-tls-20260930` (untracked).
- Прокси: локальный образ (`:tls-20260930`, 5 env) через `docker save | docker load`, `up -d --no-build --no-deps --force-recreate`. Смоук: настоящий эмбеддинг EmbeddingsGigaR — длина 2560; `/v1/models` 200; в логе `verify_ssl_certs True`, `ca_bundle_file` задан, ошибок нет.
- admin: `scripts/server-build-stack.sh admin`, затем `docker compose up -d --no-build --no-deps --force-recreate admin` с профилями из `compose-profiles.sh`. **`scripts/server-recreate-admin.sh` сломан:** поднимает только профиль `core`, а admin зависит от `xray` → «no such service: xray», контейнер не пересоздаётся. *Исправлено в `01d007d`: скрипт берёт профили из `compose-profiles.sh`.* Смоук: `fetch_gigachat_balance()` → status ok через проверенный TLS.
- `.env`: `GIGACHAT_VERIFY_SSL_CERTS=True`.

План, по которому шли:

1. Корень и README положить на сервер первыми, проверить отпечаток `D2:6D:…:CF:31` и что это файл (иначе compose создаст каталог).
2. Прокси: образ собрать локально на чистом python:3.11-slim и перевезти `docker save | ssh docker load`.
   На сервере не собирать: `frontier/python-base:3.11-slim` — это образ admin с 75 запечёнными
   переменными окружения, включая секреты (отдельная CRITICAL-находка).
3. Остальные файлы — точечно, compose только двумя хунками. `.env`: бэкап, затем `GIGACHAT_VERIFY_SSL_CERTS=True`.
4. Пометить текущие образы `:pre-tls-20260930`; `up -d --force-recreate --no-build gpt2giga-proxy`;
   admin — пересборка (`COPY config/`), в неё попадут и 3 коммита после 2026-09-20 (4e37d8e, 002a19e, c204678).
5. Смоук: файл корня в контейнерах, лог прокси `verify_ssl_certs True`, реальный запрос эмбеддинга (длина 2560),
   баланс в admin не `oauth_error`. Затем коммит на сервере только своих файлов.

Откат: вернуть теги `:pre-tls-20260930`, compose и `.env` из бэкапа, `up -d --force-recreate`.

## Неопределённости и риски

- Смоук на проде с настоящим ключом не выполнялся.
- В транскрипт сессии попали значения `TG_API_HASH_0` и `DATABASE_URL` (из Config.Env базового образа) — решение о ротации за владельцем.
