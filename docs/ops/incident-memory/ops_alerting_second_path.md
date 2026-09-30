---
name: ops_alerting_second_path
description: "Второй путь доставки алертов мимо admin (04.08.26) — грабли: chat_id у Alertmanager это int64 (а в .env @имя), URL прокси нельзя через sed, docker exec без -i глотает stdin"
metadata: 
  node_type: memory
  type: project
  originSessionId: 6c35eeba-7583-4412-abca-3fea83f47cab
  modified: 2026-08-04T13:08:42.674Z
---

До 04.08.2026 весь алертинг шёл единственным вебхуком `Alertmanager -> admin -> Telegram`, то есть зависел от сервиса, о падении которого должен сообщать: **135 провалов доставки из 296 за 7 дней**, все в окно, когда admin лежал.

## Что теперь

- Receiver **`telegram-direct`** в `prometheus/alertmanager.yml` ходит в Telegram сам. 11 критических правил идут **обоими** путями: маршрут с `continue: true` + явный catch-all.
  - **Catch-all обязателен.** Если дочерний маршрут совпал, receiver РОДИТЕЛЬСКОГО маршрута не применяется. Без явного catch-all критический алерт ушёл бы только прямым путём.
- **`FrontierWatchdog`** (`expr: vector(1)`, firing всегда) — глушится в blackhole первым маршрутом. Его ценность в отсутствии, а не в доставке.
- **`scripts/alert-watchdog.sh`** в cron `*/10` на хосте: опрашивает Prometheus и Alertmanager по loopback, проверяет наличие watchdog-алерта и рост `alertmanager_notifications_failed_total`; при поломке шлёт в обход admin и маршрутизации. За ним следит `FrontierWatchdogStale`.
- Токен вебхука уехал из query string в `basic_auth` (uvicorn логировал полный путь → секрет в docker-логах без ротации).

## Грабли (все стоили времени)

**1. «Прямого» пути не существует.** Egress к `api.telegram.org` с хоста закрыт (`Network is unreachable`), работает только socks5 `xray:10808`, и это имя резолвится **лишь внутри docker-сети**. Поэтому: Alertmanager ходит через тот же прокси, а хостовый watchdog отправляет через `docker exec` в первый живой контейнер (`admin` пробуется ПОСЛЕДНИМ — он подозреваемый).

**2. `chat_id` у Alertmanager — `int64`.** В `.env` лежит `@имя` канала. Alertmanager: `cannot unmarshal !!str into int64`. Плюс YAML не разрешает голому скаляру начинаться с `@` (`found character '@' that cannot start any token`). Заведена отдельная **`ALERT_TELEGRAM_CHAT_NUMERIC_ID`**; получить: `getChat?chat_id=@имя` → `result.id`. `@имя` осталось для Bot API в admin, там оно валидно.

**3. URL прокси НЕЛЬЗЯ подставлять через `sed`.** В нём учётные данные, а `&` в пароле sed трактует как «весь совпавший текст». Ушёл в `HTTPS_PROXY` контейнера + `proxy_from_environment: true` (действует только на этот receiver; вебхук в admin идёт напрямую, плюс `NO_PROXY=admin,...`).

**4. `docker exec` БЕЗ `-i` не пробрасывает stdin.** Проверяя авторизацию вебхука, получил 403 на все способы включая рабочий и чуть не записал как поломку. Токен приходил в контейнер пустым — в логах admin видно дословно `?token=` без значения. Всегда `docker exec -i`, когда что-то передаётся через stdin.

**5. cron зовёт скрипт через `bash script.sh`, а не напрямую.** `sync-push` с Windows передаёт `--chmod=Fu=rw` и снимает бит исполнения при каждой синхронизации — прямой вызов сломался бы молча.

## Проверка без отправки сообщения

```bash
docker run --rm -v /tmp/am.yml:/tmp/am.yml:ro --entrypoint amtool prom/alertmanager:latest check-config /tmp/am.yml
docker run --rm -v /tmp/am.yml:/tmp/am.yml:ro --entrypoint amtool prom/alertmanager:latest \
  config routes test --config.file=/tmp/am.yml severity=critical alertname=FrontierAdminDown
```

**Пересоздание обязательно, не restart:** `alerts.yml` и `alertmanager.yml` смонтированы как ОТДЕЛЬНЫЕ ФАЙЛЫ, rsync заменяет inode — см. [[ops_prometheus_alert_deploy]].

Связано: [[project_docs_audit_2026_08_04]], [[ops_admin_event_loop_starvation]], [[project_daily_alert_triage_loop]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

второй путь доставки мимо admin: chat_id это int64, URL прокси нельзя через sed (`&` в пароле), `docker exec` без `-i` даёт ложный 403, catch-all после `continue: true` обязателен
