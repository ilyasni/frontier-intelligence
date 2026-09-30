---
name: ops-proxy-egress-cloudflare
description: Прямой egress с сервера к Cloudflare/Substack/Medium-хостам не работает (Read/ConnectTimeout) — rss/web источникам нужен proxy_config через xray
metadata: 
  node_type: memory
  type: project
  originSessionId: 05070741-0f6c-4fcd-882f-c0fffe542ee7
---

Прямые HTTP-запросы из контейнеров сервера к Cloudflare-фронтованным хостам (Smashing, Substack-фиды, Medium, Intercom, Ghost и т.п.) виснут до таймаута; через `socks5://xray:10808` те же URL отвечают 200 за <1с. Это хроническое свойство egress-а хостинга, не инцидент.

**Как применять:**
- Новым rss/web источникам на западных хостах сразу прописывать в `config/sources.yml`: `proxy_config: {type: socks5, host: xray, port: 10808}`.
- Диагностика мёртвого источника: `source_runs.error_text = 'ReadTimeout:'` при `recent_success_count ≈ 0` → почти наверняка нет прокси (`sources.proxy_config = '{}'`).
- Bootstrap ([[ops-source-management]]) перезаписывает `proxy_config` из sources.yml (отсутствие поля → `{}`), поэтому править надо И yml, И БД (или yml + bootstrap).
- Ingest-scheduler перечитывает источники из БД каждые 5 минут и при изменении конфига (hash) запускает источник немедленно — рестарт ingest не нужен.
- 2026-07-04: 14 хронически мёртвых источников переведены на прокси (smashing, prototypr, uxcollective, csstricks, intercom, import_ai, the_gradient, ahead_of_ai, interconnects, latent_space, algo_bridge, asterisk, noema, robot_report).
- 2026-07-05: web_worksinprogress → прокси (DIRECT=ReadTimeout, XRAY=200); правка в yml+БД. Метод проверки ПЕРЕД добавлением прокси (чтобы не cargo-cult'ить): `docker compose exec ingest python3` → httpx.get(url) без прокси и с `proxy="socks5://xray:10808"`, сравнить status/bytes/items. Если DIRECT и XRAY идентичны — прокси НЕ поможет (источник либо жив напрямую, либо мёртв у источника). Так отсеяны: venturebeat_ai/benedict_evans (живы напрямую), nvidia_dl (отдаёт статьи 180д, мёртв у источника), uxmatters (статьи 2.3г, мёртв у источника) — этим прокси бесполезен, их надо ОТКЛЮЧАТЬ, а не проксировать (их ловит FrontierSourceFeedStale, см. [[ops_prometheus_alert_deploy]]).
- Российские хосты (habr, 3dnews) и arXiv работают напрямую — им прокси не нужен.
- Отдельно: arXiv не публикует анонсы в ночь пт/сб и праздники США → ai_research/design предсказуемо «замолкают» по выходным, FrontierNoNewPosts может фолзить.

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

прямой egress к Cloudflare/Substack/Medium мёртв, rss/web нужен proxy_config xray; ReadTimeout+0 успехов = нет прокси
