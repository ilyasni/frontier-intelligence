---
name: ops_source_management
description: "Как управлять источниками (sources) — sources.yml частичное зеркало, bootstrap UPSERT, docker cp без пересборки"
metadata: 
  node_type: memory
  type: reference
  originSessionId: b69c9e3d-4231-4552-a5c7-a2cdc1467d35
---

Источники живут в таблице `sources` (Postgres). Сидятся из `config/sources.yml` через `admin/backend/services/bootstrap_configs.py::bootstrap_sources_from_config` (UPSERT по `id`, **без удаления**).

**Ключевое:**
- `sources.yml` — **частичное зеркало**: ~69 записей в yml, но ~141 в БД. Остальные ~72 добавлены через admin напрямую (DB-only, напр. `api_hn_newstories`, `api_hn_beststories`).
- `config/` **baked** в образ admin (НЕ bind-mounted) → правка yml требует пересборки ИЛИ обхода (см. ниже).
- Применить yml-правки БЕЗ пересборки: `docker cp config/sources.yml frontier-intelligence-admin-1:/app/config/sources.yml` затем `docker exec frontier-intelligence-admin-1 python -c 'import asyncio; from admin.backend.services.bootstrap_configs import bootstrap_sources_from_config as b; r=asyncio.run(b()); print(len(r["bootstrapped"]))'`.
- **Отключить источник:** если в yml — `is_enabled: false` + bootstrap; если DB-only — `UPDATE sources SET is_enabled=false WHERE id=...` (bootstrap его не вернёт, его нет в yml).
- **Добавить:** запись в yml (минимальный extra: preset/quality_tier/expected_signal_types/source_authority — bootstrap дополнит fetch/parse дефолтами через `validate_source_payload`). preset подставляет url ТОЛЬКО если url пуст (`apply_source_preset`), так что явный url безопасен с любым preset-лейблом.
- **ingest нужно перезапустить** (`docker restart frontier-intelligence-ingest-1`), чтобы новые/отключённые источники подхватились в расписание.

**Проверка доступности:** host-curl ненадёжен для arXiv (`rss.arxiv.org/rss/cs.*` отдаёт пустой фид ~892 байта на сырой запрос — обновляется ~раз в сутки; worker фетчит через proxy/UA и получает статьи). Надёжный критерий «работает» — есть ли посты в БД (`posts.source_id`, `relevance_score`). «items=1» в grep по фиду = минифицированный XML (артефакт `grep -c`, не реальное число).

**Полезность источника:** `posts.relevance_score >= 0.6` pass-rate за 30д. Топ-сигнал: arXiv ~97%, Habr AI/ML ~95%. Шум: TASS Transport 16%, Medium Design/Future ~32%, HN New Stories (firehose). Общий pass ~64.7% (2026-06-28).

**Аудит 2026-06-28:** отключено 7 битых (HN New, lenta×2, tinkoff github, 3 dead RU telegram); добавлено arXiv cs.CL×3 + cs.CV×2 (был пробел NLP/LLM); усилены тонкие workspace +12 фидов (HF blog, BAIR, stat.ML, MIT TR AI, VentureBeat, NN/g, Smashing, A List Apart, UX Collective, Verge AI). The Batch (404) и Ars Technica (unreachable) отсеяны.

**Discovery-расширение 2026-06-28 (commit 146c255):** +31 источник через Workflow-фан-аут (subagents) + серверная курл-верификация. По workspace: ai_research +9 (DeepMind/Google Research/MS Research/Ahead of AI/The Gradient/arXiv cs.MA+cs.SE + tg Сиолошная/gonzo_ML), ai_trends +3 (Import AI/AINews/O'Reilly Radar), ai_products_media +5 (OpenAI Blog/Simon Willison/NVIDIA DL/DTF + tg Denis Sexy), disruption +6 (Stratechery/Benedict Evans/Lenny's/rb.ru + tg Дизраптор/Epic Growth), design/CX-UX +8 (UX Matters/IxDF/UX Movement/UX Weekly/Prototypr/CSS-Tricks + tg UX Notes/Design Prosmotr). ГРАБЛЯ: discover-агенты Workflow поймали транзиторный rate-limit ("Server is temporarily limiting requests, not your usage limit") → реальный краулинг не отработал, synth выдал знаниевый список из памяти; пришлось верифицировать самому курлом с сервера. Отсеяно: CB Insights (403 бот-блок), ForkLog AI (0 items). ВАЖНО про telegram: t.me заблокирован С СЕРВЕРА (curl=000), проверять публичность telegram-каналов с сервера НЕЛЬЗЯ — прод тянет их через Telethon+xray; верификацию делал синт-агент со своего box. Новые telegram надо сверить через ~сутки (есть ли посты).

**Discovery-батч 2 (2026-06-28, commit 924af98): +35 источников.** ГРАБЛЯ ИНФРЫ: фоновый Workflow (background) НЕ выживает между ходами если машина уходит в СОН — процесс подвисает, завершения нет (зависал дважды на ~2.3ч; диагностика — возраст новейшего файла в subagents/workflows/<runId>/ через PowerShell Get-ChildItem; «не двигается → мёртв»). TaskStop + resume помогает только пока машина не спит. РЕШЕНИЕ: для надёжности гонять разведку ФОРГРАУНД-агентами (Agent без run_in_background) — они отрабатывают синхронно ВНУТРИ активного хода, сон не мешает. 3 форграунд-агента (RU CX/UX, RU авто/финтех, EN фронтир-лаборатории+хвост) нашли ~50, сервер-курл оставил 35: 16 rss (Mistral/Interconnects/Eugene Yan/Hamel/Latent Space/Algorithmic Bridge/Intercom/Ветров/Noema/Aeon/Asterisk/Robot Report/IEEE Robotics/Sifted/bosfera/Frank Media), 9 web (Anthropic news/research/engineering, Meta AI, Cohere — фронтир-лаборатории БЕЗ RSS, отданы source_type=web + parse.full_content; Contentsquare/uxfeedback/Works in Progress/PLUSworld), 10 telegram (UX Horn/Поясни за UX/Королёв/cx_lab + Frank Media/Финтехно/За рулём/EV forum/Автопоток/БПЛА). Отсеяны бот-блоком/000: CMSWire, CX Network, Finextra, Fintech Times, Allen AI, Stanford HAI. В ЗАПАСЕ (проверены агентами, не добавлены чтобы не перегрузить Telethon): @fm_invest @plusjournal @bosferanews @rucars @abwby @transportandlogistic @transportir @fintechassociation @uxmarafon @uxwork @slashdesigner @pdigest. **Батч 3 (commit dca6bb3): +11 RU AI/science long-tail** — чистый форграунд-агент (после того как 4-й агент из батча 2 завис в retry-loop на падающем WebFetch — урок: давать агенту инструкцию НЕ ретраить упавший fetch, max ~25-30 tool-вызовов). Системный Блокъ (rss sysblok.ru/feed) + 10 авторских RU AI telegram (ai_newz/Санакоев ex-Meta, abstractDL, boris_again, cryptovalerii/Бабушкин, techsparks/Себрант, llm_under_hood, cgevent/Цыпцын, addmeto/Бакунов, hiaimedia, aihappens). ИТОГО enabled источников: 209, из них telegram 53. ⚠️ ВНИМАНИЕ: 53 telegram-канала на Telethon-аккаунтах — следить за FloodWait; если упрётся — распределить по tg_account_idx или проредить. web-источники (Anthropic и пр.) идут через crawl4ai с дефолтным извлечением — проверить качество парсинга. Связано: [[ops_running_tests]], [[ops_code_deploy_needs_image_rebuild]].

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

sources.yml частичное зеркало (~69 из ~141), bootstrap UPSERT no-delete, docker cp+bootstrap без пересборки; host-curl arXiv ненадёжен
