---
name: project_admin_rewrite
description: "Переписывание admin-фронта на Vue 3 (CDN, без сборки) начато 2026-07-03; фундамент+Sources+cookie-auth готовы"
metadata: 
  node_type: memory
  type: project
  originSessionId: 3d73cc39-ac15-4f99-9499-35655c3589a3
---

Полный рефакторинг админки frontier-intelligence (согласован 2026-07-03: старый фронт — 1 файл index.html на 3527 строк, vanilla, alert/prompt/confirm, XSS-дыры, плохой UX).

**Стек (решение владельца):** Vue 3 через CDN, БЕЗ сборки. Библиотеки завендорены локально в `admin/frontend/vendor/` (vue.global.prod.js, vue-router.global.prod.js, cytoscape.min.js) — админка не зависит от интернета в рантайме. FastAPI отдаёт статику (`/static` → admin/frontend/). Hash-роутинг (createWebHashHistory).

**Структура:** admin/frontend/index.html (шелл), css/tokens.css+app.css (дизайн-система, CSS-переменные), js/{api,format,ui,store,auth,app}.js, js/components/ (AppLayout, UiModal, UiToast, ConfirmDialog, StateBlock, UiBadge, JsonView, WorkspaceSelect), js/views/ (LoginView, SourcesView, Placeholder). Старый фронт сохранён как admin/frontend-legacy.html (справочник для переноса остальных экранов).

**DEV-workflow:** compose монтирует `./admin/frontend:/app/admin/frontend:ro` → правки фронта применяются МГНОВЕННО (sync файла → live, без пересборки). НО backend (admin/backend/*.py, вкл. main.py) запечён в образ → требует пересборки admin (server-build-stack.sh admin) + recreate. Admin startup lifespan ~12с (стартовые джобы) — curl с --retry попадает в reset, ждать дольше.

**Auth ИЗМЕНЁН: Basic → cookie-session** (Basic несовместим с SPA — браузер челленджит XHR и подвешивает fetch). Теперь: статика фронта ПУБЛИЧНА, /api/* под auth; 401 отдаётся JSON БЕЗ WWW-Authenticate (нет native-диалога). Форма входа (LoginView), cookie `fadmin_session` (HMAC на ADMIN_PASSWORD, TTL 7д). Basic ТОЖЕ принимается (для curl -u). Логин admin / пароль в .env ADMIN_PASSWORD. Обновляет [[project_audit_2026_07_03]] (там был Basic).

**Сделано и задеплоено:** фундамент (дизайн-система, роутинг, модалки/тосты/таблицы вместо alert/prompt, единый api-слой, экранирование через Vue-шаблоны = XSS закрыт), cookie-auth, экран **Sources** (формы вместо prompt для vision/telegram-handle, confirm-модалка вместо confirm(), фильтры). Скриншотами подтверждено: рендерится (Dashboard, Sources-шелл, фильтры, loading). git ea95008, origin/main.

**ВСЕ экраны портированы (2026-07-04, 6 параллельных субагентов, git 595a977):** Dashboard, Pipeline, Sources, Posts, Albums, Media, Clusters (табы semantic/trends/emerging/missing/runs), Search (frontier/balanced), Graph (cytoscape, завендорен), Workspaces (CRUD), Settings (4 таба: Runtime&routing / Провайдеры&FinOps / Xray / Система; под-компоненты в js/components/settings/). Роуты в app.js — ЛЕНИВЫЕ (`() => import()`), ошибка в одном экране не роняет всё. Все syntax-check + пути импортов проверены. НЕ прокликаны в браузере (автоматизация claude-in-chrome в этом окружении нерабочая: отскакивает с навигации, виснет на ответах >~0.5с/крупных). Возможные точки правки (флагнули агенты): Pipeline run-semantic-clusters шлёт workspace_id через query, остальные — body; Search шлёт days/region (не legacy days_back/source_region) — если действие не сработает, сверить контракт с бэком.

**FOLLOW-UP / проблемы:**
- **`/api/sources` оптимизирован 3.8с→0.9с** (d1a7784): виновник был не размер, а 141 коррелированный post_metrics-LATERAL (пересканирование постов на источник) → заменён одним GROUP BY CTE. Также no-cache-заголовки на статику фронта (против «белого экрана» от кэша). Дальше до ~instant — кэшировать метрики через refresh-source-scores job (persist в колонку), тогда список читает готовое (~60мс).
- **Автоматизированный браузер (claude-in-chrome) НЕ тянет 3.8с-запрос** (CDP-перехват висит) → screenshot/evaluate падают на `document_idle` при висящем /api/sources. Быстрые запросы ок. Проверять тяжёлые экраны в реальном браузере, не через автоматизацию.
- Бэкенд-несогласованности (404 vs {}, legacy llm-routing vs policy v2) — по желанию причесать при портировании Settings.
- **Граф чинён 2026-07-04 (2 бага):** (1) `buildGraph` вызывался пока `loading=true`, а `StateBlock` рендерит слот только при `loading=false` (`v-if="loading"`…`<slot v-else>`) → `this.$refs.canvas`=undefined → cytoscape строил в пустоту (пустое полотно, без ошибок). ФИКС: контейнер графа ВСЕГДА смонтирован, состояния — оверлеем поверх (не подменой слота), `loading=false` до `buildGraph`. **ГОТЧА для всех view с canvas/chart/cytoscape: ref нельзя держать внутри слота StateBlock.** (2) classic `cose` с `animate:false` крутит все итерации СИНХРОННО и блокирует поток (~100 узлов = фриз; Context7 подтвердил discrete=sync). ФИКС: адаптивно — >60 узлов `animate:true` (async, не блокирует) + `numIter:180`, иначе sync 1000. Проверено вживую chrome-devtools-mcp (чистый Chrome): дефолт 50 узлов рендерится мгновенно.
