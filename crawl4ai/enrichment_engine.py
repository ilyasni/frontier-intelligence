"""Crawl4AI enrichment engine — HTTP crawling with BS4, OG extraction, Redis cache, S3 storage."""
import asyncio
from contextlib import asynccontextmanager
import re
import gzip
import hashlib
import json
import time
from datetime import datetime, timezone
from typing import Any, Optional
from urllib.parse import urlparse

import aiohttp
from bs4 import BeautifulSoup
from playwright.async_api import Browser, BrowserContext, Error as PlaywrightError, Page, async_playwright

import structlog
from shared.metrics import (
    note_crawl_outcome,
    note_crawl_session_recreate,
    note_rate_limit_event,
)
from shared.crawl_routing import (
    DEAD_ROUTE_SET,
    DEAD_ROUTE_TTL,
    host_of,
    is_browser_host,
)
from shared.s3 import make_s3_client


_ARTICLE_BODY_CLASS_RE = re.compile(
    r"(article__body|article-body|articleBody|post-content|post__content|entry-content|"
    r"js-mediator-article|b-article|content__article)",
    re.I,
)

# «## Комментарии(1)», «## Comments», «### комментарии» — граница конца статьи.
_COMMENTS_HEADING_RE = re.compile(r"^#{2,4}\s*(комментари|comments?)", re.I)


def _is_shell_page(title: str, markdown: str) -> bool:
    """Стена «Ваш браузер устарел» ВКонтакте, отданная с кодом 200.

    Ремень к подтяжкам `is_shell_host`: редирект может привести на VK и с
    другого хоста. Конъюнкция двух фраз обязательна — одиночное «ВКонтакте»
    встречается в настоящих статьях о платформе. Замер по 107k краулов:
    точный заголовок или пара фраз метят все 471 сохранённую стену и ни одной
    статьи.
    """
    if title.strip() == "ВКонтакте | ВКонтакте":
        return True
    return "Ваш браузер устарел" in markdown and "Обновите свой браузер" in markdown


def _is_block_page(title: str, html: str) -> bool:
    """Страница блокировки Cloudflare (ошибка 1020), отданная с кодом 200.

    Разбор 23.08.2026: 3 466 краулов сохранились как успешные, хотя вместо статьи
    приехало «Sorry, you have been blocked». Их текст прошёл извлечение сущностей,
    и восемь понятий этой заглушки (Cloudflare, Cloudflare Ray ID, security service,
    online attacks, malformed data, SQL command, IP address, medium.com) стали
    сильнейшими рёбрами графа ко-встречаемости.

    Проверка намеренно ТРЕБУЕТ ОБА маркера. Одного слова «Cloudflare» мало:
    в корпусе 176 настоящих статей про саму компанию (увольнения, спор с Max),
    и они обязаны проходить. Замер по 107 153 краулам: строк, где есть
    «Cloudflare Ray ID», но нет «you have been blocked», — ноль; обратных — тоже
    ноль. То есть конъюнкция не теряет ни одной заглушки и не задевает ни одной
    статьи.
    """
    if title.strip() == "Attention Required! | Cloudflare":
        return True
    lowered = html.lower()
    return "cloudflare ray id" in lowered and "you have been blocked" in lowered


def _http_reason(status: int, *, browser: bool = False) -> str:
    """Код ответа → метка `reason` с ограниченной кардинальностью.

    Поимённо выделены только те коды, по которым принимают разные решения:
    404 — «ссылка мертва», лечиться не может; 5xx — «сервер лежит», стоит
    ретрая. Всё прочее сливается в один хвост, иначе метка приняла бы вид
    произвольного числа и разнесла кардинальность.

    Про 403 отдельно, потому что первое прочтение было неверным. Замер
    2026-08-05: `medium.com` отдаёт 403 от Cloudflare и напрямую, и через
    прокси, и при любом наборе заголовков — при том, что Substack за тем же
    Cloudflare через тот же прокси отвечает 200. Значит 403 здесь — бот-защита
    конкретного сайта, а НЕ следствие нашего адреса выхода, и прокси его
    не лечит. Для браузерного пути 403 к тому же синтезируется нами самими
    при виде страницы-заглушки «Just a moment».
    """
    prefix = "browser_http" if browser else "http"
    if status in (401, 403, 404, 410, 429):
        return f"{prefix}_{status}"
    if 500 <= status < 600:
        return f"{prefix}_5xx"
    return f"{prefix}_other"

log = structlog.get_logger()

CACHE_TTL = 3600           # 1 hour
MAX_CONCURRENT = 3
MAX_BROWSER_PAGES_PER_CONTEXT = 16
RATE_LIMIT_PER_HOST = 10   # requests/min
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=30, connect=10)
USER_AGENT = "FrontierIntelligence/1.0 (RSS/Web enrichment)"
BROWSER_CLOSE_TIMEOUT = 10  # сек на close/stop одного объекта playwright
# Маршрутизация вынесена в shared/crawl_routing.py — см. пояснение там.


def _make_s3(settings) -> tuple[Optional[Any], Optional[str]]:
    return make_s3_client(settings)


class EnrichmentEngine:
    """HTTP crawler: fetch URL → extract markdown/OG/meta → cache in Redis → store HTML in S3."""

    def __init__(self, redis_client, settings):
        self._redis = redis_client
        self._settings = settings
        self._s3, self._bucket = _make_s3(settings)
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENT)
        self._rate_cache: dict[str, list[float]] = {}
        self._session: Optional[aiohttp.ClientSession] = None
        self._playwright = None
        self._browser: Optional[Browser] = None
        self._browser_context: Optional[BrowserContext] = None
        self._browser_pages = 0

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=REQUEST_TIMEOUT,
            headers={"User-Agent": USER_AGENT},
        )

    async def stop(self):
        if self._session and not self._session.closed:
            await self._session.close()
        if self._browser_context is not None:
            await self._browser_context.close()
            self._browser_context = None
        if self._browser is not None:
            await self._browser.close()
            self._browser = None
        if self._playwright is not None:
            await self._playwright.stop()
            self._playwright = None

    def _page_condition(self):
        if not hasattr(self, "_pages"):
            self._pages = asyncio.Condition()
            self._active_pages = 0
            self._rotate = False
        return self._pages

    async def reset_browser(self) -> None:
        async with self._page_condition():
            if self._active_pages:
                # Последняя работающая вкладка закроется сама. Следующий
                # запрос пересоздаст контекст до открытия новой страницы.
                self._rotate = True
                return
            await self._close_browser()
            self._rotate = False

    async def _close_browser(self) -> None:
        """Выбросить браузер целиком; следующий краул поднимет новый.

        Зовётся, когда URL не уложился в бюджет. Ссылки обнуляются ДО закрытия:
        если close/stop сами повиснут, их бросаем по таймауту, а краулер
        продолжает на свежем браузере. Недозакрытый chromium в таком случае
        остаётся сиротой — это дешевле, чем стоящий стрим.
        """
        context, browser, pw = self._browser_context, self._browser, self._playwright
        self._browser_context = None
        self._browser = None
        self._playwright = None
        self._browser_pages = 0
        for name, obj, method in (
            ("context", context, "close"),
            ("browser", browser, "close"),
            ("playwright", pw, "stop"),
        ):
            if obj is None:
                continue
            try:
                await asyncio.wait_for(getattr(obj, method)(), timeout=BROWSER_CLOSE_TIMEOUT)
            except Exception as exc:
                log.warning("Browser reset step failed", step=name, error=str(exc))
        log.info("Browser reset")

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            note_crawl_session_recreate("crawl4ai", "closed_or_missing")
            await self.start()
        return self._session

    def _normalize_url(self, url: str) -> str:
        # Регистр пути, значения и порядок параметров могут менять документ.
        return urlparse(url)._replace(fragment="").geturl()

    def _url_hash(self, url: str) -> str:
        return hashlib.sha256(self._normalize_url(url).encode()).hexdigest()

    def _host(self, url: str) -> str:
        return urlparse(url).netloc.lower()

    async def _should_use_browser(self, url: str) -> bool:
        """Идти ли к хосту браузером.

        Браузер здесь — не «движок для сложных страниц», а единственный путь
        С ПРОКСИ: обычная aiohttp-сессия ходит напрямую, и к части хостов
        прямой выход мёртв на TLS-рукопожатии. Поэтому маршрут выбирается
        не по типу контента, а по достижимости.
        """
        if is_browser_host(url):
            return True
        try:
            return bool(await self._redis.sismember(DEAD_ROUTE_SET, host_of(url)))
        except Exception:
            return False

    async def _mark_direct_route_dead(self, url: str) -> None:
        """Запомнить, что к этому хосту прямой путь не работает.

        Множество живёт в Redis с TTL: блокировки и маршруты меняются, и
        вечная пометка превратила бы разовый сбой в постоянный обход через
        браузер, который дороже. TTL делает решение самоотменяющимся.
        """
        host = host_of(url)
        if not host:
            return
        try:
            await self._redis.sadd(DEAD_ROUTE_SET, host)
            await self._redis.expire(DEAD_ROUTE_SET, DEAD_ROUTE_TTL)
            log.info("Direct route marked dead", host=host)
        except Exception as exc:
            log.warning("Failed to mark dead route", host=host, error=str(exc))

    async def _cache_get(self, key: str) -> Optional[dict]:
        try:
            data = await self._redis.get(key)
            return json.loads(data) if data else None
        except Exception:
            return None

    async def _cache_set(self, key: str, data: dict):
        try:
            await self._redis.setex(key, CACHE_TTL, json.dumps(data, default=str))
        except Exception as exc:
            log.warning("Crawl cache write failed", error_type=type(exc).__name__)

    async def _check_rate_limit(self, url: str) -> bool:
        host = urlparse(url).netloc
        now = time.time()
        self._rate_cache.setdefault(host, [])
        self._rate_cache[host] = [t for t in self._rate_cache[host] if now - t < 60]
        if len(self._rate_cache[host]) >= RATE_LIMIT_PER_HOST:
            return False
        self._rate_cache[host].append(now)
        return True

    async def _ensure_browser_context(self) -> BrowserContext:
        if self._playwright is None:
            self._playwright = await async_playwright().start()
        if self._browser_context is None:
            self._browser = await self._playwright.chromium.launch(
                headless=True,
                proxy={"server": getattr(self._settings, "crawl_browser_proxy_url", "socks5://xray:10808")},
                args=[
                    "--disable-dev-shm-usage",
                    "--disable-blink-features=AutomationControlled",
                ],
            )
            self._browser_context = await self._browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/135.0.0.0 Safari/537.36"
                ),
                locale="en-US",
                ignore_https_errors=True,
            )
        return self._browser_context

    @asynccontextmanager
    async def _page_slot(self):
        # Один запуск Chromium. Ротация допустима только между группами вкладок.
        condition = self._page_condition()
        async with condition:
            while self._rotate or self._browser_pages >= MAX_BROWSER_PAGES_PER_CONTEXT:
                if self._active_pages:
                    await condition.wait()
                    continue
                await self._close_browser()
                self._rotate = False
                break
            context = await self._ensure_browser_context()
            self._browser_pages += 1
            self._active_pages += 1
        try:
            yield context
        finally:
            async with condition:
                self._active_pages -= 1
                condition.notify_all()

    async def _browser_fetch(self, url: str) -> tuple[int, bytes]:
        async with self._page_slot() as context:
            return await self._fetch_page(context, url)

    async def _fetch_page(self, context: BrowserContext, url: str) -> tuple[int, bytes]:
        page: Optional[Page] = None
        try:
            page = await context.new_page()
            response = await page.goto(url, wait_until="domcontentloaded", timeout=45_000)
            # Статус окончательного HTTP-ответа уже известен. Ожидание
            # рендера нужно только для страниц, которые можно сохранить.
            if response is not None and response.status != 200:
                return response.status, b""
            await page.wait_for_timeout(4_000)
            html = await page.content()
            title = await page.title()
            # Настоящий код ответа, а не выдуманный. До 23.08.2026 здесь стояло
            # безусловное `status = 200`: результат page.goto() отбрасывался, и
            # страница-заглушка приезжала как успешная. Прямая (aiohttp) ветка
            # рядом отсекает всё, кроме 200, — две ветки расходились в политике.
            status = response.status if response is not None else 200
            if "Just a moment" in title or "cf-browser-verification" in html.lower():
                # Челлендж Cloudflare отдаётся с кодом 200 — распознаём по разметке.
                status = 403
            elif _is_block_page(title, html):
                status = 403
            return status, html.encode("utf-8", errors="ignore")
        finally:
            if page is not None:
                # С таймаутом и без проброса: этот finally исполняется и при
                # отмене по бюджету URL (crawl4ai_service.URL_BUDGET_SEC). Голый
                # `await page.close()` на заклинившем рендерере повесил бы саму
                # отмену, и бюджет не спас бы ничего.
                try:
                    await asyncio.wait_for(page.close(), timeout=BROWSER_CLOSE_TIMEOUT)
                except Exception as exc:
                    log.warning("Page close failed", url=url, error=str(exc))

    def _extract_og(self, soup: BeautifulSoup) -> dict:
        og = {}
        for prop, key in [
            ("og:title", "title"), ("og:description", "description"),
            ("og:image", "image"), ("og:url", "url"),
            ("og:type", "type"), ("og:site_name", "site_name"),
        ]:
            tag = soup.find("meta", property=prop)
            if tag and tag.get("content"):
                og[key] = tag["content"]
        # Twitter Card fallback
        for tw, key in [("twitter:title", "title"), ("twitter:description", "description"), ("twitter:image", "image")]:
            if key not in og:
                tag = soup.find("meta", attrs={"name": tw})
                if tag and tag.get("content"):
                    og[key] = tag["content"]
        return og

    def _extract_meta(self, soup: BeautifulSoup, content: str) -> dict:
        title = None
        for sel in [lambda s: s.find("meta", property="og:title"),
                    lambda s: s.find("title"),
                    lambda s: s.find("h1")]:
            el = sel(soup)
            if el:
                title = el.get("content") or el.get_text(strip=True)
                if title:
                    break

        desc = None
        for sel in [lambda s: s.find("meta", property="og:description"),
                    lambda s: s.find("meta", attrs={"name": "description"})]:
            el = sel(soup)
            if el and el.get("content"):
                desc = el["content"]
                break
        if not desc:
            p = soup.find("p")
            if p:
                text = p.get_text(strip=True)
                if len(text) > 50:
                    desc = text[:300]

        # Simple language detection
        lang = "ru" if any(ord(c) > 127 for c in content[:200]) else "en"
        return {"title": title, "description": desc, "lang": lang}

    def _select_article_root(self, soup: BeautifulSoup):
        """Контейнер самой статьи — или весь документ, если разметка его не выделяет.

        До 24.08.2026 разбор шёл по всему документу: снимались script/style/nav/
        header/footer/aside, а дальше брались ВСЕ заголовки и абзацы подряд.
        Блок «читайте также» у ixbt лежит в обычных div, а не в aside, поэтому
        в текст статьи подмешивались куски ЧУЖИХ статей. В графе ко-встречаемости
        это дало пары вроде «Infinix GT 50 Pro — Ryzen 9 9950X3D2» весом 1617:
        товары, которые рядом не упоминались нигде, кроме врезки на странице.

        Порядок кандидатов — от самого надёжного признака к самому общему.
        Возврат к целому документу оставлен намеренно: на сайтах без семантической
        разметки поведение остаётся прежним, то есть правка не может обнулить
        извлечение там, где оно работало.
        """
        for finder in (
            lambda: soup.find("article"),
            lambda: soup.find(attrs={"itemprop": "articleBody"}),
            lambda: soup.find("main"),
            lambda: soup.find(class_=_ARTICLE_BODY_CLASS_RE),
        ):
            node = finder()
            if node is not None and node.get_text(strip=True):
                return node
        return soup

    def _to_markdown(self, soup: BeautifulSoup) -> str:
        """Convert main content to simple markdown."""
        # Remove scripts, styles, nav
        for tag in soup(["script", "style", "nav", "header", "footer", "aside"]):
            tag.decompose()
        root = self._select_article_root(soup)
        lines = []
        for el in root.find_all(["h1", "h2", "h3", "h4", "p", "li", "blockquote"]):
            text = el.get_text(strip=True)
            if not text:
                continue
            tag = el.name
            if tag == "h1":
                lines.append(f"# {text}")
            elif tag == "h2":
                lines.append(f"## {text}")
            elif tag == "h3":
                lines.append(f"### {text}")
            elif tag == "h4":
                lines.append(f"#### {text}")
            elif tag == "li":
                lines.append(f"- {text}")
            elif tag == "blockquote":
                lines.append(f"> {text}")
            else:
                lines.append(text)

        # Хвост после заголовка комментариев — это уже не статья: у ixbt следом
        # идёт лента «читайте также», и её текст попадал в те же 2000 символов
        # md_excerpt, что и статья. Режем по границе, если она нашлась.
        for i, line in enumerate(lines):
            if _COMMENTS_HEADING_RE.match(line):
                lines = lines[:i]
                break
        return "\n\n".join(lines)

    async def _upload_to_s3(self, workspace_id: str, url_hash: str,
                             content_bytes: bytes, suffix: str, content_type: str) -> Optional[str]:
        if not self._s3:
            return None
        key = f"crawl/{workspace_id}/{url_hash}{suffix}.gz"
        try:
            compressed = gzip.compress(content_bytes)
            await asyncio.to_thread(
                self._s3.put_object,
                Bucket=self._bucket, Key=key, Body=compressed,
                ContentType=content_type, ContentEncoding="gzip",
            )
            return key
        except Exception as exc:
            log.warning("S3 upload failed", key=key, error=str(exc))
            return None

    async def enrich_url(self, url: str, workspace_id: str, post_id: str) -> Optional[dict]:
        """Crawl a URL and return enrichment data dict. Returns None if skipped.

        Каждый выход из этой функции отмечается в frontier_crawl_outcomes_total.
        Возвращаемый тип не меняли сознательно: одиннадцать точек выхода и один
        вызывающий, который трактует None как «нечего добавить», — переход на
        типизированный результат тронул бы всю цепочку ради того же самого, что
        даёт счётчик. Наблюдаемость появляется, поведение остаётся прежним.
        """
        async with self._semaphore:
            url_hash = self._url_hash(url)
            # Результат содержит ссылки на S3-объекты конкретного workspace.
            namespace = f"crawl4ai:v2:{workspace_id}"
            cache_key = f"{namespace}:enrichment:{url_hash}"

            cached = await self._cache_get(cache_key)
            if cached:
                note_crawl_outcome("url_cache_hit", outcome="saved")
                return cached
            if not await self._check_rate_limit(url):
                log.info("Rate limited", url=url)
                note_crawl_outcome("rate_limited")
                return None

            # Conditional request headers
            headers = {}
            etag = await self._redis.get(f"{namespace}:etag:{url_hash}")
            lm = await self._redis.get(f"{namespace}:lm:{url_hash}")
            if etag:
                headers["If-None-Match"] = etag
            if lm:
                headers["If-Modified-Since"] = lm

            try:
                content_bytes = b""
                content = ""
                etag_value = None
                lm_value = None

                if await self._should_use_browser(url):
                    status, content_bytes = await self._browser_fetch(url)
                    if status != 200:
                        log.info("Browser HTTP error", url=url, status=status)
                        note_crawl_outcome(_http_reason(status, browser=True))
                        return None
                    content = content_bytes.decode("utf-8", errors="ignore")
                else:
                    session = await self._ensure_session()
                    async with session.get(url, headers=headers) as resp:
                        if resp.status == 304:
                            # Not Modified: контент не изменился с прошлого раза.
                            # Это успех, а не отказ — условный запрос сэкономил
                            # и трафик, и разбор. Ветку я сам пропустил при
                            # инструментировании, нашёл тест по AST.
                            note_crawl_outcome("http_304_not_modified", outcome="saved")
                            return await self._cache_get(cache_key)
                        if resp.status == 429:
                            note_rate_limit_event("crawl4ai", "http_origin", "fetch")
                            note_crawl_outcome("http_429")
                            retry_after = int(resp.headers.get("Retry-After", 60))
                            await asyncio.sleep(min(retry_after, 120))
                            return None
                        if resp.status != 200:
                            log.info("HTTP error", url=url, status=resp.status)
                            note_crawl_outcome(_http_reason(resp.status))
                            return None

                        content_bytes = await resp.read()
                        content = content_bytes.decode("utf-8", errors="ignore")
                        etag_value = resp.headers.get("ETag")
                        lm_value = resp.headers.get("Last-Modified")

                content_sha = hashlib.sha256(content_bytes).hexdigest()

                # Check content hash cache
                content_cache_key = f"{namespace}:content:{content_sha}"
                by_content = await self._cache_get(content_cache_key)
                if by_content:
                    by_content = {**by_content, "url": url, "url_hash": url_hash}
                    await self._cache_set(cache_key, by_content)
                    note_crawl_outcome("content_cache_hit", outcome="saved")
                    return by_content

                soup = BeautifulSoup(content, "lxml")
                og = self._extract_og(soup)
                meta = self._extract_meta(soup, content)
                markdown = self._to_markdown(soup)
                if _is_shell_page(meta.get("title") or "", markdown):
                    log.info("Shell page detected", url=url)
                    note_crawl_outcome("shell_page")
                    return None
                word_count = len(content.split())

                # S3 storage (non-blocking, errors are soft)
                html_s3_key = await self._upload_to_s3(
                    workspace_id, url_hash, content_bytes, ".html", "text/html"
                )
                md_s3_key = await self._upload_to_s3(
                    workspace_id, url_hash, markdown.encode(), ".md", "text/markdown"
                )

                # Cache HTTP headers for direct fetches
                if etag_value:
                    await self._redis.setex(f"{namespace}:etag:{url_hash}", CACHE_TTL, etag_value)
                if lm_value:
                    await self._redis.setex(f"{namespace}:lm:{url_hash}", CACHE_TTL, lm_value)

                result = {
                    "url": url,
                    "url_hash": url_hash,
                    "content_sha256": content_sha,
                    "title": meta["title"] or og.get("title"),
                    "description": meta["description"] or og.get("description"),
                    "lang": meta["lang"],
                    "word_count": word_count,
                    "md_excerpt": markdown[:2000],
                    "og": og,
                    "html_s3_key": html_s3_key,
                    "md_s3_key": md_s3_key,
                    "crawled_at": datetime.now(timezone.utc).isoformat(),
                    "status": "success",
                }
                await self._cache_set(cache_key, result)
                await self._cache_set(content_cache_key, result)
                note_crawl_outcome("ok", outcome="saved")
                return result

            except asyncio.TimeoutError:
                # Помечаем хост, чтобы СЛЕДУЮЩИЙ краул к нему пошёл браузерным
                # путём — у браузера есть прокси, а у этой сессии нет. До
                # 2026-08-05 неуспех был тупиком: хост, чей прямой выход мёртв
                # на TLS-рукопожатии, отваливался по таймауту каждый раз заново
                # (399 таймаутов в сутки). Замер на реально отказавших ссылках:
                # 7 из 30 оживают сменой маршрута.
                await self._mark_direct_route_dead(url)
                log.warning("Timeout", url=url)
                note_crawl_outcome("timeout")
                return None
            except aiohttp.ClientError as exc:
                await self._mark_direct_route_dead(url)
                log.warning("HTTP client error", url=url, error=str(exc))
                note_crawl_outcome("client_error")
                return None
            except PlaywrightError as exc:
                log.warning("Browser crawl error", url=url, error=str(exc))
                note_crawl_outcome("browser_error")
                return None
            except Exception as exc:
                log.warning("Crawl error", url=url, error=str(exc))
                note_crawl_outcome("unexpected_error")
                return None
