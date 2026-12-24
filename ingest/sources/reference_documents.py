"""Справочные документы и учебные notebooks с проверкой версии содержимого."""
from __future__ import annotations

import asyncio
import fnmatch
import hashlib
import json
import re
from io import BytesIO
from pathlib import PurePosixPath
from urllib.parse import quote, urljoin

from bs4 import BeautifulSoup

from ingest.sources.base import NormalizedSourceItem, http_get_with_retries
from shared.linked_urls import extract_urls_from_plain_text, finalize_linked_urls


def _read_pdf(data):
    from pypdf import PdfReader

    if not data.startswith(b"%PDF-"):
        raise ValueError("Ожидался PDF")
    return "\n\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(data)).pages)


def _read_notebook(data):
    cells = json.loads(data)["cells"]
    return "\n\n".join("".join(cell["source"]) for cell in cells
                       if cell.get("cell_type") in {"markdown", "code"})


async def reference_items(client, source_url, spec, seen):
    """Вернуть новые версии по исходному URL, сохраняя место обнаружения."""
    fmt = spec["format"]
    if fmt == "github_notebooks":
        repo, branch = spec["repository"], spec["branch"]
        response = await http_get_with_retries(
            client, f"https://api.github.com/repos/{repo}/git/trees/{branch}?recursive=1"
        )
        tree = response.json()
        paths = [node for node in tree["tree"] if node["type"] == "blob"
                 and fnmatch.fnmatchcase(node["path"], spec["path_glob"])]
        if tree.get("truncated") or not paths:
            raise ValueError("Неполный или пустой список notebooks")
        result = []
        for node in paths:
            path = quote(node["path"], safe="/")
            url = f"https://github.com/{repo}/blob/{branch}/{path}"
            version_id = f"{url}@{node['sha']}"
            if version_id in seen:
                continue
            raw = f"https://raw.githubusercontent.com/{repo}/{tree['sha']}/{path}"
            response = await http_get_with_retries(client, raw)
            content = _read_notebook(response.content)
            title = PurePosixPath(node["path"]).stem.replace("_", " ")
            result.append(_item(source_url, url, title, content, [], version_id, raw))
        return result

    raw = spec.get("content_url", source_url)
    response = await http_get_with_retries(client, raw)
    links = []
    if fmt == "pdf":
        content = await asyncio.to_thread(_read_pdf, response.content)
    elif fmt == "markdown":
        if "text/html" in response.headers.get("content-type", ""):
            raise ValueError("Вместо Markdown получен HTML")
        content = re.sub(r"<img\b[^>]*>", "", response.text, flags=re.I)
    elif fmt == "html":
        root = BeautifulSoup(response.text, "lxml").select_one(spec["selector"])
        if root is None:
            raise ValueError("Не найден основной текст справочного материала")
        content = root.get_text("\n", strip=True)
        links = [urljoin(str(response.url), a["href"]) for a in root.select("a[href]")]
    else:
        raise ValueError(f"Неизвестный формат документа {fmt}")
    digest = hashlib.sha256((content + "\n" + "\n".join(links)).encode()).hexdigest()
    version_id = f"{source_url}@{digest}"
    if version_id in seen:
        return []
    return [_item(source_url, source_url, spec["title"], content, links, version_id, raw)]


def _item(discovery, url, title, content, links, version_id, fetched_url):
    content = content.strip()
    if not content:
        raise ValueError(f"Пустой текст документа {url}")
    all_links = list(dict.fromkeys(
        link for link in links + extract_urls_from_plain_text(content)
        if link.startswith(("https://", "http://"))
    ))
    return NormalizedSourceItem(
        external_id=version_id, url=url, title=title, content=content, summary=content[:500],
        linked_urls=finalize_linked_urls(all_links),
        extra={"material_type": "reference", "discovery_url": discovery,
               "content_url": fetched_url, "reference_links": all_links},
    )
