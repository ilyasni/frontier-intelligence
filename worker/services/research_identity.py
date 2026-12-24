"""Offline research-work identity for the shadow pipeline.

``documents`` may carry complete ``authors`` lists from a trusted metadata source
(for example, the arXiv Atom API). Article text and different paper IDs alone do
not establish independent teams. This module performs no network or DB writes.
"""

from __future__ import annotations

import re
from collections import defaultdict
from urllib.parse import unquote, urlsplit


_ARXIV_ID = re.compile(r"^(?:\d{4}\.\d{4,5}|[a-z][a-z.-]+/\d{7})(?:v\d+)?$", re.I)
_VERSION = re.compile(r"v\d+$", re.I)


def canonical_research_work(url: str) -> str | None:
    """Map arXiv abs/pdf/html URLs and all versions to one work ID."""
    if not isinstance(url, str):
        return None
    try:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").casefold()
    except ValueError:
        return None
    if parsed.scheme not in {"http", "https"} or host not in {"arxiv.org", "www.arxiv.org", "export.arxiv.org"}:
        return None
    path = unquote(parsed.path).strip("/")
    prefix, sep, identifier = path.partition("/")
    if not sep or prefix not in {"abs", "pdf", "html"}:
        return None
    if identifier.endswith(".pdf"):
        identifier = identifier[:-4]
    if not _ARXIV_ID.fullmatch(identifier):
        return None
    return "arxiv:" + _VERSION.sub("", identifier).casefold()


def _author_key(name: str) -> str:
    return " ".join(name.casefold().split())


def assess_research_independence(evidence: list[dict], documents: list[dict], *, known_groups=None) -> dict:
    """Count research works and author-connected teams, failing closed on gaps.

    Evidence entries refer to ``doc_id`` and optionally have ``url``. Documents
    have ``id``/``url`` and optional ``title``, ``published_at``, and complete
    ``authors`` (list of names). Empty or absent authors mean unknown. A shared
    normalized author links works transitively into one dependent group.
    """
    by_id = {doc.get("id"): doc for doc in documents if isinstance(doc, dict) and doc.get("id")}
    works: dict[str, dict] = {}
    unresolved = []
    for item in evidence:
        if not isinstance(item, dict):
            unresolved.append(None)
            continue
        doc_id = item.get("doc_id")
        doc = by_id.get(doc_id, {})
        url = item.get("url") or doc.get("url")
        work_id = canonical_research_work(url)
        if not work_id or (doc.get("url") and canonical_research_work(doc["url"]) != work_id):
            unresolved.append(doc_id)
            continue
        row = works.setdefault(work_id, {"id": work_id, "document_ids": set(), "authors": set(),
                                          "has_authors": False, "title": None, "published_at": None})
        row["document_ids"].add(doc_id)
        if doc.get("title") and not row["title"]:
            row["title"] = doc["title"]
        if doc.get("published_at") and not row["published_at"]:
            row["published_at"] = doc["published_at"]
        authors = doc.get("authors")
        if isinstance(authors, list) and authors and all(isinstance(a, str) and a.strip() for a in authors):
            row["authors"].update(_author_key(a) for a in authors)
            row["has_authors"] = True

    # An arXiv work may appear in multiple delivery documents. Any valid author
    # list can identify it; union conflicting lists to avoid false separation.
    known = {key: row for key, row in works.items() if row["has_authors"]}
    parent = {key: key for key in known}

    def root(key: str) -> str:
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    by_author: dict[str, str] = {}
    for key, row in sorted(known.items()):
        for author in sorted(row["authors"]):
            if author in by_author:
                parent[root(key)] = root(by_author[author])
            else:
                by_author[author] = key

    groups: dict[str, list[str]] = defaultdict(list)
    # Известная связь авторов остаётся после исключения промежуточной работы.
    # Сама исключённая работа не попадает в works, голоса или даты.
    for group in known_groups or []:
        retained=sorted(set(group)&set(known))
        for key in retained[1:]:
            parent[root(key)]=root(retained[0])
    for key in known:
        groups[root(key)].append(key)
    independent_groups = sorted((sorted(ids) for ids in groups.values()), key=lambda ids: ids[0])
    unknown_authors = sorted(set(works) - set(known))
    if unresolved:
        status, reason = "unknown", "work_identity_unknown"
    elif unknown_authors:
        status, reason = "unknown", "authors_missing"
    elif len(works) < 2:
        status, reason = "insufficient", "distinct_research_works_missing"
    elif len(independent_groups) < 2:
        status, reason = "insufficient", "shared_authors"
    else:
        status, reason = "independent", "independent_author_groups"
    return {"status": status, "reason": reason, "work_count": len(works),
            "independent_group_count": len(independent_groups),
            "independent_groups": independent_groups, "unknown_author_works": unknown_authors,
            "unresolved_document_ids": unresolved,
            "works": [{"id": key, "document_ids": sorted(row["document_ids"]),
                       "authors": sorted(row["authors"]), "title": row["title"],
                       "published_at": row["published_at"]} for key, row in sorted(works.items())]}
