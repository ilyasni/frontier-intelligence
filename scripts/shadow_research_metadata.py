"""Fetch arXiv metadata for a frozen shadow snapshot; never fetch article text.

Usage: python scripts/shadow_research_metadata.py INPUT_METRICS_JSON OUTPUT_JSON
The official Atom API provides first-submission ``published`` independently of
the ``updated`` date of a later version. Successful entries are cached atomically.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from worker.services.research_identity import canonical_research_work  # noqa: E402


ATOM = "{http://www.w3.org/2005/Atom}"
API = "https://export.arxiv.org/api/query"
USER_AGENT = "frontier-research-shadow/1.0 (read-only arXiv metadata)"


def _atomic_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False, indent=2, sort_keys=True)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(path)


def _work_posts(path: Path) -> dict[str, dict]:
    snapshot = json.loads(path.read_text(encoding="utf-8"))
    result: dict[str, dict] = {}
    for post in snapshot["posts"]:
        url = post.get("url", "")
        work = canonical_research_work(url)
        if work:
            row = result.setdefault(work, {"post_ids": [], "source_urls": []})
            row["post_ids"].append(post["post_id"])
            if url not in row["source_urls"]:
                row["source_urls"].append(url)
    for row in result.values():
        row["post_ids"].sort()
        row["source_urls"].sort()
    return result


def _fetch(ids: list[str]) -> tuple[dict[str, dict], str]:
    query = urllib.parse.urlencode({"id_list": ",".join(ids), "max_results": len(ids)})
    url = API + "?" + query
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=30) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        body = response.read(2_000_001)
        if len(body) > 2_000_000:
            raise ValueError("metadata_response_too_large")
    feed = ET.fromstring(body)
    found: dict[str, dict] = {}
    fetched_at = datetime.now(timezone.utc).isoformat()
    for entry in feed.findall(ATOM + "entry"):
        entry_url = (entry.findtext(ATOM + "id") or "").strip()
        work = canonical_research_work(entry_url)
        if not work or work[6:] not in ids:
            continue
        title = " ".join((entry.findtext(ATOM + "title") or "").split())
        published = (entry.findtext(ATOM + "published") or "").strip()
        updated = (entry.findtext(ATOM + "updated") or "").strip()
        authors = [(node.findtext(ATOM + "name") or "").strip()
                   for node in entry.findall(ATOM + "author")]
        if not title or not published or not updated or not authors or any(not a for a in authors):
            continue
        found[work] = {"arxiv_url": entry_url, "title": title,
                       "original_published_at": published, "updated_at": updated,
                       "authors": authors, "fetched_at": fetched_at,
                       "api_url": url}
    return found, url


def collect(input_path: Path, output_path: Path, *, batch_size: int = 20) -> dict:
    if not 1 <= batch_size <= 50:
        raise ValueError("batch_size must be 1..50")
    wanted = _work_posts(input_path)
    cache = json.loads(output_path.read_text(encoding="utf-8")) if output_path.exists() else {}
    cached_works = cache.get("works", {})
    result = {"schema": "arxiv-shadow-metadata-v1", "input": str(input_path),
              "api": API, "works": {}, "errors": {}}
    for work, source in sorted(wanted.items()):
        cached = cached_works.get(work)
        if isinstance(cached, dict) and cached.get("authors") and cached.get("original_published_at"):
            result["works"][work] = {**cached, **source}
    pending = sorted(set(wanted) - set(result["works"]))
    last_request = None
    for start in range(0, len(pending), batch_size):
        if last_request is not None:
            time.sleep(max(0.0, 3.0 - (time.monotonic() - last_request)))
        batch = pending[start:start + batch_size]
        ids = [work[6:] for work in batch]
        last_request = time.monotonic()
        try:
            fetched, url = _fetch(ids)
            for work in batch:
                if work in fetched:
                    result["works"][work] = {**fetched[work], **wanted[work]}
                else:
                    result["errors"][work] = {"code": "metadata_missing_from_response", "api_url": url}
        except (urllib.error.URLError, TimeoutError, ValueError, ET.ParseError, RuntimeError) as exc:
            for work in batch:
                result["errors"][work] = {"code": "metadata_request_failed",
                                          "detail": f"{type(exc).__name__}: {exc}"}
        _atomic_json(output_path, result)
        print(f"cached {len(result['works'])}/{len(wanted)} works; errors {len(result['errors'])}")
    if not pending:
        _atomic_json(output_path, result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--batch-size", type=int, default=20)
    args = parser.parse_args()
    collect(args.input, args.output, batch_size=args.batch_size)
