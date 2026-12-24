"""Контракт ограниченного пилота дизайн-источников в sources.yml."""

from collections import Counter
from pathlib import Path

import pytest
import yaml

from shared.source_definitions import validate_source_payload

pytestmark = pytest.mark.unit

SOURCES_FILE = Path(__file__).resolve().parents[1] / "config" / "sources.yml"
PILOT_FEEDS = {
    "design_rss_builtformars_case_studies": "https://builtformars.com/case-studies/feed.xml",
    "design_rss_figma_blog": "https://www.figma.com/blog/feed/atom.xml",
    "design_rss_webdesignerdepot": "https://webdesignerdepot.com/feed/",
    "design_rss_figmalion": "https://figmalion.com/feed.atom",
    "design_rss_readymag": "https://blog.readymag.com/rss/",
    "design_rss_designpub": "https://designpub.ru/feed",
    "design_rss_w3c_wai": "https://www.w3.org/WAI/feed.xml",
}


def test_design_pilot_is_bounded_and_has_one_feed_per_publisher():
    sources = yaml.safe_load(SOURCES_FILE.read_text(encoding="utf-8"))["sources"]
    by_id = {source["id"]: source for source in sources}
    assert len(by_id) == len(sources)

    for source_id, feed_url in PILOT_FEEDS.items():
        source = by_id[source_id]
        assert source["workspace_id"] == "design"
        assert source["source_type"] == "rss"
        assert source["url"] == feed_url
        assert source["is_enabled"] is True
        assert 1 <= source["extra"]["fetch"]["max_items_per_run"] <= 20
        source_type, normalized_url, _, normalized_extra = validate_source_payload(
            source["source_type"], source["url"], None, source["extra"]
        )
        assert source_type == "rss"
        assert normalized_url == feed_url
        assert normalized_extra["fetch"]["max_items_per_run"] <= 20

    assert len(set(PILOT_FEEDS.values())) == len(PILOT_FEEDS)
    urls = Counter(source.get("url") for source in sources if source.get("is_enabled", True))
    for feed_url in PILOT_FEEDS.values():
        assert urls[feed_url] == 1

    case_studies = by_id["design_rss_builtformars_case_studies"]
    assert case_studies["extra"]["fetch"]["max_items_per_run"] == 3
    assert case_studies["extra"]["parse"]["full_content"] is True
    assert case_studies["extra"]["parse"]["article_selector"] == (
        '[class*="CaseStudy-module"][class*="stickyMain"]'
    )


def test_baymard_changes_connector_without_losing_source_identity():
    sources = yaml.safe_load(SOURCES_FILE.read_text(encoding="utf-8"))["sources"]
    baymard = [source for source in sources if "baymard" in source["id"]]
    assert len(baymard) == 1
    assert baymard[0]["id"] == "web_baymard_blog"
    assert baymard[0]["source_type"] == "rss"
    assert baymard[0]["url"] == "https://baymard.com/blog/feed.xml"
    assert baymard[0]["is_enabled"] is True
    assert baymard[0]["extra"]["fetch"]["max_items_per_run"] <= 20
