"""Проверяем происхождение статьи из API-каталога с локальными идентификаторами."""
import unittest

from ingest.sources.api_source import APISource


class PaperProvenanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_discovery_and_original(self):
        source = APISource("daily", "ai_research", {
            "source_type": "api", "url": "https://huggingface.co/api/daily_papers",
            "parse": {"discovery_url": "https://huggingface.co/papers",
                      "field_map": {"id": "paper.id", "url_template": "https://huggingface.co/papers/{id}",
                                    "linked_url_template": "https://arxiv.org/abs/{id}",
                                    "linked_urls": "paper.githubRepo"}},
        }, redis=None)
        item = await source.normalize_item({"paper": {"id": "1234.56789", "githubRepo": "https://github.com/org/repo"},
                                            "title": "Paper", "summary": "Abstract"})
        self.assertEqual(item.url, "https://huggingface.co/papers/1234.56789")
        self.assertEqual(item.extra["discovery_url"], "https://huggingface.co/papers")
        self.assertEqual(item.extra["reference_links"], ["https://arxiv.org/abs/1234.56789", "https://github.com/org/repo"])
