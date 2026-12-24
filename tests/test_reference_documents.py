"""Проверка версий справочных документов через штатный web-коннектор."""
import unittest
from unittest.mock import patch

import httpx

from ingest.sources.web_source import WebSource


class ReferenceDocumentTests(unittest.IsolatedAsyncioTestCase):
    async def test_repeat_and_revision(self):
        url = "https://example.org/guide"
        src = WebSource("guide", "ai_research", {
            "source_type": "web", "url": url,
            "parse": {"reference": {"format": "html", "selector": "article", "title": "Guide"}},
        }, redis=None)
        page = "<article><p>Version one.</p><a href='/paper'>Paper</a></article>"

        def client(**kwargs):
            transport = httpx.MockTransport(lambda req: httpx.Response(200, text=page))
            return httpx.AsyncClient(transport=transport)

        with patch("ingest.sources.web_source.build_httpx_client", client):
            events = await src.fetch()
            self.assertEqual(len(events), 1)
            event = events[0]
            self.assertIn("Version one.", event.content)
            self.assertEqual(event.url, url)
            self.assertIn("https://example.org/paper", event.extra["reference_links"])
            src._checkpoint = src._checkpoint_updates.copy()
            self.assertEqual(await src.fetch(), [])
            page = "<article><p>Version two.</p></article>"
            updated, = await src.fetch()
            self.assertNotEqual(updated.external_id, event.external_id)
            self.assertEqual(updated.url, event.url)
