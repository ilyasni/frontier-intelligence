"""Подпись в блоге Hugging Face принадлежит авторам карточки."""
import unittest
from unittest.mock import patch

import httpx

from ingest.sources.rss_source import RSSSource


class BlogBylineTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_authors_and_publishing_account(self):
        url = "https://huggingface.co/blog/team/paper"
        src = RSSSource("hf", "ai_research", {"source_type": "rss",
                        "parse": {"full_content": True, "hf_blog_authors": True}}, redis=None)
        page = """<main><p>Research.</p><div data-target="BlogAuthorsByline"
          data-props='{"authors":[{"author":{"fullname":"A. Lee","name":"alee"}},
                                  {"author":{"name":"bsmith"}}]}'></div></main>"""
        transport = httpx.MockTransport(lambda req: httpx.Response(200, text=page))
        with patch("ingest.sources.base.build_httpx_client",
                   lambda **kwargs: httpx.AsyncClient(transport=transport)):
            item = await src.hydrate_item(await src.normalize_item({"title":"Paper", "link":url}))
        self.assertEqual(item.author, "A. Lee, bsmith")
        self.assertEqual(item.extra["publishing_account"], "team")
