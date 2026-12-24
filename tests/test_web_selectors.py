"""Проверка всех CSS-селекторов в том же окружении, где работает ingest."""
from pathlib import Path
import unittest

from bs4 import BeautifulSoup
import soupsieve
import yaml


class WebSelectorsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        config = Path(__file__).resolve().parents[1] / "config" / "sources.yml"
        sources = yaml.safe_load(config.read_text(encoding="utf-8"))["sources"]
        cls.parsers = {
            source["id"]: (source.get("extra") or {}).get("parse") or {}
            for source in sources if source["source_type"] == "web"
        }

    def test_selectors_compile(self):
        for source_id, parser in self.parsers.items():
            for key, selector in parser.items():
                if key.endswith("_selector") and selector:
                    with self.subTest(source_id=source_id, field=key):
                        soupsieve.compile(selector)

    def test_ai2_card_requires_a_paper_link_in_the_heading(self):
        parser = self.parsers["ai_research_web_ai2_papers"]
        page = BeautifulSoup("""
            <main>
              <div><h2><a href="https://www.semanticscholar.org/paper/1">Paper</a></h2></div>
              <div><h2>Other</h2><a href="https://www.semanticscholar.org/paper/2">Link</a></div>
            </main>
        """, "lxml")
        cards = page.select(parser["listing_selector"])
        self.assertEqual(len(cards), 1)
        self.assertEqual(cards[0].select_one(parser["link_selector"]).get_text(), "Paper")


if __name__ == "__main__":
    unittest.main()
