from __future__ import annotations

from typing import Dict

from .m3u_scraper import M3USourceScraper


class AynaOTTScraper(M3USourceScraper):
    def __init__(self, config: Dict):
        super().__init__("aynaott", config)
