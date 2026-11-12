from __future__ import annotations

from typing import Dict

from .m3u_scraper import M3USourceScraper


class BDIXScraper(M3USourceScraper):
    def __init__(self, config: Dict):
        super().__init__("bdix", config)

    # TODO: replace with real extraction when mapped.
