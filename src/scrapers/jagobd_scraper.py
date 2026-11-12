from __future__ import annotations

from typing import Dict

from .m3u_scraper import M3USourceScraper


class JagoBDScraper(M3USourceScraper):
    def __init__(self, config: Dict):
        super().__init__("jagobd", config)

    # TODO: replace with real token/channel endpoint extraction when mapped.
