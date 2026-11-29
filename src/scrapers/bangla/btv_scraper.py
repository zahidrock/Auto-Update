"""Bangladesh Television (BTV) official streams scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class BTVScraper(BaseScraper):
    """Scrapes BTV, BTV World, BTV Chittagong official feeds."""

    STREAMS = [
        ("BTV National", "https://live.btv.gov.bd/hls/btv.m3u8", "entertainment"),
        ("BTV World", "https://live.btv.gov.bd/hls/btv_world.m3u8", "entertainment"),
        ("BTV Chittagong", "https://live.btv.gov.bd/hls/btv_ctg.m3u8", "entertainment"),
        ("Sangsad Bangladesh Television", "https://live.btv.gov.bd/hls/sangsad.m3u8", "education"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="BTV Official", language="bangla", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, _ in self.STREAMS:
            channels.append(Channel(
                name=name,
                url=url,
                language="bangla",
                category="bd_channels",
                group_title="Bangladeshi TV",
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
