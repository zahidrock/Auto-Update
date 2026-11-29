"""Hindi Radio live audio streams scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class HindiRadioScraper(BaseScraper):
    """Scrapes public online radio streams in Hindi."""

    STREAMS = [
        ("AIR Vividh Bharati", "https://air.pc.cdn.bitgravity.com/air/live/pcr:VividhBharati/playlist.m3u8", "radio"),
        ("AIR FM Gold", "https://air.pc.cdn.bitgravity.com/air/live/pcr:FMGold/playlist.m3u8", "radio"),
        ("AIR FM Rainbow", "https://air.pc.cdn.bitgravity.com/air/live/pcr:FMRainbow/playlist.m3u8", "radio"),
        ("Radio Mirchi Hindi", "https://stream.zeno.fm/fvrx452618uvv", "radio"),
        ("Red FM 93.5", "https://stream.zeno.fm/2w3x73up7zuv", "radio"),
        ("Radio City Hindi", "https://stream.zeno.fm/75nqnswp7zuv", "radio"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Hindi Radio", language="hindi", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, category in self.STREAMS:
            channels.append(Channel(
                name=name,
                url=url,
                language="hindi",
                category=category,
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
