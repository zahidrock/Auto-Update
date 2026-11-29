"""Doordarshan and DD Free Dish public streams scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class DDFreeDishScraper(BaseScraper):
    """Scrapes official public streams of DD channels from Prasar Bharati."""

    STREAMS = [
        ("DD National", "https://ddfree.akamaized.net/hls/live/2034960/ddnational/master.m3u8", "entertainment"),
        ("DD News", "https://ddfree.akamaized.net/hls/live/2034960/ddnews/master.m3u8", "news"),
        ("DD India", "https://ddfree.akamaized.net/hls/live/2034960/ddindia/master.m3u8", "news"),
        ("DD Sports", "https://ddfree.akamaized.net/hls/live/2034960/ddsports/master.m3u8", "sports"),
        ("DD Bharati", "https://ddfree.akamaized.net/hls/live/2034960/ddbharati/master.m3u8", "entertainment"),
        ("DD Kisan", "https://ddfree.akamaized.net/hls/live/2034960/ddkisan/master.m3u8", "education"),
        ("DD Urdu", "https://ddfree.akamaized.net/hls/live/2034960/ddurdu/master.m3u8", "entertainment"),
        ("DD Bangla", "https://ddfree.akamaized.net/hls/live/2034960/ddbangla/master.m3u8", "entertainment"),
        ("DD Retro", "https://ddfree.akamaized.net/hls/live/2034960/ddretro/master.m3u8", "entertainment"),
        ("Sansad TV 1", "https://sansadtv.nic.in/hls/sansad1.m3u8", "education"),
        ("Sansad TV 2", "https://sansadtv.nic.in/hls/sansad2.m3u8", "education"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="DD Free Dish", language="hindi", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, category in self.STREAMS:
            channels.append(Channel(
                name=name,
                url=url,
                language="bangla" if "Bangla" in name else "hindi",
                category=category,
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
