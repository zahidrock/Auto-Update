"""Hindi News channels public live stream scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class HindiNewsScraper(BaseScraper):
    """Scrapes official public live streams of major Hindi news channels."""

    STREAMS = [
        ("Aaj Tak", "https://aajtaklive-amd.akamaized.net/hls/live/2014416/aajtak/aajtaklive/master.m3u8", "news"),
        ("India Today Hindi", "https://indiatodaylive-amd.akamaized.net/hls/live/2014417/indiatoday/indiatodaylive/master.m3u8", "news"),
        ("NDTV India", "https://ndtvindiaelemarchana.akamaized.net/hls/live/2003679-b/ndtvindia/master.m3u8", "news"),
        ("ABP News", "https://abp-i.akamaized.net/hls/live/765529/abpnews/master.m3u8", "news"),
        ("India TV", "https://live.indiatvnews.com/hls/indiatv.m3u8", "news"),
        ("News18 India", "https://news18live.akamaized.net/hls/live/2026859/news18india/master.m3u8", "news"),
        ("Republic Bharat", "https://republic.akamaized.net/hls/live/2002342/rbharat/master.m3u8", "news"),
        ("Zee News", "https://zeenews.akamaized.net/hls/live/2003884/zeenews/master.m3u8", "news"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Hindi News", language="hindi", http_client=http_client)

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
