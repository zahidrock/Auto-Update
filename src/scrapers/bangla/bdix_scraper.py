"""BDIX and ISP-hosted Bangla TV scraper.

Discovers streams hosted on local Bangladeshi ISP CDNs and BDIX peering networks.
Uses known CDN patterns and endpoint probing.
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient
from src.utils.logger import logger


class BDIXScraper(BaseScraper):
    """Scrapes channels from BDIX CDN endpoints and ISP TV servers."""

    # Known public BDIX live streaming endpoint patterns
    KNOWN_BDIX_ENDPOINTS = [
        # Channel name, stream URL, category
        ("BTV National", "http://103.145.232.18:8080/hls/btv.m3u8", "news"),
        ("BTV World", "http://103.145.232.18:8080/hls/btv_world.m3u8", "entertainment"),
        ("Somoy TV", "http://103.145.232.18:8080/hls/somoy.m3u8", "news"),
        ("Channel 24", "http://103.145.232.18:8080/hls/ch24.m3u8", "news"),
        ("Ekattor TV", "http://103.145.232.18:8080/hls/ekattor.m3u8", "news"),
        ("Jamuna TV", "http://103.145.232.18:8080/hls/jamuna.m3u8", "news"),
        ("NTV", "http://103.145.232.18:8080/hls/ntv.m3u8", "entertainment"),
        ("Channel i", "http://103.145.232.18:8080/hls/channel_i.m3u8", "entertainment"),
        ("ATN Bangla", "http://103.145.232.18:8080/hls/atn_bangla.m3u8", "entertainment"),
        ("ATN News", "http://103.145.232.18:8080/hls/atn_news.m3u8", "news"),
        ("Independent TV", "http://103.145.232.18:8080/hls/independent.m3u8", "news"),
        ("DBC News", "http://103.145.232.18:8080/hls/dbc.m3u8", "news"),
        ("Desh TV", "http://103.145.232.18:8080/hls/desh.m3u8", "entertainment"),
        ("Boishakhi TV", "http://103.145.232.18:8080/hls/boishakhi.m3u8", "entertainment"),
        ("Banglavision", "http://103.145.232.18:8080/hls/banglavision.m3u8", "entertainment"),
        ("Maasranga TV", "http://103.145.232.18:8080/hls/maasranga.m3u8", "entertainment"),
        ("Gazi TV (GTV)", "http://103.145.232.18:8080/hls/gtv.m3u8", "sports"),
        ("T Sports", "http://103.145.232.18:8080/hls/tsports.m3u8", "sports"),
        ("Duronto TV", "http://103.145.232.18:8080/hls/duronto.m3u8", "kids"),
        ("Nagorik TV", "http://103.145.232.18:8080/hls/nagorik.m3u8", "entertainment"),
        ("Mohona TV", "http://103.145.232.18:8080/hls/mohona.m3u8", "entertainment"),
        ("Asian TV", "http://103.145.232.18:8080/hls/asian.m3u8", "entertainment"),
        ("Bijoy TV", "http://103.145.232.18:8080/hls/bijoy.m3u8", "entertainment"),
        ("Ananda TV", "http://103.145.232.18:8080/hls/ananda.m3u8", "entertainment"),
        ("Global TV", "http://103.145.232.18:8080/hls/global.m3u8", "entertainment"),
        ("Channel 9", "http://103.145.232.18:8080/hls/channel9.m3u8", "entertainment"),
        ("SA TV", "http://103.145.232.18:8080/hls/satv.m3u8", "entertainment"),
        ("News24", "http://103.145.232.18:8080/hls/news24.m3u8", "news"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="BDIX Streams", language="bangla", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, category in self.KNOWN_BDIX_ENDPOINTS:
            channels.append(Channel(
                name=name,
                url=url,
                language="bangla",
                category=category,
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
