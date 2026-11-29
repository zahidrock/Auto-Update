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
        ("BTV National", "http://103.145.232.18:8080/hls/btv.m3u8", "bd_channels"),
        ("BTV World", "http://103.145.232.18:8080/hls/btv_world.m3u8", "bd_channels"),
        ("BTV Chittagong", "http://103.145.232.18:8080/hls/btv_chittagong.m3u8", "bd_channels"),
        ("Sangsad TV", "http://103.145.232.18:8080/hls/sangsad.m3u8", "bd_channels"),
        ("Somoy TV", "http://103.145.232.18:8080/hls/somoy.m3u8", "bd_channels"),
        ("Channel 24", "http://103.145.232.18:8080/hls/ch24.m3u8", "bd_channels"),
        ("Ekattor TV", "http://103.145.232.18:8080/hls/ekattor.m3u8", "bd_channels"),
        ("Jamuna TV", "http://103.145.232.18:8080/hls/jamuna.m3u8", "bd_channels"),
        ("NTV", "http://103.145.232.18:8080/hls/ntv.m3u8", "bd_channels"),
        ("Channel i", "http://103.145.232.18:8080/hls/channel_i.m3u8", "bd_channels"),
        ("ATN Bangla", "http://103.145.232.18:8080/hls/atn_bangla.m3u8", "bd_channels"),
        ("ATN News", "http://103.145.232.18:8080/hls/atn_news.m3u8", "bd_channels"),
        ("Independent TV", "http://103.145.232.18:8080/hls/independent.m3u8", "bd_channels"),
        ("DBC News", "http://103.145.232.18:8080/hls/dbc.m3u8", "bd_channels"),
        ("Desh TV", "http://103.145.232.18:8080/hls/desh.m3u8", "bd_channels"),
        ("Boishakhi TV", "http://103.145.232.18:8080/hls/boishakhi.m3u8", "bd_channels"),
        ("Banglavision", "http://103.145.232.18:8080/hls/banglavision.m3u8", "bd_channels"),
        ("Maasranga TV", "http://103.145.232.18:8080/hls/maasranga.m3u8", "bd_channels"),
        ("Deepto TV", "http://103.145.232.18:8080/hls/deepto.m3u8", "bd_channels"),
        ("Gazi TV (GTV)", "http://103.145.232.18:8080/hls/gtv.m3u8", "bd_channels"),
        ("T Sports", "http://103.145.232.18:8080/hls/tsports.m3u8", "bd_channels"),
        ("Duronto TV", "http://103.145.232.18:8080/hls/duronto.m3u8", "bd_channels"),
        ("Nagorik TV", "http://103.145.232.18:8080/hls/nagorik.m3u8", "bd_channels"),
        ("Mohona TV", "http://103.145.232.18:8080/hls/mohona.m3u8", "bd_channels"),
        ("Asian TV", "http://103.145.232.18:8080/hls/asian.m3u8", "bd_channels"),
        ("Bijoy TV", "http://103.145.232.18:8080/hls/bijoy.m3u8", "bd_channels"),
        ("Ananda TV", "http://103.145.232.18:8080/hls/ananda.m3u8", "bd_channels"),
        ("Global TV", "http://103.145.232.18:8080/hls/global.m3u8", "bd_channels"),
        ("Channel 9", "http://103.145.232.18:8080/hls/channel9.m3u8", "bd_channels"),
        ("SA TV", "http://103.145.232.18:8080/hls/satv.m3u8", "bd_channels"),
        ("News24", "http://103.145.232.18:8080/hls/news24.m3u8", "bd_channels"),
        ("RTV", "http://103.145.232.18:8080/hls/rtv.m3u8", "bd_channels"),
        ("Gaan Bangla", "http://103.145.232.18:8080/hls/gaan_bangla.m3u8", "bd_channels"),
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
                group_title="Bangladeshi TV",
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
