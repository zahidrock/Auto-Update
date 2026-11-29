"""Kolkata Bangla Movie Channels Scraper.

Targets premium / paid Kolkata Bangla movie channels:
- Jalsha Movies, Jalsha Movies HD
- Zee Bangla Cinema, Zee Bangla Cinema HD
- Colors Bangla Cinema
- Khushboo Bangla
- Sony Aath
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class KolkataMoviesScraper(BaseScraper):
    """Scrapes Kolkata Bangla movie channels."""

    KNOWN_CHANNELS = [
        ("Jalsha Movies HD", "http://103.145.232.18:8080/hls/jalshamovies.m3u8", {}),
        ("Zee Bangla Cinema HD", "http://103.145.232.18:8080/hls/zeebanglacinema.m3u8", {}),
        ("Colors Bangla Cinema", "http://103.145.232.18:8080/hls/colorsbanglacinema.m3u8", {}),
        ("Khushboo Bangla", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/KhushbooBangla/default/index.m3u8", {}),
        ("Sony Aath", "http://103.145.232.18:8080/hls/sonyaath.m3u8", {}),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Kolkata Movies", language="bangla", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, headers in self.KNOWN_CHANNELS:
            channels.append(Channel(
                name=name,
                url=url,
                language="bangla",
                category="kolkata_movies",
                group_title="Kolkata Movies",
                source_name=self.name,
                tvg_name=name,
                extra_headers=headers,
            ))
        return channels
