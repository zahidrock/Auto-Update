"""Kolkata Bangla Music Channels Scraper.

Targets top Kolkata Bangla music channels:
- Sangeet Bangla
- Dhoom Music
- Bangla Talkies
- Tara Muzik
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class KolkataMusicScraper(BaseScraper):
    """Scrapes Kolkata Bangla music channels."""

    KNOWN_CHANNELS = [
        ("Sangeet Bangla HD", "http://103.145.232.18:8080/hls/sangeetbangla.m3u8", {}),
        ("Dhoom Music", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/DhoomMusic/default/index.m3u8", {}),
        ("Bangla Talkies", "http://103.145.232.18:8080/hls/banglatalkies.m3u8", {}),
        ("Tara Muzik", "http://103.145.232.18:8080/hls/taramuzik.m3u8", {}),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Kolkata Music", language="bangla", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, headers in self.KNOWN_CHANNELS:
            channels.append(Channel(
                name=name,
                url=url,
                language="bangla",
                category="kolkata_music",
                group_title="Kolkata Music",
                source_name=self.name,
                tvg_name=name,
                extra_headers=headers,
            ))
        return channels
