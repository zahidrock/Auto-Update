"""Bangla News Channels official and public stream scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class BanglaNewsScraper(BaseScraper):
    """Scrapes official public live streams of major Bangladeshi news channels."""

    STREAMS = [
        ("Somoy News Live", "https://somoynews.tv/live/somoy.m3u8", "news"),
        ("Jamuna TV Live", "https://www.jamuna.tv/live/jamuna.m3u8", "news"),
        ("Channel 24 Live", "https://channel24bd.tv/live/ch24.m3u8", "news"),
        ("Independent TV Live", "https://independent24.com/live/itv.m3u8", "news"),
        ("Ekattor TV Live", "https://ekattor.tv/live/ekattor.m3u8", "news"),
        ("DBC News Live", "https://dbcnews.tv/live/dbc.m3u8", "news"),
        ("News24 Live", "https://news24bd.tv/live/news24.m3u8", "news"),
        ("ATN News Live", "https://atnnewstv.com/live/atn_news.m3u8", "news"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Bangla News", language="bangla", http_client=http_client)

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
