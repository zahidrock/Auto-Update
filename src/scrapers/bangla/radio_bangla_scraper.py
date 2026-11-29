"""Bangla Radio live audio streams scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class BanglaRadioScraper(BaseScraper):
    """Scrapes public online radio streams in Bangla."""

    STREAMS = [
        ("BBC Bangla Radio", "https://stream.live.vc.bbcmedia.co.uk/bbc_bangla_radio", "radio"),
        ("Radio Foorti", "http://stream.zeno.fm/4wt8n219g7zuv", "radio"),
        ("Radio Today", "http://stream.zeno.fm/wce8m5c3e0hvv", "radio"),
        ("Dhaka FM 90.4", "http://stream.zeno.fm/k2k04qfq4hvv", "radio"),
        ("Radio Shadhin 92.4", "http://stream.zeno.fm/s494y9up7zuv", "radio"),
        ("ABC Radio 89.2", "http://stream.zeno.fm/9uv08493g7zuv", "radio"),
        ("Jago FM 94.4", "http://stream.zeno.fm/kfk7k95u3hvv", "radio"),
        ("Bangladesh Betar", "https://betar.gov.bd/live/betar_am.mp3", "radio"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Bangla Radio", language="bangla", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, category in self.STREAMS:
            channels.append(Channel(
                name=name,
                url=url,
                language="bangla",
                category=category,
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
