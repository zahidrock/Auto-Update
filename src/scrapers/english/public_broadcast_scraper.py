"""English Public Broadcasting, Sports, and Documentary scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class PublicBroadcastScraper(BaseScraper):
    """Scrapes public broadcasting, sports, and documentary streams."""

    STREAMS = [
        ("NASA TV Public", "https://ntv1.akamaized.net/hls/live/2014075/NASA-NTV1-HLS/master.m3u8", "education"),
        ("NASA TV Media", "https://ntv2.akamaized.net/hls/live/2014076/NASA-NTV2-HLS/master.m3u8", "education"),
        ("Red Bull TV", "https://rbmn-live.akamaized.net/hls/live/590964/BoRB-AT/master.m3u8", "sports"),
        ("Olympic Channel", "https://olympic-live.akamaized.net/hls/live/2023595/olympic/master.m3u8", "sports"),
        ("World Poker Tour", "https://wpt-live.akamaized.net/hls/live/2026859/wpt/master.m3u8", "sports"),
        ("Bloomberg TV", "https://liveproduction.global.ssl.fastly.net/us/hls/master.m3u8", "news"),
        ("C-SPAN 1", "https://c-span.akamaized.net/hls/live/2014416/cspan1/master.m3u8", "education"),
        ("C-SPAN 2", "https://c-span.akamaized.net/hls/live/2014416/cspan2/master.m3u8", "education"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Public Broadcast", language="english", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, category in self.STREAMS:
            channels.append(Channel(
                name=name,
                url=url,
                language="english",
                category=category,
                source_name=self.name,
                tvg_name=name,
            ))
        return channels
