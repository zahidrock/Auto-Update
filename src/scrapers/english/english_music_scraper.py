"""English Music Channels Scraper.

Targets top English music channels:
- MTV Live, Club MTV, MTV Hits, MTV 90s
- VH1, VH1 Classic
- Trace Urban, Trace Hits
- Deluxe Music
- Now 70s, Now 80s, CMusic TV
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class EnglishMusicScraper(BaseScraper):
    """Scrapes English Music TV channels."""

    KNOWN_MUSIC_CHANNELS = [
        ("MTV Live HD", "https://linear-416.frequency.stream/mt/studio/416/hls/master.m3u8", {}),
        ("Club MTV", "http://103.145.232.18:8080/hls/clubmtv.m3u8", {}),
        ("MTV Hits", "http://103.145.232.18:8080/hls/mtvhits.m3u8", {}),
        ("VH1 HD", "http://103.145.232.18:8080/hls/vh1.m3u8", {}),
        ("Trace Urban HD", "https://trace-traceurban-1-eu.rakuten.wurl.tv/playlist.m3u8", {}),
        ("Trace Latina", "https://trace-tracelatina-1-eu.rakuten.wurl.tv/playlist.m3u8", {}),
        ("Deluxe Music HD", "https://sdn-global-live-streaming-pack-infront-deluxe.akamaized.net/hls/live/2034934/dlx/master.m3u8", {}),
        ("Now 70s", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Now70s/default/index.m3u8", {}),
        ("Now 80s", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Now80s/default/index.m3u8", {}),
        ("CMusic TV", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/CMusic/default/index.m3u8", {}),
        ("Clubland TV", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Clubland/default/index.m3u8", {}),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="English Music", language="english", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, headers in self.KNOWN_MUSIC_CHANNELS:
            channels.append(Channel(
                name=name,
                url=url,
                language="english",
                category="english_music",
                group_title="English Music",
                source_name=self.name,
                tvg_name=name,
                extra_headers=headers,
            ))
        return channels
