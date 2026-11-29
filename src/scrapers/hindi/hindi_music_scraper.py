"""Hindi Music Channels Scraper.

Targets top Hindi music channels:
- 9XM, 9X Jalwa
- MTV India, MTV Beats
- Zing, Mastiii
- B4U Music, Zoom
- Music India, Sony MIX
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class HindiMusicScraper(BaseScraper):
    """Scrapes Hindi Music TV channels."""

    KNOWN_MUSIC_CHANNELS = [
        ("9XM HD", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/9XM/default/index.m3u8", {}),
        ("9X Jalwa", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/9XJalwa/default/index.m3u8", {}),
        ("MTV India HD", "http://103.145.232.18:8080/hls/mtv_india.m3u8", {}),
        ("MTV Beats HD", "http://103.145.232.18:8080/hls/mtv_beats.m3u8", {}),
        ("Zing TV", "http://103.145.232.18:8080/hls/zing.m3u8", {}),
        ("Mastiii HD", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Mastiii/default/index.m3u8", {}),
        ("B4U Music", "https://stream-b4u.akamaized.net/hls/live/2005089/b4umusic/master.m3u8", {}),
        ("Zoom TV", "https://timesinternet-lh.akamaihd.net/i/zoom_1@425667/master.m3u8", {}),
        ("Music India", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/MusicIndia/default/index.m3u8", {}),
        ("Sony MIX", "http://103.145.232.18:8080/hls/sonymix.m3u8", {}),
        ("ShowBox Music", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Showbox/default/index.m3u8", {}),
        ("Balle Balle Music", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/BalleBalle/default/index.m3u8", {}),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Hindi Music", language="hindi", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, headers in self.KNOWN_MUSIC_CHANNELS:
            channels.append(Channel(
                name=name,
                url=url,
                language="hindi",
                category="hindi_music",
                group_title="Hindi Music",
                source_name=self.name,
                tvg_name=name,
                extra_headers=headers,
            ))
        return channels
