"""International English News channels public live stream scraper."""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class EnglishNewsScraper(BaseScraper):
    """Scrapes official public live streams of major English news channels."""

    STREAMS = [
        ("Al Jazeera English", "https://live-hls-web-aje.getaj.net/AJE/01.m3u8", "news"),
        ("DW English", "https://dwamdstream102.akamaized.net/hls/live/2015525/dwstream102/index.m3u8", "news"),
        ("France 24 English", "https://static.france24.com/live/F24_EN_LO_HLS/live_tv.m3u8", "news"),
        ("Sky News", "https://skynews-live.akamaized.net/hls/live/2011707/skynews/master.m3u8", "news"),
        ("ABC News Live (US)", "https://content.uplynk.com/channel/3324f2467c414329b3b0cc5cd987b6be.m3u8", "news"),
        ("CBS News", "https://cbsn-us.cbsnstream.cbsnews.com/out/v1/55a8648e8f134e82a470f83d562de701/master.m3u8", "news"),
        ("NBC News NOW", "https://nbcnews-lh.akamaihd.net/i/nbcnews_delivery@198424/master.m3u8", "news"),
        ("Euronews English", "https://rakuten-euronews-1-eu.samsung.wurl.tv/playlist.m3u8", "news"),
        ("RT News", "https://rt-eng-live.akamaized.net/hls/live/2026859/rteng/master.m3u8", "news"),
        ("TRT World", "https://trtworld.akamaized.net/hls/live/2023595/trtworld/master.m3u8", "news"),
        ("CGTN English", "https://news.cgtn.com/resource/live/english/cgtn-news.m3u8", "news"),
        ("NHK World Japan", "https://b-nhkworld.akamaized.net/hls/live/2014417/nhkworld-tv/index.m3u8", "news"),
        ("WION (World Is One News)", "https://wion.akamaized.net/hls/live/2003884/wion/master.m3u8", "news"),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="English News", language="english", http_client=http_client)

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
