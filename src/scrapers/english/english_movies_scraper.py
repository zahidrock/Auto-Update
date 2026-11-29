"""English Movie Channels Scraper.

Targets premium / paid English movie channels:
- HBO, HBO HD
- Star Movies, Star Movies Select
- Sony PIX, Sony PIX HD
- Movies Now, Movies Now HD
- MNX HD
- Romedy Now
- &flix HD
- Warner TV
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class EnglishMoviesScraper(BaseScraper):
    """Scrapes premium English Movie channels."""

    KNOWN_MOVIE_CHANNELS = [
        ("HBO HD", "http://103.145.232.18:8080/hls/hbo.m3u8", {}),
        ("Star Movies HD", "http://103.145.232.18:8080/hls/starmovies.m3u8", {}),
        ("Star Movies Select HD", "http://103.145.232.18:8080/hls/starmovies_select.m3u8", {}),
        ("Sony PIX HD", "http://103.145.232.18:8080/hls/sonypix.m3u8", {}),
        ("Movies Now HD", "http://103.145.232.18:8080/hls/moviesnow.m3u8", {}),
        ("MNX HD", "http://103.145.232.18:8080/hls/mnx.m3u8", {}),
        ("Romedy Now HD", "http://103.145.232.18:8080/hls/romedynow.m3u8", {}),
        ("&flix HD", "http://103.145.232.18:8080/hls/andflix.m3u8", {}),
        ("Warner TV", "http://103.145.232.18:8080/hls/warnertv.m3u8", {}),
        ("Paramount Network", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Paramount/default/index.m3u8", {}),
        ("Film4 UK", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Film4/default/index.m3u8", {}),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="English Movies", language="english", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, headers in self.KNOWN_MOVIE_CHANNELS:
            channels.append(Channel(
                name=name,
                url=url,
                language="english",
                category="english_movies",
                group_title="English Movies",
                source_name=self.name,
                tvg_name=name,
                extra_headers=headers,
            ))
        return channels
