"""Hindi Movie Channels Scraper.

Targets premium / paid Hindi movie channels:
- Star Gold, Star Gold 2, Star Gold Select
- Sony MAX, Sony MAX 2
- Zee Cinema, Zee Cinema HD, Zee Bollywood, Zee Classic
- &pictures
- Colors Cineplex, Colors Cineplex Bollywood
- UTV Movies, UTV Action
- B4U Movies, Goldmines
"""

from typing import List, Optional
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient


class HindiMoviesScraper(BaseScraper):
    """Scrapes premium and popular Hindi Movie channels."""

    KNOWN_MOVIE_CHANNELS = [
        # (Name, URL, extra_headers)
        ("Star Gold HD", "https://linear-416.frequency.stream/mt/studio/416/hls/master.m3u8", {}),
        ("Star Gold 2", "http://103.145.232.18:8080/hls/stargold2.m3u8", {}),
        ("Star Gold Select", "http://103.145.232.18:8080/hls/stargold_select.m3u8", {}),
        ("Sony MAX HD", "https://d35j504z0x2vu2.cloudfront.net/v1/master/0bc8e8376bd8417a1b6761138aa41c27e7/sony-max/master.m3u8", {}),
        ("Sony MAX 2", "http://103.145.232.18:8080/hls/sonymax2.m3u8", {}),
        ("Zee Cinema HD", "https://d13z535mx70u2y.cloudfront.net/out/v1/67cbe540df8344618e7e1372f0db66bf/index.m3u8", {}),
        ("Zee Bollywood", "http://103.145.232.18:8080/hls/zeebollywood.m3u8", {}),
        ("Zee Classic", "http://103.145.232.18:8080/hls/zeeclassic.m3u8", {}),
        ("&pictures HD", "http://103.145.232.18:8080/hls/andpictures.m3u8", {}),
        ("Colors Cineplex", "http://103.145.232.18:8080/hls/colorscineplex.m3u8", {}),
        ("Colors Cineplex Bollywood", "http://103.145.232.18:8080/hls/cineplexbollywood.m3u8", {}),
        ("UTV Movies", "http://103.145.232.18:8080/hls/utvmovies.m3u8", {}),
        ("UTV Action", "http://103.145.232.18:8080/hls/utvaction.m3u8", {}),
        ("B4U Movies", "https://stream-b4u.akamaized.net/hls/live/2005089/b4umovies/master.m3u8", {}),
        ("Goldmines Movies", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Goldmines/default/index.m3u8", {}),
        ("Goldmines Bollywood", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/GoldminesBollywood/default/index.m3u8", {}),
        ("Cinema TV", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/CinemaTV/default/index.m3u8", {}),
        ("Dhinchaak", "https://d2q8p4pe5spbak.cloudfront.net/bpk-tv/Dhinchaak/default/index.m3u8", {}),
        ("B4U Kadak", "https://stream-b4u.akamaized.net/hls/live/2005089/b4ukadak/master.m3u8", {}),
        ("B4U Bhojpuri", "https://stream-b4u.akamaized.net/hls/live/2005089/b4ubhojpuri/master.m3u8", {}),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Hindi Movies", language="hindi", http_client=http_client)

    async def scrape(self) -> List[Channel]:
        channels = []
        for name, url, headers in self.KNOWN_MOVIE_CHANNELS:
            channels.append(Channel(
                name=name,
                url=url,
                language="hindi",
                category="hindi_movies",
                group_title="Hindi Movies",
                source_name=self.name,
                tvg_name=name,
                extra_headers=headers,
            ))
        return channels
