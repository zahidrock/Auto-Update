"""Universal Web Player Scraper.

Parses arbitrary web pages hosting live video players and extracts stream URLs.
"""

from typing import List, Optional
from bs4 import BeautifulSoup
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.scrapers.extractors.hls_extractor import HLSExtractor
from src.scrapers.extractors.js_parser import JSParser
from src.scrapers.extractors.iframe_resolver import IframeResolver
from src.utils.helpers import detect_category_from_name, detect_language_from_name
from src.utils.http_client import HttpClient


class WebPlayerScraper(BaseScraper):
    """Scrapes channels from web pages with embedded players."""

    def __init__(
        self,
        name: str,
        target_url: str,
        language: str = "bangla",
        http_client: Optional[HttpClient] = None,
    ):
        super().__init__(name=name, language=language, http_client=http_client)
        self.target_url = target_url
        self.hls_extractor = HLSExtractor()
        self.js_parser = JSParser()
        self.iframe_resolver = IframeResolver(http_client=self.http)

    async def scrape(self) -> List[Channel]:
        channels = []
        html = await self.http.get_text(self.target_url)
        if not html:
            return []

        # Find direct video/source tags
        soup = BeautifulSoup(html, "html.parser")

        # Check for HTML5 <video> and <source>
        for source in soup.find_all(["source", "video"]):
            src = source.get("src")
            if src and any(ext in src for ext in (".m3u8", ".mpd", ".ts")):
                channel_name = self.name
                channels.append(Channel(
                    name=channel_name,
                    url=src,
                    language=self.language or detect_language_from_name(channel_name),
                    category=detect_category_from_name(channel_name),
                    source_name=self.name,
                    http_referrer=self.target_url,
                ))

        # Check iframes
        if not channels:
            streams = await self.iframe_resolver.resolve_stream(self.target_url)
            for stream_url in streams:
                channels.append(Channel(
                    name=self.name,
                    url=stream_url,
                    language=self.language,
                    category=detect_category_from_name(self.name),
                    source_name=self.name,
                    http_referrer=self.target_url,
                ))

        return channels
