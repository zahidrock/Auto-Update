"""Iframe resolver that follows embedded player iframes to find stream sources."""

import re
import urllib.parse
from typing import List, Optional
from bs4 import BeautifulSoup
from src.utils.http_client import HttpClient
from src.scrapers.extractors.hls_extractor import HLSExtractor
from src.scrapers.extractors.js_parser import JSParser


class IframeResolver:
    """Follows iframe embeds to locate stream sources."""

    def __init__(self, http_client: Optional[HttpClient] = None, max_depth: int = 3):
        self.http = http_client or HttpClient()
        self.hls_extractor = HLSExtractor()
        self.js_parser = JSParser()
        self.max_depth = max_depth

    async def resolve_stream(self, page_url: str, current_depth: int = 0) -> List[str]:
        """Recursively fetch page and iframes to discover stream URLs."""
        if current_depth > self.max_depth:
            return []

        html = await self.http.get_text(page_url)
        if not html:
            return []

        streams = []

        # 1. Direct HLS in HTML
        streams.extend(self.hls_extractor.extract_all(html, base_url=page_url))

        # 2. HLS in JavaScript
        streams.extend(self.js_parser.extract_player_sources(html))

        # 3. Find iframes and follow them
        soup = BeautifulSoup(html, "html.parser")
        for iframe in soup.find_all("iframe"):
            src = iframe.get("src")
            if not src or src.startswith("javascript:") or "about:blank" in src:
                continue

            full_iframe_url = urllib.parse.urljoin(page_url, src)

            # Avoid common non-player iframes
            if any(skip in full_iframe_url for skip in ("google", "facebook", "twitter", "ads", "analytics")):
                continue

            # Follow the iframe
            iframe_streams = await self.resolve_stream(full_iframe_url, current_depth + 1)
            streams.extend(iframe_streams)

        return list(set(streams))
