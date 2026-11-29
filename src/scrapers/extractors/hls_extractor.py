"""HLS and Stream URL extractor from raw text, HTML, or JavaScript."""

import re
import urllib.parse
from typing import List, Set


class HLSExtractor:
    """Extracts HLS (.m3u8) and other streaming URLs from arbitrary content."""

    # Patterns for stream URLs
    M3U8_PATTERN = re.compile(
        r'https?://[^\s\'"<>\)]+?\.m3u8(?:\?[^\s\'"<>\)]*)?',
        re.IGNORECASE,
    )
    MPD_PATTERN = re.compile(
        r'https?://[^\s\'"<>\)]+?\.mpd(?:\?[^\s\'"<>\)]*)?',
        re.IGNORECASE,
    )
    TS_STREAM_PATTERN = re.compile(
        r'https?://[^\s\'"<>\)]+?/(?:live|stream|play)/[^\s\'"<>\)]+?\.ts(?:\?[^\s\'"<>\)]*)?',
        re.IGNORECASE,
    )
    RTMP_PATTERN = re.compile(
        r'rtmp://[^\s\'"<>\)]+',
        re.IGNORECASE,
    )

    # Obfuscated Base64 pattern (some players encode stream URL in base64)
    BASE64_URL_PATTERN = re.compile(
        r'aHR0c[a-zA-Z0-9+/=]{20,}',  # starts with 'http' in base64
    )

    def extract_all(self, content: str, base_url: str = "") -> List[str]:
        """Extract all streaming URLs from content."""
        streams: Set[str] = set()

        # Direct .m3u8
        for match in self.M3U8_PATTERN.finditer(content):
            url = match.group(0).rstrip("\\").rstrip('"').rstrip("'")
            streams.add(self._resolve_relative(url, base_url))

        # DASH .mpd
        for match in self.MPD_PATTERN.finditer(content):
            url = match.group(0).rstrip("\\").rstrip('"').rstrip("'")
            streams.add(self._resolve_relative(url, base_url))

        # TS streams
        for match in self.TS_STREAM_PATTERN.finditer(content):
            url = match.group(0).rstrip("\\").rstrip('"').rstrip("'")
            streams.add(self._resolve_relative(url, base_url))

        # RTMP
        for match in self.RTMP_PATTERN.finditer(content):
            streams.add(match.group(0))

        # Check for Base64 encoded URLs
        for match in self.BASE64_URL_PATTERN.finditer(content):
            try:
                import base64
                decoded = base64.b64decode(match.group(0)).decode("utf-8", errors="ignore")
                if ".m3u8" in decoded or ".mpd" in decoded:
                    streams.add(self._resolve_relative(decoded, base_url))
            except Exception:
                pass

        return list(streams)

    def _resolve_relative(self, url: str, base_url: str) -> str:
        """Resolve relative URLs against base URL."""
        if url.startswith(("http://", "https://", "rtmp://")):
            return url
        if base_url:
            return urllib.parse.urljoin(base_url, url)
        return url
