from __future__ import annotations

from typing import Dict, List, Optional

from ._common import build_headers, http_get, normalize_m3u_url
from .base_scraper import BaseScraper


class M3USourceScraper(BaseScraper):
    """Scrapes simple M3U playlists where each channel is an #EXTINF line followed by URL."""

    def __init__(self, source_name: str, config: Dict):
        super().__init__(source_name, config)

    def scrape(self) -> List[Dict]:
        playlist_url: Optional[str] = self.config.get("url") or self.config.get("api_url")
        if not playlist_url:
            self.channels = []
            return []

        headers = build_headers(self.config)
        timeout = float(self.config.get("timeout") or 10)

        text = http_get(playlist_url, timeout=timeout, headers=headers)
        lines = [l.strip() for l in text.splitlines() if l.strip()]

        channels: List[Dict] = []
        current_name: Optional[str] = None
        current_logo: Optional[str] = None
        current_group: Optional[str] = None

        for line in lines:
            if line.startswith("#EXTINF"):
                # Common format:
                #EXTINF:-1 tvg-name="Name" tvg-logo="logo" group-title="Group",Name
                display_name: Optional[str] = None
                if "," in line:
                    _, display_name = line.split(",", 1)
                    display_name = display_name.strip() or None

                def attr_value(key: str) -> Optional[str]:
                    marker = f'{key}="'
                    start = line.find(marker)
                    if start == -1:
                        return None
                    start += len(marker)
                    end = line.find('"', start)
                    return line[start:end] if end != -1 else None

                current_name = attr_value("tvg-name") or display_name
                current_logo = attr_value("tvg-logo")
                current_group = attr_value("group-title")
                continue

            if line.startswith("#"):
                continue

            stream_url = normalize_m3u_url(line)
            if not stream_url:
                continue

            channels.append(
                {
                    "name": current_name or stream_url,
                    "url": stream_url,
                    "source": self.source_name,
                    "logo": current_logo,
                    "category": current_group,
                }
            )

            current_name = None
            current_logo = None
            current_group = None

        self.channels = channels
        return channels
