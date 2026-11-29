"""M3U Playlist Analyzer.

Analyzes M3U/M3U8 playlists from other repositories to learn:
- CDN domain patterns
- Streaming server URL formats
- Channel names and TVG metadata
(Extracts INTELLIGENCE about sources, NOT the playlist content itself)
"""

import re
import urllib.parse
from typing import Dict, List, Set


class M3UAnalyzer:
    """Extracts architectural patterns and source domains from M3U playlists."""

    EXTINF_PATTERN = re.compile(
        r'#EXTINF:-?\d+\s*(.*?),(.*)',
        re.IGNORECASE,
    )
    ATTR_PATTERN = re.compile(
        r'([a-zA-Z0-9_-]+)="([^"]*)"',
    )

    def analyze(self, content: str) -> Dict[str, any]:
        """Analyze M3U content and extract patterns."""
        domains: Set[str] = set()
        url_patterns: Set[str] = set()
        channel_names: List[str] = []
        tvg_logos: List[str] = []
        groups: Set[str] = set()

        lines = content.splitlines()
        current_name = None

        for line in lines:
            line = line.strip()
            if not line:
                continue

            if line.startswith("#EXTINF"):
                match = self.EXTINF_PATTERN.match(line)
                if match:
                    attrs_str = match.group(1)
                    channel_name = match.group(2).strip()
                    current_name = channel_name
                    channel_names.append(channel_name)

                    # Extract attributes
                    attrs = dict(self.ATTR_PATTERN.findall(attrs_str))
                    if "group-title" in attrs:
                        groups.add(attrs["group-title"])
                    if "tvg-logo" in attrs and attrs["tvg-logo"]:
                        tvg_logos.append(attrs["tvg-logo"])

            elif line.startswith("http://") or line.startswith("https://"):
                try:
                    parsed = urllib.parse.urlparse(line)
                    domains.add(parsed.netloc)

                    # Abstract URL into a pattern
                    # e.g., http://live.example.com/ch1/index.m3u8 -> http://live.example.com/{channel}/index.m3u8
                    path = parsed.path
                    pattern_path = re.sub(r'/[a-zA-Z0-9_-]+/', '/{id}/', path)
                    url_patterns.add(f"{parsed.scheme}://{parsed.netloc}{pattern_path}")
                except Exception:
                    pass

        return {
            "total_channels_seen": len(channel_names),
            "unique_domains": list(domains),
            "url_patterns": list(url_patterns)[:50],
            "sample_channel_names": channel_names[:30],
            "groups": list(groups),
            "logo_count": len(tvg_logos),
        }
