"""JavaScript Parser for finding stream URLs in script tags and inline code."""

import re
import json
from typing import List, Set


class JSParser:
    """Parses JavaScript code to locate streaming sources."""

    # Common JS player variable names
    JS_VAR_PATTERNS = [
        re.compile(r'(?:file|source|src|streamUrl|hlsUrl|url)\s*[:=]\s*[\'"]([^\'"]+?\.m3u8[^\'"]*)[\'"]', re.IGNORECASE),
        re.compile(r'sources\s*:\s*\[\s*\{\s*file\s*:\s*[\'"]([^\'"]+?)[\'"]', re.IGNORECASE),
        re.compile(r'new\s+Hls\(\)\.loadSource\([\'"]([^\'"]+)[\'"]\)', re.IGNORECASE),
        re.compile(r'player\.src\(\s*\{[^\}]*src\s*:\s*[\'"]([^\'"]+)[\'"]', re.IGNORECASE),
        re.compile(r'jwplayer\([^\)]*\)\.setup\(\s*\{[^\}]*file\s*:\s*[\'"]([^\'"]+)[\'"]', re.IGNORECASE),
        re.compile(r'Clappr\.Player\(\s*\{[^\}]*source\s*:\s*[\'"]([^\'"]+)[\'"]', re.IGNORECASE),
    ]

    def extract_player_sources(self, js_content: str) -> List[str]:
        """Extract stream URLs configured in known video players (JWPlayer, Clappr, VideoJS, Hls.js)."""
        sources: Set[str] = set()

        for pattern in self.JS_VAR_PATTERNS:
            for match in pattern.finditer(js_content):
                url = match.group(1).replace("\\/", "/")
                if any(ext in url for ext in (".m3u8", ".mpd", ".ts", "/live/")):
                    sources.add(url)

        return list(sources)
