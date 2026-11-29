"""Code Parser for extracting stream URLs, patterns, and scraping logic from code files."""

import re
from typing import Dict, List, Set


class CodeParser:
    """Parses Python, JavaScript, and shell scripts to extract stream intelligence."""

    # Regex patterns for finding URLs and streaming artifacts
    HLS_URL_PATTERN = re.compile(
        r'https?://[^\s\'"<>\)]+?\.(?:m3u8|m3u)(?:\?[^\s\'"<>\)]*)?',
        re.IGNORECASE,
    )
    STREAM_URL_PATTERN = re.compile(
        r'https?://[^\s\'"<>\)]+?(?:live|stream|play|channel|hls|chunklist)[^\s\'"<>\)]*',
        re.IGNORECASE,
    )
    CDN_DOMAIN_PATTERN = re.compile(
        r'https?://(?:[a-zA-Z0-9-]+\.)*(?:cdn|stream|live|edge|akamaized|cloudfront|fastly)[a-zA-Z0-9-]*\.[a-zA-Z]{2,}(?::\d+)?',
        re.IGNORECASE,
    )
    API_ENDPOINT_PATTERN = re.compile(
        r'[\'"](/(?:api|live|stream|v\d+)/[^\'"]+)[\'"]',
        re.IGNORECASE,
    )
    USER_AGENT_PATTERN = re.compile(
        r'[\'"](Mozilla/5\.0[^\'"]+)[\'"]',
        re.IGNORECASE,
    )
    HEADER_PATTERN = re.compile(
        r'[\'"](Referer|Origin|User-Agent)[\'"]\s*:\s*[\'"]([^\'"]+)[\'"]',
        re.IGNORECASE,
    )

    def extract_urls(self, content: str) -> List[str]:
        """Extract all potential stream URLs from code content."""
        urls: Set[str] = set()

        for match in self.HLS_URL_PATTERN.finditer(content):
            urls.add(match.group(0))

        for match in self.STREAM_URL_PATTERN.finditer(content):
            url = match.group(0)
            if any(ext in url for ext in (".m3u8", ".ts", ".mpd", "chunklist", "playlist")):
                urls.add(url)

        return list(urls)

    def extract_cdn_domains(self, content: str) -> List[str]:
        """Extract CDN base domains from code."""
        domains: Set[str] = set()
        for match in self.CDN_DOMAIN_PATTERN.finditer(content):
            domains.add(match.group(0))
        return list(domains)

    def extract_api_endpoints(self, content: str) -> List[str]:
        """Extract API endpoints from code."""
        endpoints: Set[str] = set()
        for match in self.API_ENDPOINT_PATTERN.finditer(content):
            endpoints.add(match.group(1))
        return list(endpoints)

    def extract_headers_used(self, content: str) -> Dict[str, str]:
        """Extract HTTP headers (Referer, User-Agent) used in scrapers."""
        headers = {}
        for match in self.HEADER_PATTERN.finditer(content):
            header_name = match.group(1)
            header_val = match.group(2)
            headers[header_name] = header_val
        return headers

    def extract_patterns(self, content: str) -> List[str]:
        """Extract regex/string patterns used for stream discovery."""
        patterns = []
        regex_matches = re.findall(r're\.compile\([rR]?[\'"]([^\'"]+)[\'"]\)', content)
        patterns.extend(regex_matches)
        findall_matches = re.findall(r're\.findall\([rR]?[\'"]([^\'"]+)[\'"]', content)
        patterns.extend(findall_matches)
        return list(set(patterns))
