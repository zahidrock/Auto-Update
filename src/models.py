"""Data models for IPTV bot."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional


@dataclass
class Channel:
    """Represents a single IPTV channel stream."""
    name: str
    url: str
    language: str = "unknown"
    category: str = "entertainment"
    logo: Optional[str] = None
    tvg_id: Optional[str] = None
    tvg_name: Optional[str] = None
    group_title: Optional[str] = None
    source_name: str = "unknown"
    is_active: bool = False
    resolution: Optional[str] = None
    bitrate: Optional[int] = None
    http_referrer: Optional[str] = None
    user_agent: Optional[str] = None
    extra_headers: Dict[str, str] = field(default_factory=dict)
    drm_type: Optional[str] = None
    drm_key: Optional[str] = None
    manifest_type: Optional[str] = None
    token_source: Optional[str] = None
    token_expiry: Optional[int] = None
    first_seen: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    last_checked: Optional[str] = None
    reliability_score: float = 1.0

    def to_m3u_entry(self) -> str:
        """Generate M3U format entry for this channel including Kodi DRM & token tags."""
        attrs = []
        if self.tvg_id:
            attrs.append(f'tvg-id="{self.tvg_id}"')
        if self.tvg_name or self.name:
            attrs.append(f'tvg-name="{self.tvg_name or self.name}"')
        if self.logo:
            attrs.append(f'tvg-logo="{self.logo}"')

        group = self.group_title or f"{self.language.title()};{self.category.title()}"
        attrs.append(f'group-title="{group}"')

        header_tags = []
        if self.manifest_type:
            header_tags.append(f'#KODIPROP:inputstream.adaptive.manifest_type={self.manifest_type}')
        if self.drm_type:
            header_tags.append(f'#KODIPROP:inputstream.adaptive.license_type={self.drm_type}')
        if self.drm_key:
            header_tags.append(f'#KODIPROP:inputstream.adaptive.license_key={self.drm_key}')
        if self.http_referrer:
            header_tags.append(f'#EXTVLCOPT:http-referrer={self.http_referrer}')
        if self.user_agent:
            header_tags.append(f'#EXTVLCOPT:http-user-agent={self.user_agent}')
        for k, v in self.extra_headers.items():
            header_tags.append(f'#EXTHTTP:{{"{k}":"{v}"}}')

        attr_str = " ".join(attrs)
        lines = [f"#EXTINF:-1 {attr_str},{self.name}"]
        lines.extend(header_tags)
        lines.append(self.url)
        return "\n".join(lines)

    def to_dict(self) -> dict:
        """Convert to dictionary for JSON serialization."""
        return {
            "name": self.name,
            "url": self.url,
            "language": self.language,
            "category": self.category,
            "logo": self.logo,
            "tvg_id": self.tvg_id,
            "tvg_name": self.tvg_name,
            "group_title": self.group_title,
            "source_name": self.source_name,
            "is_active": self.is_active,
            "resolution": self.resolution,
            "bitrate": self.bitrate,
            "drm_type": self.drm_type,
            "drm_key": self.drm_key,
            "manifest_type": self.manifest_type,
            "token_source": self.token_source,
            "token_expiry": self.token_expiry,
            "first_seen": self.first_seen,
            "last_checked": self.last_checked,
            "reliability_score": self.reliability_score,
        }


@dataclass
class Source:
    """Represents a stream source (website, API, CDN pattern)."""
    name: str
    url: str
    language: str
    source_type: str  # web_scrape | api | cdn_pattern | learned
    parser: str = "generic"
    enabled: bool = True
    priority: int = 5  # 1 (lowest) to 10 (highest)
    success_count: int = 0
    fail_count: int = 0
    last_scraped: Optional[str] = None


@dataclass
class ScrapeResult:
    """Result of a scraping operation."""
    source_name: str
    channels: List[Channel] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    duration_seconds: float = 0.0
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())


@dataclass
class LearnedSource:
    """Source discovered automatically via Self-Learning."""
    url: str
    source_type: str  # web | api | cdn_pattern
    language: str
    discovered_from_repo: str
    discovered_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    score: float = 0.5
    last_verified: Optional[str] = None
    working_channel_count: int = 0
    total_channel_count: int = 0
