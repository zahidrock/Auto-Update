"""Token & DRM Auto-Refresh Engine.

Provides automated detection, expiration analysis, renewal, and Kodi/IPTV DRM
metadata resolution for tokenized and DRM-protected streams.
"""

import asyncio
import json
import re
import time
import urllib.parse
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from src.models import Channel
from src.utils.http_client import HttpClient
from src.utils.logger import logger


class TokenProtectionEngine:
    """Manages token expiration, dynamic renewal, and DRM tag generation."""

    AKAMAI_EXP_PATTERN = re.compile(r"\bexp=(\d+)", re.IGNORECASE)
    QUERY_EXP_PATTERNS = [
        re.compile(r"\b(?:expires?|exp|e)=(\d+)", re.IGNORECASE),
        re.compile(r"\btoken=.*?~(\d+)", re.IGNORECASE),
        re.compile(r"\bst=\d+&e=(\d+)", re.IGNORECASE),
    ]

    def __init__(self, http_client: Optional[HttpClient] = None):
        self.http = http_client or HttpClient(timeout=10)
        self._learned_token_endpoints: Dict[str, str] = {}
        self._load_learned_token_endpoints()

    def _load_learned_token_endpoints(self):
        """Pre-populate known / learned CDN token refresh endpoint patterns."""
        # Common BDIX & OTT token refresh paths
        self._learned_token_endpoints = {
            "bioscopelive": "/api/v1/auth/token",
            "toffee": "/api/v2/stream/auth",
            "jagobd": "/auth/token.php",
            "chorki": "/api/token/renew",
            "hoichoi": "/auth/refresh",
        }

    def detect_stream_protection(self, channel: Channel) -> Dict[str, Any]:
        """Analyze channel URL and headers to detect DRM and token mechanisms.

        Updates channel attributes in-place and returns detection summary.
        """
        url = channel.url
        parsed = urllib.parse.urlparse(url)
        path = parsed.path.lower()
        query = parsed.query

        protection_info: Dict[str, Any] = {
            "has_token": False,
            "token_type": None,
            "is_expired": False,
            "expiry_timestamp": None,
            "drm_type": None,
            "manifest_type": channel.manifest_type,
        }

        # 1. Manifest type detection
        if path.endswith(".mpd") or "dash" in path:
            channel.manifest_type = "mpd"
            protection_info["manifest_type"] = "mpd"
        elif path.endswith(".m3u8") or "hls" in path:
            channel.manifest_type = "hls"
            protection_info["manifest_type"] = "hls"

        # 2. DRM detection
        if not channel.drm_type:
            if "widevine" in url.lower() or (channel.manifest_type == "mpd" and "clearkey" not in url.lower()):
                channel.drm_type = "com.widevine.alpha"
                protection_info["drm_type"] = "com.widevine.alpha"
            elif "clearkey" in url.lower():
                channel.drm_type = "org.w3.clearkey"
                protection_info["drm_type"] = "org.w3.clearkey"

        # 3. Token type detection & expiry parsing
        is_expired, exp_ts, token_type = self.check_token_expiry(url)
        if token_type:
            protection_info["has_token"] = True
            protection_info["token_type"] = token_type
            protection_info["is_expired"] = is_expired
            protection_info["expiry_timestamp"] = exp_ts
            channel.token_expiry = exp_ts

        # 4. Infer token source API if not set
        if not channel.token_source and (protection_info["has_token"] or protection_info["drm_type"]):
            domain = parsed.netloc.lower()
            for key, endpoint in self._learned_token_endpoints.items():
                if key in domain:
                    channel.token_source = f"{parsed.scheme}://{parsed.netloc}{endpoint}"
                    break

        return protection_info

    def check_token_expiry(self, url: str, buffer_seconds: int = 60) -> Tuple[bool, Optional[int], Optional[str]]:
        """Check if a URL token has expired.

        Returns (is_expired, expiry_timestamp, token_type).
        """
        parsed = urllib.parse.urlparse(url)
        query = parsed.query
        now = int(time.time())

        # Akamai EdgeAuth Token
        if "hdnts=" in query or "__token__=" in query:
            match = self.AKAMAI_EXP_PATTERN.search(query)
            if match:
                exp_ts = int(match.group(1))
                return (exp_ts <= (now + buffer_seconds)), exp_ts, "akamai_edge"
            return False, None, "akamai_edge"

        # Wowza WMS Auth Sign
        if "wmsauthsign=" in query.lower():
            return False, None, "wms_auth"

        # General timestamp query parameters
        for pat in self.QUERY_EXP_PATTERNS:
            match = pat.search(query)
            if match:
                exp_ts = int(match.group(1))
                # Validate reasonable epoch timestamp (within year 2020-2050)
                if 1577836800 <= exp_ts <= 2524608000:
                    return (exp_ts <= (now + buffer_seconds)), exp_ts, "timestamp_query"

        # Flussonic / Nimble tokens
        if "token=" in query.lower() or "sign=" in query.lower():
            return False, None, "secure_token"

        return False, None, None

    async def renew_channel_token(self, channel: Channel) -> bool:
        """Attempt to renew or refresh a stream's token or signed URL.

        Returns True if the channel URL was renewed, False otherwise.
        """
        self.detect_stream_protection(channel)

        # Strategy A: Use dedicated token_source endpoint
        if channel.token_source:
            try:
                headers = {}
                if channel.user_agent:
                    headers["User-Agent"] = channel.user_agent
                if channel.http_referrer:
                    headers["Referer"] = channel.http_referrer

                resp_text = await self.http.get_text(channel.token_source, headers=headers)
                if resp_text:
                    try:
                        data = json.loads(resp_text)
                        new_token = data.get("token") or data.get("auth") or data.get("url")
                        if new_token:
                            if new_token.startswith("http"):
                                channel.url = new_token
                            else:
                                sep = "&" if "?" in channel.url else "?"
                                channel.url = f"{channel.url.split('?')[0]}{sep}token={new_token}"
                            channel.is_active = True
                            self.detect_stream_protection(channel)
                            logger.info(f"Renewed token for '{channel.name}' via token source API")
                            return True
                    except json.JSONDecodeError:
                        clean_token = resp_text.strip()
                        if clean_token and len(clean_token) < 256:
                            sep = "&" if "?" in channel.url else "?"
                            channel.url = f"{channel.url.split('?')[0]}{sep}token={clean_token}"
                            channel.is_active = True
                            self.detect_stream_protection(channel)
                            return True
            except Exception as e:
                logger.debug(f"Failed to renew token from token_source for {channel.name}: {e}")

        # Strategy B: Re-request parent URL to capture dynamic redirect tokens
        try:
            headers = {}
            if channel.user_agent:
                headers["User-Agent"] = channel.user_agent
            if channel.http_referrer:
                headers["Referer"] = channel.http_referrer

            base_stream_url = channel.url.split("?")[0]
            is_up, status_code, ct = await self.http.check_url(channel.url, headers=headers)
            if is_up:
                return True

            # If 401 or 403, try base URL without query (in case token is optional or auto-redirects)
            if status_code in (401, 403) and "?" in channel.url:
                is_up_base, _, _ = await self.http.check_url(base_stream_url, headers=headers)
                if is_up_base:
                    channel.url = base_stream_url
                    channel.is_active = True
                    logger.info(f"Stripped expired token for '{channel.name}' - stream accessible directly")
                    return True
        except Exception as e:
            logger.debug(f"Stream renewal fallback failed for {channel.name}: {e}")

        return False

    async def refresh_channels(self, channels: List[Channel]) -> List[Channel]:
        """Scan all channels, analyze protection/DRM, and auto-refresh any expired tokens."""
        logger.info(f"Scanning {len(channels)} channels for Token & DRM protection...")
        protected_count = 0
        refreshed_count = 0

        for ch in channels:
            info = self.detect_stream_protection(ch)
            if info["has_token"] or info["drm_type"]:
                protected_count += 1
                if info["is_expired"]:
                    renewed = await self.renew_channel_token(ch)
                    if renewed:
                        refreshed_count += 1

        logger.info(
            f"Token & DRM Engine: {protected_count} protected streams detected, {refreshed_count} expired tokens refreshed."
        )
        return channels
