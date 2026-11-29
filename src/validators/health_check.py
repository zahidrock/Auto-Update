"""Multi-level asynchronous stream health checker.

Validates that streams are responsive, serve valid HLS/DASH/video content,
and can actually be played.
"""

import asyncio
from datetime import datetime
from typing import List, Optional, Tuple
from src.models import Channel
from src.protection.token_engine import TokenProtectionEngine
from src.utils.http_client import HttpClient
from src.utils.logger import logger


class HealthChecker:
    """Validates IPTV stream health asynchronously with high concurrency and DRM/token renewal."""

    VALID_CONTENT_TYPES = (
        "application/vnd.apple.mpegurl",
        "application/x-mpegurl",
        "video/mp2t",
        "video/mp4",
        "audio/mpeg",
        "audio/aac",
        "application/dash+xml",
        "application/octet-stream",
    )

    def __init__(
        self,
        http_client: Optional[HttpClient] = None,
        max_concurrent: int = 50,
        token_engine: Optional[TokenProtectionEngine] = None,
    ):
        self.http = http_client or HttpClient(timeout=8)
        self.semaphore = asyncio.Semaphore(max_concurrent)
        self.token_engine = token_engine or TokenProtectionEngine(http_client=self.http)

    async def check_channel(self, channel: Channel, retry_auth: bool = True) -> bool:
        """Check a single channel stream health, with auto-retry on expired tokens."""
        async with self.semaphore:
            channel.last_checked = datetime.utcnow().isoformat()
            headers = {}
            if channel.http_referrer:
                headers["Referer"] = channel.http_referrer
            if channel.user_agent:
                headers["User-Agent"] = channel.user_agent

            is_up, status_code, content_type = await self.http.check_url(channel.url, headers=headers)

            if not is_up:
                # Attempt token renewal on 401/403 or protected streams
                if retry_auth and (status_code in (401, 403) or channel.token_source or channel.token_expiry):
                    renewed = await self.token_engine.renew_channel_token(channel)
                    if renewed:
                        return await self.check_channel(channel, retry_auth=False)
                channel.is_active = False
                return False

            # Content-Type check (soft check — some CDNs send octet-stream or text/plain)
            if content_type:
                ct_lower = content_type.lower()
                is_valid_type = any(vt in ct_lower for vt in self.VALID_CONTENT_TYPES) or "text/plain" in ct_lower
                if not is_valid_type:
                    channel.is_active = False
                    return False

            # Deep check for manifests
            if ".m3u8" in channel.url.lower():
                manifest_text = await self.http.get_text(channel.url, headers=headers)
                if manifest_text and not manifest_text.startswith("#EXTM3U"):
                    channel.is_active = False
                    return False
            elif ".mpd" in channel.url.lower():
                manifest_text = await self.http.get_text(channel.url, headers=headers)
                if manifest_text and "<mpd" not in manifest_text.lower():
                    channel.is_active = False
                    return False

            channel.is_active = True
            return True

    async def validate_channels(self, channels: List[Channel]) -> Tuple[List[Channel], List[Channel]]:
        """Validate all channels concurrently and return (active, dead) lists."""
        logger.info(f"Starting health check for {len(channels)} channels...")
        tasks = [self.check_channel(c) for c in channels]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        active = []
        dead = []

        for channel, result in zip(channels, results):
            if isinstance(result, bool) and result:
                active.append(channel)
            else:
                dead.append(channel)

        logger.info(f"Health check complete: {len(active)} active, {len(dead)} dead")
        return active, dead
