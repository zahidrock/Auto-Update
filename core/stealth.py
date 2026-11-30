"""
Stealth Module - Anti-Detection & Stealth Mimicry
Rotates user agents, adds human-like delays, and mimics browser fingerprints.
"""
import random
import time
import asyncio
from typing import Dict, Any

from . import config


class StealthSession:
    """Provides stealth headers and human-like behavior for requests."""

    def __init__(self):
        self.user_agent = random.choice(config.USER_AGENTS)
        self.request_count = 0

    def get_headers(self) -> Dict[str, str]:
        """Generate randomized browser-like headers."""
        return {
            "User-Agent": self.user_agent,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
            "Accept-Language": random.choice(["en-US,en;q=0.9", "en-GB,en;q=0.8", "bn-BD,en;q=0.7"]),
            "Accept-Encoding": "gzip, deflate, br",
            "Connection": "keep-alive",
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "none",
            "Sec-Fetch-User": "?1",
            "Cache-Control": "max-age=0",
        }

    def rotate_identity(self):
        """Rotate the user agent (fingerprint change)."""
        self.user_agent = random.choice(config.USER_AGENTS)
        self.request_count = 0

    async def human_delay(self):
        """Simulate human-like delay between requests."""
        delay = random.uniform(config.REQUEST_DELAY_MIN, config.REQUEST_DELAY_MAX)
        await asyncio.sleep(delay)

    def should_rotate(self) -> bool:
        """Rotate identity every N requests to avoid pattern detection."""
        self.request_count += 1
        if self.request_count >= random.randint(20, 50):
            self.rotate_identity()
            return True
        return False

    def get_api_headers(self, token: str = "") -> Dict[str, str]:
        """Headers for API requests (GitHub etc)."""
        headers = {"User-Agent": self.user_agent, "Accept": "application/vnd.github+json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return headers
