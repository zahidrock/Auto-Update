"""Async HTTP client with retry, timeout, user-agent rotation, and rate limiting."""

import asyncio
import random
from typing import Dict, Optional, Tuple
import aiohttp
from src.utils.logger import logger
from src.utils.user_agents import get_random_user_agent


class HttpClient:
    """Robust async HTTP client for scraping and validation."""

    def __init__(self, timeout: int = 10, max_retries: int = 3):
        self.timeout = aiohttp.ClientTimeout(total=timeout)
        self.max_retries = max_retries
        self._session: Optional[aiohttp.ClientSession] = None

    async def get_session(self) -> aiohttp.ClientSession:
        """Get or create aiohttp session."""
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(
                ssl=False,  # Ignore SSL errors for streaming CDNs
                limit=100,  # Max concurrent connections
                ttl_dns_cache=300,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=self.timeout,
            )
        return self._session

    async def close(self):
        """Close the underlying session."""
        if self._session and not self._session.closed:
            await self._session.close()

    def _default_headers(self, custom: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        """Generate headers with rotated User-Agent."""
        headers = {
            "User-Agent": get_random_user_agent(),
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9,bn;q=0.8,hi;q=0.7",
            "Connection": "keep-alive",
        }
        if custom:
            headers.update(custom)
        return headers

    async def get_text(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        referrer: Optional[str] = None,
    ) -> Optional[str]:
        """Fetch URL content as text with retry logic."""
        session = await self.get_session()
        req_headers = self._default_headers(headers)
        if referrer:
            req_headers["Referer"] = referrer

        for attempt in range(1, self.max_retries + 1):
            try:
                async with session.get(url, headers=req_headers, allow_redirects=True) as resp:
                    if resp.status == 200:
                        return await resp.text(errors="ignore")
                    logger.debug(f"GET {url} returned status {resp.status} (attempt {attempt})")
            except Exception as e:
                logger.debug(f"GET {url} error: {e} (attempt {attempt})")

            if attempt < self.max_retries:
                await asyncio.sleep(random.uniform(0.5, 1.5))

        return None

    async def get_json(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
    ) -> Optional[dict]:
        """Fetch URL content as JSON."""
        session = await self.get_session()
        req_headers = self._default_headers(headers)
        req_headers["Accept"] = "application/json"

        for attempt in range(1, self.max_retries + 1):
            try:
                async with session.get(url, headers=req_headers, allow_redirects=True) as resp:
                    if resp.status == 200:
                        return await resp.json()
            except Exception as e:
                logger.debug(f"GET JSON {url} error: {e} (attempt {attempt})")

            if attempt < self.max_retries:
                await asyncio.sleep(random.uniform(0.5, 1.5))

        return None

    async def check_url(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
    ) -> Tuple[bool, int, Optional[str]]:
        """Fast HEAD/GET check to see if URL is responsive and return content-type."""
        session = await self.get_session()
        req_headers = self._default_headers(headers)

        # Try HEAD first
        try:
            async with session.head(url, headers=req_headers, allow_redirects=True) as resp:
                content_type = resp.headers.get("Content-Type", "")
                if resp.status in (200, 206, 302, 301):
                    return True, resp.status, content_type
        except Exception:
            pass

        # Fallback to GET with small range
        try:
            req_headers["Range"] = "bytes=0-1024"
            async with session.get(url, headers=req_headers, allow_redirects=True) as resp:
                content_type = resp.headers.get("Content-Type", "")
                if resp.status in (200, 206):
                    return True, resp.status, content_type
                return False, resp.status, content_type
        except Exception:
            return False, 0, None
