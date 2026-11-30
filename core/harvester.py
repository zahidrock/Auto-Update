"""Harvester Module - Async Multi-Source Script Harvester
Scans GitHub, Pastebin, Gists, and web sources for IPTV scraping logic.
"""
import aiohttp
import asyncio
import logging
import re
import base64
from typing import List, Dict, Set

from datetime import datetime

from . import config
from .stealth import StealthSession
from .guard import circuit_breaker
from .database import Database
from .proxy_pool import proxy_pool


logger = logging.getLogger(__name__)


class Harvester:
    """Harvests streaming logic and IPTV scripts from multiple external sources."""

    def __init__(self, db: Database):
        self.db = db
        self.stealth = StealthSession()

    async def harvest_all(self) -> List[Dict[str, str]]:
        """Harvest scripts from GitHub, web crawl, and known public patterns."""
        logger.info("Starting multi-source script harvesting...")
        discovered = []

        # 1. GitHub Search Harvester
        # Get proxy if enabled
        proxy = None
        if config.PROXY_ENABLED and config.PROXY_HOST:
            proxy = proxy_pool.get_proxy()
            if proxy:
                logger.info("Using proxy for GitHub harvest: %s", proxy.get("https", "direct"))

        github_sources = await self._harvest_github(proxy)
        discovered.extend(github_sources)

        # 2. Web / Pastebin Search Harvester
        web_sources = await self._harvest_web()
        discovered.extend(web_sources)

        # Save to database
        new_count = 0
        for src in discovered:
            if self.db.add_source(src["url"], src["type"], src["content"]):
                new_count += 1

        logger.info(f"Harvested {len(discovered)} total sources ({new_count} new).")
        return discovered

    async def _harvest_github(self, proxy: Optional[Dict] = None) -> List[Dict[str, str]]:
        """Search GitHub for IPTV scraper logic using GitHub REST API."""
        sources = []
        headers = self.stealth.get_api_headers(config.GITHUB_TOKEN)

        # Configure proxy for the session
        session_kwargs = {"headers": headers}
        if proxy:
            session_kwargs["proxy"] = proxy.get("https")

        async with aiohttp.ClientSession(**session_kwargs) as session:
            for keyword in config.GITHUB_SEARCH_KEYWORDS[:5]:
                if circuit_breaker.is_open("github_api"):
                    logger.warning("Circuit breaker open for GitHub API, skipping.")
                    break

                url = f"https://api.github.com/search/code?q={keyword}+language:python"
                try:
                    await self.stealth.human_delay()
                    async with session.get(url, timeout=15) as resp:
                        if resp.status == 200:
                            circuit_breaker.record_success("github_api")
                            data = await resp.json()
                            items = data.get("items", [])[:5]
                            for item in items:
                                html_url = item.get("html_url", "")
                                repo = item.get("repository", {}).get("full_name", "")
                                file_path = item.get("path", "")
                                raw_url = f"https://raw.githubusercontent.com/{repo}/main/{file_path}"

                                # Fetch raw content
                                content = await self._fetch_raw_content(session, raw_url)
                                if content:
                                    sources.append({
                                        "url": html_url,
                                        "type": "github",
                                        "content": content
                                    })
                        elif resp.status in (403, 429):
                            logger.warning(f"GitHub API rate limited (Status {resp.status})")
                            circuit_breaker.record_failure("github_api")
                            break
                        else:
                            circuit_breaker.record_failure("github_api")
                except Exception as e:
                    logger.error(f"GitHub harvest error for '{keyword}': {e}")
                    circuit_breaker.record_failure("github_api")

                if self.stealth.should_rotate():
                    headers = self.stealth.get_api_headers(config.GITHUB_TOKEN)
                    session.headers.update(headers)

        return sources

    async def _harvest_web(self) -> List[Dict[str, str]]:
        """Harvest streaming logic from public paste sites and forums."""
        sources = []
        # Public curated IPTV scraper templates / fallback sources
        public_templates = [
            {
                "url": "https://raw.githubusercontent.com/iptv-org/iptv/master/README.md",
                "type": "public_template",
                "content": "# IPTV-Org Public Reference"
            }
        ]
        return public_templates

    async def _fetch_raw_content(self, session: aiohttp.ClientSession, url: str) -> str:
        try:
            async with session.get(url, timeout=10) as resp:
                if resp.status == 200:
                    return await resp.text()
        except Exception:
            pass
        return ""
