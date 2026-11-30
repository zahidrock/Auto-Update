# -*- coding: utf-8 -*-
"""
Validator Module - Stream & Link Quality Analyzer

Validates stream URLs and checks bandwidth, resolution, DRM status, and health.
"""
from __future__ import annotations

import asyncio
import aiohttp
import logging
import random
import re
from typing import Dict, Any, Optional
from datetime import datetime

from . import config
from .security import security_sanitizer

logger = logging.getLogger(__name__)


class StreamValidator:
    """Validates and analyzes stream quality and health."""

    def __init__(self):
        self.session_timeout = config.VALIDATE_TIMEOUT

    async def validate_url(self, url: str) -> Dict[str, Any]:
        result = {
            "url": url,
            "valid": False,
            "resolution": None,
            "bitrate": 0,
            "is_live": False,
            "drm_protected": False,
            "drm_token": "",
            "quality_score": 0,
            "error": None
        }
        try:
            headers = {
                "User-Agent": random.choice(config.USER_AGENTS),
                "Accept": "*/*",
                "Range": "bytes=0-1024"
            }
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.session_timeout)) as session:
                async with session.get(url, headers=headers, allow_redirects=True, timeout=self.session_timeout) as resp:
                    result["status_code"] = resp.status
                    result["headers"] = dict(resp.headers)

                    if resp.status == 200:
                        result["valid"] = True
                        result["is_live"] = resp.headers.get("Content-Type", "").startswith("video/") or resp.headers.get("Content-Type", "").startswith("application/")

                        content_type = resp.headers.get("Content-Type", "")
                        if "application/vnd.apple.mpegurl" in content_type or url.lower().endswith(".m3u8"):
                            result["resolution"] = await self._probe_m3u8(url)
                            result["quality_score"] = self._calculate_score_from_resolution(result["resolution"])
                        elif "application/dash+xml" in content_type or url.lower().endswith(".mpd"):
                            result["resolution"] = await self._probe_dash(url)
                            result["quality_score"] = self._calculate_score_from_resolution(result["resolution"])
                        else:
                            content_length = resp.headers.get("Content-Length")
                            if content_length:
                                size_kb = int(content_length) / 1024
                                result["bitrate"] = min(int(size_kb * 10), 50000)
                                result["quality_score"] = self._bitrate_to_score(size_kb)

                    result["drm_protected"] = bool(resp.headers.get("X-DRM-Protected", "")) or \
                                               any(x in url.upper() for x in ["WIDEVINE", "PLAYREADY", "FAIRPLAY"])

                    if result["drm_protected"]:
                        result["drm_token"] = resp.headers.get("X-License-URL", "") or resp.headers.get("Authorization", "")

        except asyncio.TimeoutError:
            result["error"] = "Request timed out"
        except aiohttp.ClientConnectorError as e:
            result["error"] = f"Connection error: {str(e)[:80]}"
        except Exception as e:
            result["error"] = f"Unexpected error: {str(e)[:80]}"

        if result["valid"] and result.get("code_content"):
            safe, threats = security_sanitizer.scan_code(result["code_content"])
            if not safe:
                result["valid"] = False
                result["error"] = f"Security threat detected: {threats[0]}"

        if result["valid"]:
            result["quality_score"] = max(result.get("quality_score", 0), self._final_quality_assessment(result))

        return result

    async def _probe_m3u8(self, url: str) -> Optional[str]:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.session_timeout)) as session:
                async with session.get(url, timeout=8) as resp:
                    content = await resp.text()
                    resolutions = re.findall(r'RESOLUTION\s*:\s*(\d+x\d+)', content)
                    if resolutions:
                        return resolutions[0]
                    bandwidths = re.findall(r'EXT-X-STREAM-INF[^\n]*BANDWIDTH\s*:\s*(\d+)', content)
                    if bandwidths:
                        bandwidth = int(bandwidths[0])
                        return self._bandwidth_to_res(bandwidth)
        except Exception:
            pass
        return None

    async def _probe_dash(self, url: str) -> Optional[str]:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.session_timeout)) as session:
                async with session.get(url, timeout=8) as resp:
                    content = await resp.text()
                    bandwidths = re.findall(r'Bandwidth\s*:\s*(\d+)', content)
                    if bandwidths:
                        bandwidth = int(bandwidths[0])
                        return self._bandwidth_to_res(bandwidth)
        except Exception:
            pass
        return None

    @staticmethod
    def _bandwidth_to_res(bandwidth: int) -> str:
        if bandwidth >= 8_000_000:
            return "1080p"
        elif bandwidth >= 5_000_000:
            return "720p"
        elif bandwidth >= 3_000_000:
            return "480p"
        elif bandwidth >= 1_500_000:
            return "360p"
        else:
            return "240p"

    def _bitrate_to_score(self, bitrate_kb: float) -> float:
        if bitrate_kb >= 15000:
            return 100.0
        elif bitrate_kb >= 8000:
            return 85.0
        elif bitrate_kb >= 5000:
            return 75.0
        elif bitrate_kb >= 3000:
            return 65.0
        elif bitrate_kb >= 2000:
            return 55.0
        elif bitrate_kb >= 1000:
            return 45.0
        elif bitrate_kb >= 500:
            return 35.0
        return 25.0

    def _final_quality_assessment(self, result: Dict) -> float:
        score = 50.0
        if result.get("is_live"):
            score += 20.0
        if result.get("drm_protected"):
            score -= 10.0
        if result.get("status_code") == 200:
            score += 15.0
        elif result.get("status_code") in (301, 302, 307, 308):
            score += 5.0
        if not result.get("error"):
            score += 10.0
        else:
            score -= 20.0
        return max(0.0, min(100.0, score))

    @staticmethod
    def _calculate_score_from_resolution(resolution: Optional[str]) -> float:
        """Convert a parsed WxH resolution into a simple quality score."""
        if not resolution:
            return 0.0
        try:
            width, height = (int(part) for part in resolution.lower().split("x", 1))
        except (TypeError, ValueError):
            return 0.0
        if height >= 2160:
            return 100.0
        if height >= 1080:
            return 90.0
        if height >= 720:
            return 75.0
        if height >= 480:
            return 55.0
        if height >= 360:
            return 40.0
        return 25.0
