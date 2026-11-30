"""Proxy Pool Module - Smart Proxy & Rate Limiter
Manages a rotating proxy pool with rate limiting to prevent detection and
ensure continuous harvesting across multiple sources.
"""

import asyncio
import random
import time
from typing import Dict, List, Optional

from . import config


class ProxyNode:
    """Represents a single proxy server with health tracking."""

    def __init__(self, host: str, port: int, proxy_type: str = "http"):
        self.host = host
        self.port = port
        self.proxy_type = proxy_type.lower()
        self.last_used = 0
        self.success_count = 0
        self.fail_count = 0
        self.consecutive_failures = 0
        self.score = 100.0  # Overall quality score (0-100)
        self._tested = False

    @property
    def uri(self) -> str:
        """Get the proxy URI string."""
        return f"{self.proxy_type}://{self.host}:{self.port}"

    def health_score(self) -> float:
        """Calculate health based on success/fail ratio."""
        if self.success_count + self.fail_count == 0:
            return 100.0
        return (self.success_count * 10.0) / (self.success_count + self.fail_count)

    def record_success(self):
        """Record a successful proxy usage."""
        self.success_count += 1
        self.consecutive_failures = 0
        self.score = min(100.0, self.score + 5.0)
        self.last_used = time.time()

    def record_failure(self):
        """Record a failed proxy usage."""
        self.fail_count += 1
        self.consecutive_failures += 1
        self.score = max(0.0, self.score - 10.0)
        self.last_used = time.time()


class ProxyPool:
    """Manages a pool of proxies with automatic rotation and health scoring."""

    def __init__(self, proxies: Optional[List[Dict]] = None):
        self.proxies: List[ProxyNode] = []
        self._current_index = 0
        self.min_score_threshold = 30.0
        self.health_decay_rate = 0.95

        if proxies:
            self.load_proxies(proxies)

    def load_proxies(self, proxies: List[Dict]) -> None:
        """Load proxies from a list of dicts with host, port, type keys."""
        for p in proxies:
            node = ProxyNode(
                host=p.get("host", ""),
                port=p.get("port", 8080),
                proxy_type=p.get("type", "http"),
            )
            self.proxies.append(node)

        if self.proxies:
            self._rebuild_cycle()

    def _rebuild_cycle(self) -> None:
        """Rebuild the rotation cycle based on current proxy scores."""
        # Filter out proxies below threshold, sort by score descending
        valid = [p for p in self.proxies if p.score >= self.min_score_threshold]
        if not valid:
            valid = self.proxies  # Fall back to all if none meet threshold

        # Sort by score (best first) then randomize within same score
        valid.sort(key=lambda p: p.score, reverse=True)

        # Create a simple round-robin cycle
        self._pool = valid
        self._index = 0

    def get_proxy(self) -> Optional[Dict[str, str]]:
        """Get the best available proxy from the pool."""
        if not self.proxies:
            return None

        # Simple round-robin selection
        proxy = self._pool[self._index % len(self._pool)]
        self._index += 1

        # Update usage tracking
        proxy.record_success()

        return {
            "http": proxy.uri,
            "https": proxy.uri,
            "proxy_type": proxy.proxy_type,
        }

    def proxy_failure(self, proxy_uri: str):
        """Mark a proxy as failed."""
        for proxy in self.proxies:
            if proxy.uri == proxy_uri:
                proxy.record_failure()
                break

        # Rebuild cycle after failure to potentially skip bad proxies
        self._rebuild_cycle()

    def get_stats(self) -> Dict[str, any]:
        """Get pool statistics."""
        total = len(self.proxies)
        if total == 0:
            return {"total": 0, "active": 0, "average_score": 0}

        active = sum(1 for p in self.proxies if p.score >= self.min_score_threshold)
        avg_score = sum(p.score for p in self.proxies) / total

        return {
            "total": total,
            "active": active,
            "average_score": round(avg_score, 2),
            "min_threshold": self.min_score_threshold,
        }

    def add_proxy(self, host: str, port: int, proxy_type: str = "http"):
        """Add a single proxy to the pool."""
        node = ProxyNode(host=host, port=port, proxy_type=proxy_type)
        self.proxies.append(node)
        self._rebuild_cycle()


# Global instance
proxy_pool = None


def init_proxy_pool(proxies: Optional[List[Dict]] = None) -> ProxyPool:
    """Initialize the global proxy pool instance."""
    global proxy_pool
    proxy_pool = ProxyPool(proxies)
    return proxy_pool