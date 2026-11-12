from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict, List, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests


@dataclass(frozen=True)
class HealthResult:
    url: str
    alive: bool
    status_code: int | None
    elapsed_ms: float | None


def _check_one(url: str, *, timeout: float, headers: Dict[str, str] | None = None) -> HealthResult:
    start = time.perf_counter()
    try:
        r = requests.get(url, headers=headers, timeout=timeout, stream=True)
        elapsed = (time.perf_counter() - start) * 1000
        return HealthResult(url=url, alive=True, status_code=r.status_code, elapsed_ms=elapsed)
    except requests.RequestException:
        elapsed = (time.perf_counter() - start) * 1000
        return HealthResult(url=url, alive=False, status_code=None, elapsed_ms=elapsed)


def health_check_channels(
    channels: List[Dict],
    *,
    enabled: bool,
    timeout_per_link: float,
    concurrent_requests: int,
    retry_attempts: int,
    user_agent: str | None = None,
) -> Tuple[List[Dict], Dict[str, HealthResult]]:
    if not enabled:
        return channels, {}

    headers = {}
    if user_agent:
        headers["User-Agent"] = user_agent

    # Unique URLs to check
    urls = sorted({c["url"] for c in channels if c.get("url")})

    results: Dict[str, HealthResult] = {}

    def run(url: str) -> HealthResult:
        last = None
        for _ in range(max(1, retry_attempts)):
            last = _check_one(url, timeout=timeout_per_link, headers=headers)
            if last.alive:
                return last
        return last

    with ThreadPoolExecutor(max_workers=int(concurrent_requests)) as ex:
        fut_map = {ex.submit(run, url): url for url in urls}
        for fut in as_completed(fut_map):
            res = fut.result()
            results[res.url] = res

    optimized: List[Dict] = []
    for c in channels:
        url = c.get("url")
        if not url:
            continue
        res = results.get(url)
        if res and res.alive:
            c2 = dict(c)
            c2["health"] = {
                "alive": True,
                "status_code": res.status_code,
                "elapsed_ms": res.elapsed_ms,
            }
            optimized.append(c2)
    return optimized, results
