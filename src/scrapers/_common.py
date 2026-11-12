from __future__ import annotations

from typing import Dict, Optional

import requests


def build_headers(config: Dict) -> Dict[str, str]:
    headers: Dict[str, str] = {}
    if isinstance(config, dict):
        headers.update(config.get("headers") or {})
    return headers


def http_get(url: str, *, timeout: float, headers: Optional[Dict[str, str]] = None) -> str:
    resp = requests.get(url, headers=headers, timeout=timeout)
    resp.raise_for_status()
    return resp.text


def normalize_m3u_url(line: str) -> str:
    return line.strip()
