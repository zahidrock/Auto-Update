from __future__ import annotations

from typing import Dict, List, Set


def normalize_url(url: str) -> str:
    # Minimal normalization: strip spaces. Extend later if needed.
    return url.strip()


def dedupe_by_url(channels: List[Dict], *, url_key: str = "url") -> List[Dict]:
    seen: Set[str] = set()
    out: List[Dict] = []
    for c in channels:
        url = c.get(url_key)
        if not url:
            continue
        u = normalize_url(str(url))
        if u in seen:
            continue
        seen.add(u)
        c2 = dict(c)
        c2[url_key] = u
        out.append(c2)
    return out
