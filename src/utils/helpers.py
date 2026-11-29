"""Common helper utilities."""

import re
import urllib.parse
from typing import Optional


def normalize_url(url: str) -> str:
    """Normalize URL by stripping trailing slashes and common tracking query params."""
    try:
        parsed = urllib.parse.urlparse(url)
        # Keep essential query params for streams (tokens, signatures)
        # Drop only standard analytics params
        query_pairs = urllib.parse.parse_qsl(parsed.query)
        filtered_pairs = [
            (k, v) for k, v in query_pairs
            if not k.startswith("utm_") and k not in ("fbclid", "gclid", "_ga")
        ]
        new_query = urllib.parse.urlencode(filtered_pairs)
        clean_url = urllib.parse.urlunparse((
            parsed.scheme,
            parsed.netloc,
            parsed.path.rstrip("/"),
            parsed.params,
            new_query,
            "",  # drop fragment
        ))
        return clean_url
    except Exception:
        return url.strip()


def extract_domain(url: str) -> str:
    """Extract domain from URL."""
    try:
        parsed = urllib.parse.urlparse(url)
        return parsed.netloc.lower()
    except Exception:
        return ""


def clean_channel_name(name: str) -> str:
    """Clean and normalize channel name."""
    # Remove common clutter
    name = re.sub(r"\[.*?\]|\(.*?\)", "", name)  # remove [HD], (720p) etc
    name = re.sub(r"\b(HD|FHD|SD|4K|1080p|720p|Live|TV|Channel)\b", "", name, flags=re.IGNORECASE)
    name = re.sub(r"\s+", " ", name).strip()
    return name


def detect_language_from_name(name: str) -> str:
    """Detect channel language from its name."""
    name_lower = name.lower()

    # Bangla keywords
    bangla_keywords = [
        "bangla", "bd", "btv", "somoy", "ntv", "atn", "channel i", "ekattor",
        "jamuna", "boishakhi", "desh", "maasranga", "independent", "dbc",
        "mohona", "asian", "channel 24", "bijoy", "banglavision", "gazi",
        "saatv", "t sports", "duronto", "nagorik", "ananda", "channel9",
    ]
    for kw in bangla_keywords:
        if kw in name_lower:
            return "bangla"

    # Hindi keywords
    hindi_keywords = [
        "hindi", "dd ", "aaj tak", "zee", "star", "colors", "sony", "sab",
        "ndtv india", "abp news", "india tv", "news18", "republic bharat",
        "bharat", "samachar", "sansad", "doordarshan", "bhojpuri",
    ]
    for kw in hindi_keywords:
        if kw in name_lower:
            return "hindi"

    # Default to English
    return "english"


def detect_category_from_name(name: str) -> str:
    """Detect channel category from its name."""
    name_lower = name.lower()

    if any(k in name_lower for k in ["news", "khabor", "samachar", "24", "times", "today"]):
        return "news"
    if any(k in name_lower for k in ["sports", "cricket", "football", "khela", "espn", "ten"]):
        return "sports"
    if any(k in name_lower for k in ["music", "song", "gaan", "sangeet", "mtv", "zing", "9xm"]):
        return "music"
    if any(k in name_lower for k in ["kids", "children", "cartoon", "shishu", "pogo", "nick"]):
        return "kids"
    if any(k in name_lower for k in ["quran", "islam", "peace", "dharma", "puja", "bhakti"]):
        return "religious"
    if any(k in name_lower for k in ["radio", "fm", "audio"]):
        return "radio"
    if any(k in name_lower for k in ["discovery", "nat geo", "history", "science", "animal"]):
        return "documentary"

    return "entertainment"
