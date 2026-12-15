"""
TestBot Unified Auto-Update & Intelligent IPTV Engine (V4.5 - Smart Channel Intelligence)
"""
from __future__ import annotations

import difflib
import json
import os
import re
import ssl
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

# Core State & Output Paths
DISCOVERED_SOURCES_JSON = Path(os.getenv("DISCOVERED_SOURCES_JSON", "discovered_sources.json"))
SYNTH_ENDPOINTS_JSON = Path(os.getenv("SYNTH_ENDPOINTS_JSON", "synthesized_endpoints.json"))
SYNTH_VERIFIED_STREAMS_JSON = Path(os.getenv("SYNTH_VERIFIED_STREAMS_JSON", "synthesized_verified_streams.json"))
SOURCE_HEALTH_JSON = Path(os.getenv("SOURCE_HEALTH_JSON", "source_health.json"))
SOURCE_HISTORY_JSON = Path(os.getenv("SOURCE_HISTORY_JSON", "source_history.json"))
SOURCE_INTELLIGENCE_JSON = Path(os.getenv("SOURCE_INTELLIGENCE_JSON", "source_intelligence.json"))
CHANNEL_INTELLIGENCE_JSON = Path(os.getenv("CHANNEL_INTELLIGENCE_JSON", "channel_intelligence.json"))
FAILURE_STATE_JSON = Path(os.getenv("SOURCE_FAILURE_STATE_JSON", "source_failure_state.json"))
RECOVERY_QUEUE_JSON = Path(os.getenv("CHANNEL_RECOVERY_QUEUE_JSON", "channel_recovery_queue.json"))
DISCOVERED_IMPORTED_M3U = Path(os.getenv("DISCOVERED_IMPORTED_M3U", "discovered_imported.m3u"))
PERFORMANCE_HISTORY_JSON = Path(os.getenv("PERFORMANCE_HISTORY_JSON", "performance_history.json"))
PERFORMANCE_DASHBOARD_JSON = Path(os.getenv("PERFORMANCE_DASHBOARD_JSON", "performance_dashboard.json"))
PERFORMANCE_DASHBOARD_MD = Path(os.getenv("PERFORMANCE_DASHBOARD_MD", "dashboard.md"))
DOMAIN_HEADERS_JSON = Path(os.getenv("DOMAIN_HEADERS_JSON", "domain_headers.json"))
ROTATION_STATE_JSON = Path(os.getenv("SOURCE_ROTATION_STATE_JSON", "source_rotation_state.json"))
REGRESSION_REPORT_JSON = Path(os.getenv("REGRESSION_REPORT_JSON", "regression_report.json"))

# Process exit codes (GitHub Actions treats any non-zero code as a failed step)
EXIT_OK = 0
EXIT_REGRESSION_FAILED = 2

# Comma separated regression checks that only warn instead of failing the run
# (default: empty -> every check is a hard failure).
REGRESSION_SOFT_CHECKS: Set[str] = {
    c.strip() for c in os.getenv("REGRESSION_SOFT_CHECKS", "").split(",") if c.strip()
}

MASTER_PLAYLIST_M3U = Path(os.getenv("MASTER_PLAYLIST_M3U", "playlist.m3u"))
LAST_GOOD_PLAYLIST_M3U = Path(os.getenv("LAST_GOOD_PLAYLIST_M3U", "playlist.last_good.m3u"))
CUSTOM_PLAYLIST_M3U = Path(os.getenv("CUSTOM_PLAYLIST_M3U", "custom_playlist.m3u"))
ALL_BD_OTT_PLAYLIST_M3U = Path(os.getenv("ALL_BD_OTT_PLAYLIST_M3U", "bd_all_ott_playlist.m3u")).resolve()
CUSTOM_CHANNELS_TXT = Path(os.getenv("CUSTOM_CHANNELS_TXT", "custom_channels.txt"))
CUSTOM_CHANNELS_JSON = Path(os.getenv("CUSTOM_CHANNELS_JSON", "custom_channels.json"))
UNMATCHED_SUGGESTIONS_TXT = Path(os.getenv("UNMATCHED_SUGGESTIONS_TXT", "custom_unmatched_suggestions.txt"))
SNAPSHOT_DIR = Path(os.getenv("SNAPSHOT_DIR", ".pruner_snapshots"))
VERIFY_STATE_JSON = Path(os.getenv("VERIFY_STATE_JSON", "verify_state.json"))
VERIFIED_POOL_JSON = Path(os.getenv("VERIFIED_POOL_JSON", "verified_pool.json"))

# Guardrails & Tuning
MIN_KEEP_RATIO = float(os.getenv("MIN_KEEP_RATIO", "0.75"))
MIN_IDENTITY_KEEP_RATIO = float(os.getenv("MIN_IDENTITY_KEEP_RATIO", "0.70"))
MIN_CATEGORY_KEEP_RATIO = float(os.getenv("MIN_CATEGORY_KEEP_RATIO", "0.65"))
HTTP_TIMEOUT = max(3.0, min(25.0, float(os.getenv("HTTP_TIMEOUT", "4.0"))))
MAX_WORKERS = max(4, min(24, int(os.getenv("UPDATE_WORKERS", "12"))))
MAX_VERIFY_STREAMS = max(20, min(5000, int(os.getenv("MAX_VERIFY_STREAMS", "2000"))))
HOST_FAILURE_THRESHOLD = max(2, int(os.getenv("HOST_FAILURE_THRESHOLD", "4")))
RATE_LIMIT_COOLDOWN_SEC = max(5.0, float(os.getenv("RATE_LIMIT_COOLDOWN_SEC", "15.0")))
MAX_BACKUPS_PER_CHANNEL = max(1, min(9, int(os.getenv("MAX_BACKUPS_PER_CHANNEL", "5"))))
CHANNEL_FAIL_THRESHOLD = max(1, min(10, int(os.getenv("CHANNEL_FAIL_THRESHOLD", "3"))))
MAX_HISTORY_EVENTS_PER_CHANNEL = max(5, int(os.getenv("MAX_HISTORY_EVENTS_PER_CHANNEL", "25")))
MAX_UPTIME_HISTORY_LEN = max(10, min(200, int(os.getenv("MAX_UPTIME_HISTORY_LEN", "50"))))

# Verified pool TTL (seconds) - how long a verified stream stays in the pool without re-verification
# Default 72 hours (3 days) to accommodate less frequent pipeline runs
VERIFIED_POOL_TTL_SEC = max(3600, int(os.getenv("VERIFIED_POOL_TTL_SEC", str(72 * 3600))))

ROTATION_BATCH_SIZE = max(10, int(os.getenv("ROTATION_BATCH_SIZE", "45")))
FAILED_RETEST_QUOTA = max(5, int(os.getenv("FAILED_RETEST_QUOTA", "15")))

# Fair discovery / rotation tuning
NEW_DOMAIN_QUOTA = max(0, int(os.getenv("NEW_DOMAIN_QUOTA", "8")))
STALE_RECHECK_QUOTA = max(0, int(os.getenv("STALE_RECHECK_QUOTA", "10")))
STALE_SOURCE_AGE_SEC = max(3600, int(os.getenv("STALE_SOURCE_AGE_SEC", str(7 * 24 * 3600))))
ROTATION_RESERVED_RATIO = min(0.9, max(0.1, float(os.getenv("ROTATION_RESERVED_RATIO", "0.6"))))
FAIR_PROBE_NEW_RESERVE_RATIO = min(0.8, max(0.0, float(os.getenv("FAIR_PROBE_NEW_RESERVE_RATIO", "0.20"))))
FAIR_PROBE_CARRYOVER_RATIO = min(0.8, max(0.0, float(os.getenv("FAIR_PROBE_CARRYOVER_RATIO", "0.35"))))
FAIR_PROBE_MAX_WEIGHT = max(1, min(8, int(os.getenv("FAIR_PROBE_MAX_WEIGHT", "4"))))

RECENT_VERIFIED_WINDOW_SEC = max(60, int(os.getenv("RECENT_VERIFIED_WINDOW_SEC", str(24 * 3600))))
# Curated list of known FAST premium brand identifiers (channel names/keywords)
FAST_PREMIUM_BRANDS: Set[str] = {
    "pluto tv", "tubi", "roku channel", "samsung tv plus", "viacom", "cbs news",
    "nbc news now", "abc news live", "fox soul", "stirr", "xumo", "peacock",
    "crackle", "pbs", "pbs kids", "weather channel", "newsmax", "newsy",
    "bloomberg", "cnbc", "msnbc", "cnn", "fox news", "abc news", "cbs news",
    "sky news", "euronews", "france 24", "dw", "rt", "al jazeera", "bbc",
    "rakuten tv", "viki", "crunchyroll", "funimation", "hidive", "retrocrush",
    "asiancrush", "midnight pulp", "con tv", "comet tv", "charge tv", "grit",
    "court tv", "true crime network", "quest", "this tv", "light tv", "buzzr",
    "get tv", "heroes & icons", "start tv", "movies!", "decaled", "bounce",
    "laff", "court tv mystery", "ion", "ion mystery", "ion plus", "defy tv",
    "newsy", "scripps news", "court tv", "true real", "discovery", "hgtv",
    "food network", "travel channel", "animal planet", "tlc", "investigation discovery",
    "motor trend", "science channel", "destination america", "american heroes channel",
    "cooking channel", "diy network", "great american country", "magnolia network",
    "own", "oxygen", "syfy", "usa", "e!", "bravo", "msnbc", "cnbc", "golf channel",
    "olympic channel", "nfl network", "nbc sports", "pac-12 network", "big ten network",
    "sec network", "acc network", "espn", "espn2", "espn3", "espnu", "espnews",
    "espn deportes", "sec network", "longhorn network", "pac-12 network",
    "acc network", "big ten network", "pac-12 network", "acc network",
}

# FAST Premium criteria (for reference/metadata)
FAST_PREMIUM_CRITERIA = os.getenv(
    "FAST_PREMIUM_CRITERIA",
    "Non-DRM playable stream (HLS/DASH/TS/Media) without auth/login wall; matched against curated FAST premium brand list",
)

STATE_TEMPORARY = "temporary_failure"
STATE_PERMANENT = "permanent_failure"
STATE_RETRY_PENDING = "retry_pending"
STATE_HEALTHY = "healthy"

TEMP_RETRY_BACKOFF_SEC: Tuple[int, ...] = (
    15 * 60,
    60 * 60,
    6 * 60 * 60,
    24 * 60 * 60,
    72 * 60 * 60,
)
MAX_TEMP_FAILURES_BEFORE_PERMANENT = max(2, int(os.getenv("MAX_TEMP_FAILURES_BEFORE_PERMANENT", "5")))
PERMANENT_RECOVERY_PROBE_INTERVAL_SEC = max(3600, int(os.getenv("PERMANENT_RECOVERY_PROBE_INTERVAL_SEC", str(7 * 24 * 3600))))
MAX_RETRY_PENDING_PER_RUN = max(10, int(os.getenv("MAX_RETRY_PENDING_PER_RUN", "250")))
MAX_RECOVERY_PROBES_PER_RUN = max(1, int(os.getenv("MAX_RECOVERY_PROBES_PER_RUN", "25")))

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

DEFAULT_DOMAIN_HEADER_PROFILES: Dict[str, Dict[str, str]] = {
    "aynaott.com": {"Referer": "https://aynaott.com/", "Origin": "https://aynaott.com"},
    "jagobd.com": {"Referer": "https://www.jagobd.com/", "Origin": "https://www.jagobd.com"},
    "toffeelive.com": {"Referer": "https://toffeelive.com/", "Origin": "https://toffeelive.com"},
    "bioscopelive.com": {"Referer": "https://www.bioscopelive.com/", "Origin": "https://www.bioscopelive.com"},
    "bongobd.com": {"Referer": "https://bongobd.com/", "Origin": "https://bongobd.com"},
    "tsports.com": {"Referer": "https://www.tsports.com/", "Origin": "https://www.tsports.com"},
    "rabbitholebd.com": {"Referer": "https://www.rabbitholebd.com/", "Origin": "https://www.rabbitholebd.com"},
}

MULTI_SOURCE_SEEDS: Dict[str, List[str]] = {
    "public_playlist_indexes": [
        "https://iptv-org.github.io/iptv/index.m3u",
        "https://iptv-org.github.io/iptv/countries/bd.m3u",
        "https://iptv-org.github.io/iptv/countries/in.m3u",
        "https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8",
    ],
    "public_json_apis": [
        "https://iptv-org.github.io/api/streams.json",
        "https://iptv-org.github.io/api/channels.json",
    ],
    "public_ott_endpoints": [
        "https://aynaott.com/",
        "https://www.jagobd.com/",
        "https://toffeelive.com/",
        "https://www.tsports.com/",
    ],
}

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

CATEGORY_PRIORITY_ORDER: List[str] = [
    "Bangladesh / News",
    "Bangladesh / Entertainment",
    "Bangladesh / Movies",
    "Bangladesh / Music",
    "India / Hindi Movies",
    "India / Hindi Music",
    "India / Entertainment",
    "India / News",
    "English / Movies",
    "English / Music",
    "Kids & Cartoon",
    "Sports",
    "Informative",
    "English / News",
    "English / Entertainment",
]

DEFAULT_ALLOWED_CATEGORIES: Set[str] = {c.lower() for c in CATEGORY_PRIORITY_ORDER}

DEFAULT_CUSTOM_TOP_CHANNELS: List[str] = [
    "Star Jalsha HD",
    "Zee Bangla HD",
    "Colors Bangla HD",
    "Jalsha Movies HD",
    "Jamuna TV",
    "Somoy TV",
    "Channel 24",
    "Ekattor TV",
    "NTV",
    "RTV",
    "ATN Bangla",
    "Deepto TV",
    "T Sports",
]

CHANNEL_CANONICAL_REGISTRY: Dict[str, Tuple[str, str, str]] = {
    "jamuna": ("jamuna", "Jamuna TV", "Bangladesh / News"),
    "jamuna tv": ("jamuna", "Jamuna TV", "Bangladesh / News"),
    "jamuna television": ("jamuna", "Jamuna TV", "Bangladesh / News"),
    "somoy": ("somoy", "Somoy TV", "Bangladesh / News"),
    "somoy tv": ("somoy", "Somoy TV", "Bangladesh / News"),
    "somoy television": ("somoy", "Somoy TV", "Bangladesh / News"),
    "ekattor": ("ekattor", "Ekattor TV", "Bangladesh / News"),
    "ekattor tv": ("ekattor", "Ekattor TV", "Bangladesh / News"),
    "71 tv": ("ekattor", "Ekattor TV", "Bangladesh / News"),
    "channel 24": ("channel 24", "Channel 24", "Bangladesh / News"),
    "channel24": ("channel 24", "Channel 24", "Bangladesh / News"),
    "news 24": ("news 24", "News 24", "Bangladesh / News"),
    "dbc": ("dbc news", "DBC News", "Bangladesh / News"),
    "dbc news": ("dbc news", "DBC News", "Bangladesh / News"),
    "independent": ("independent tv", "Independent TV", "Bangladesh / News"),
    "independent tv": ("independent tv", "Independent TV", "Bangladesh / News"),
    "atn news": ("atn news", "ATN News", "Bangladesh / News"),
    "ntv": ("ntv", "NTV", "Bangladesh / Entertainment"),
    "rtv": ("rtv", "RTV", "Bangladesh / Entertainment"),
    "atn bangla": ("atn bangla", "ATN Bangla", "Bangladesh / Entertainment"),
    "channel i": ("channel i", "Channel i", "Bangladesh / Entertainment"),
    "banglavision": ("banglavision", "Banglavision", "Bangladesh / Entertainment"),
    "bangla vision": ("banglavision", "Banglavision", "Bangladesh / Entertainment"),
    "maasranga": ("maasranga", "Maasranga TV", "Bangladesh / Entertainment"),
    "deepto": ("deepto", "Deepto TV", "Bangladesh / Entertainment"),
    "boishakhi": ("boishakhi", "Boishakhi TV", "Bangladesh / Entertainment"),
    "ekushey": ("ekushey", "Ekushey TV", "Bangladesh / Entertainment"),
    "ekushy": ("ekushey", "Ekushey TV", "Bangladesh / Entertainment"),
    "desh": ("desh tv", "Desh TV", "Bangladesh / Entertainment"),
    "nagorik": ("nagorik tv", "Nagorik TV", "Bangladesh / Entertainment"),
    "gaan bangla": ("gaan bangla", "Gaan Bangla", "Bangladesh / Music"),
    "duronto": ("duronto tv", "Duronto TV", "Kids & Cartoon"),
    "t sports": ("t sports", "T Sports", "Sports"),
    "tsports": ("t sports", "T Sports", "Sports"),
    "gtv": ("gtv", "GTV", "Sports"),
    "star jalsha": ("star jalsha", "Star Jalsha", "India / Entertainment"),
    "jalsha": ("star jalsha", "Star Jalsha", "India / Entertainment"),
    "zee bangla": ("zee bangla", "Zee Bangla", "India / Entertainment"),
    "colors bangla": ("colors bangla", "Colors Bangla", "India / Entertainment"),
    "sun bangla": ("sun bangla", "Sun Bangla", "India / Entertainment"),
    "sony aath": ("sony aath", "Sony Aath", "India / Entertainment"),
    "jalsha movies": ("jalsha movies", "Jalsha Movies", "India / Hindi Movies"),
    "zee bangla cinema": ("zee bangla cinema", "Zee Bangla Cinema", "India / Hindi Movies"),
    "zee cinema": ("zee cinema", "Zee Cinema", "India / Hindi Movies"),
    "star gold": ("star gold", "Star Gold", "India / Hindi Movies"),
    "sony max": ("sony max", "Sony Max", "India / Hindi Movies"),
    "9xm": ("9xm", "9XM", "India / Hindi Music"),
    "masti": ("mastiii", "Mastiii", "India / Hindi Music"),
    "mastiii": ("mastiii", "Mastiii", "India / Hindi Music"),
    "mtv beats": ("mtv beats", "MTV Beats", "India / Hindi Music"),
    "zing": ("zing", "Zing", "India / Hindi Music"),
    "hbo": ("hbo", "HBO", "English / Movies"),
    "star movies": ("star movies", "Star Movies", "English / Movies"),
    "sony pix": ("sony pix", "Sony PIX", "English / Movies"),
    "mtv": ("mtv", "MTV", "English / Music"),
    "vh1": ("vh1", "VH1", "English / Music"),
    "cartoon network": ("cartoon network", "Cartoon Network", "Kids & Cartoon"),
    "nick": ("nickelodeon", "Nickelodeon", "Kids & Cartoon"),
    "nickelodeon": ("nickelodeon", "Nickelodeon", "Kids & Cartoon"),
    "pogo": ("pogo", "Pogo", "Kids & Cartoon"),
    "disney": ("disney channel", "Disney Channel", "Kids & Cartoon"),
    "discovery": ("discovery", "Discovery Channel", "Informative"),
    "nat geo": ("nat geo", "National Geographic", "Informative"),
    "national geographic": ("nat geo", "National Geographic", "Informative"),
    "animal planet": ("animal planet", "Animal Planet", "Informative"),
}

URL_RE = re.compile(r"https?://[^\s'\"<>()\]]+", re.I)
DRM_MARKERS = ("widevine", "playready", "sample-aes", "cenc:default_kid", "keyformat=\"urn:uuid:")
HTML_MARKERS = (
    "<!doctype html", "<html", "<head", "<body", "<form", "<input",
    "<title>404", "<title>403", "<title>error", "not found", "page not found",
    "404 not found", "403 forbidden", "502 bad gateway", "503 service unavailable",
)
EXPIRED_MARKERS = (
    "token expired", "stream expired", "link expired", "url expired",
    "session expired", "expired token", "invalid token", "access denied",
    "unauthorized", "forbidden", "geo blocked", "geoblocked",
    "region locked", "sign in", "log in", "login required",
)
BLOCKED_CONTENT_TYPES = (
    "text/html", "application/xhtml+xml", "application/json",
    "text/json", "text/xml", "application/xml",
)
NON_MEDIA_EXTENSIONS = (
    ".html", ".htm", ".php", ".asp", ".aspx", ".jsp",
    ".css", ".js", ".png", ".jpg", ".jpeg", ".gif", ".webp",
    ".svg", ".ico", ".woff", ".woff2", ".ttf", ".eot", ".pdf", ".zip",
)


def log(msg: str) -> None:
    print(f"[AutoUpdateV4.5] {msg}", flush=True)


def format_utc_timestamp(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, path)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp_path.write_bytes(data)
    os.replace(tmp_path, path)


def atomic_write_json(path: Path, payload: Dict[str, Any], compact: bool = False) -> None:
    indent = None if compact else 2
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=indent, separators=(',', ':') if compact else None))


def load_json_dict(path: Path) -> Dict[str, Any]:
    try:
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception as exc:
        log(f"Failed reading {path}: {exc}")
    return {}


def load_domain_header_profiles() -> Dict[str, Dict[str, str]]:
    profiles: Dict[str, Dict[str, str]] = {k: dict(v) for k, v in DEFAULT_DOMAIN_HEADER_PROFILES.items()}
    custom = load_json_dict(DOMAIN_HEADERS_JSON)
    for dom, hdrs in custom.items():
        if isinstance(hdrs, dict):
            clean_dom = str(dom or "").strip().lower().lstrip(".")
            if clean_dom:
                base = profiles.get(clean_dom, {})
                base.update({str(hk): str(hv) for hk, hv in hdrs.items() if hk and hv})
                profiles[clean_dom] = base
    return profiles


DOMAIN_HEADERS = load_domain_header_profiles()


def _has_control_or_binary_chars(s: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in s)


def safe_urlparse(url: str) -> Optional[urllib.parse.ParseResult]:
    raw = (url or "").strip()
    if not raw or _has_control_or_binary_chars(raw):
        return None
    if "[" in raw and "]" not in raw:
        return None
    try:
        parsed = urllib.parse.urlparse(raw)
        _ = parsed.hostname
        _ = parsed.port
        return parsed
    except Exception:
        return None


def extract_domain(url: str) -> str:
    parsed = safe_urlparse(url)
    host = (parsed.hostname or "").lower() if parsed else ""
    return host[4:] if host.startswith("www.") else host


def get_headers_for_url(url: str, referer: Optional[str] = None) -> Dict[str, str]:
    headers: Dict[str, str] = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Connection": "close",
    }
    parsed = safe_urlparse(url)
    host = (parsed.hostname or "").lower() if parsed else ""
    if host:
        for dom_suffix, prof in DOMAIN_HEADERS.items():
            if host == dom_suffix or host.endswith("." + dom_suffix):
                headers.update(prof)
                break
    if referer and "Referer" not in headers:
        headers["Referer"] = referer
    return headers


def clean_url(raw_u: str, base_url: str = "") -> str:
    if not raw_u or not isinstance(raw_u, str) or _has_control_or_binary_chars(raw_u):
        return ""
    u = (
        raw_u.replace("\\/", "/")
        .replace("\\u002f", "/")
        .replace("\\u002F", "/")
        .strip()
        .strip("\"'")
        .rstrip(".,;)]}>")
    )
    if not u or u.startswith(("#", "javascript:", "data:", "mailto:")):
        return ""
    if u.startswith(("http://", "https://")):
        resolved = u
    elif base_url and safe_urlparse(base_url):
        resolved = urllib.parse.urljoin(base_url, u)
    else:
        return ""
    parsed = safe_urlparse(resolved)
    if not parsed or parsed.scheme not in ("http", "https") or not parsed.netloc:
        return ""
    return resolved


# =====================================================================
# I. MULTI-SOURCE DISCOVERY EXPANSION & K. DISCOVERY ROTATION ENGINE
# =====================================================================
def expand_multi_source_discovery(existing_discovery: Dict[str, Any]) -> Dict[str, Any]:
    merged = dict(existing_discovery or {})
    playlists = {clean_url(str(u)) for u in (merged.get("playlists") or []) if clean_url(str(u))}
    json_apis = {clean_url(str(u)) for u in (merged.get("json_api_streams") or []) if clean_url(str(u))}
    ott_roots = {clean_url(str(u)) for u in (merged.get("public_ott_endpoints") or []) if clean_url(str(u))}

    for u in MULTI_SOURCE_SEEDS["public_playlist_indexes"]:
        cu = clean_url(u)
        if cu:
            playlists.add(cu)

    for u in MULTI_SOURCE_SEEDS["public_json_apis"]:
        cu = clean_url(u)
        if cu:
            json_apis.add(cu)

    for u in MULTI_SOURCE_SEEDS["public_ott_endpoints"]:
        cu = clean_url(u)
        if cu:
            ott_roots.add(cu)

    merged["playlists"] = sorted(playlists)
    merged["json_api_streams"] = sorted(json_apis)
    merged["public_ott_endpoints"] = sorted(ott_roots)
    return merged


_SHARED_HOSTING_DOMAINS: Set[str] = {
    "raw.githubusercontent.com",
    "gist.githubusercontent.com",
    "github.com",
    "gitlab.com",
    "bitbucket.org",
}

_CARRYOVER_SOURCE_TYPES: Set[str] = {"last_good_carryover", "recovery_backup_pool"}


def _rot_num(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def source_domain(url: str) -> str:
    raw = str(url or "").strip()
    if not raw.lower().startswith(("http://", "https://")):
        return ""
    try:
        parts = urllib.parse.urlsplit(raw)
        host = (parts.hostname or "").lower()
    except ValueError:
        return ""
    if host.startswith("www."):
        host = host[4:]
    if host in _SHARED_HOSTING_DOMAINS:
        owner = next((seg for seg in parts.path.split("/") if seg), "")
        if owner:
            return f"{host}/{owner.lower()}"
    return host


def compute_source_priority(
    hist_rec: Optional[Dict[str, Any]],
    intel_rec: Optional[Dict[str, Any]],
    last_checked_ts: int,
    now_ts: int,
) -> float:
    hist_rec = hist_rec if isinstance(hist_rec, dict) else {}
    intel_rec = intel_rec if isinstance(intel_rec, dict) else {}

    score = _rot_num(hist_rec.get("trust_score"), 50.0) * 0.30
    runs = int(_rot_num(intel_rec.get("total_runs")))
    if runs > 0:
        success_rate = min(1.0, _rot_num(intel_rec.get("success_runs")) / runs)
        active = int(_rot_num(intel_rec.get("active_channels")))
        score += success_rate * 20.0
        score += min(20.0, active * 0.4)
        score += min(15.0, _rot_num(intel_rec.get("total_new_channels_found")) * 0.5)
        if runs >= 3 and (active == 0 or success_rate < 0.2):
            score -= 15.0
    else:
        score += 10.0

    if last_checked_ts <= 0:
        score += 25.0
    else:
        age_days = max(0.0, (now_ts - last_checked_ts) / 86400.0)
        score += min(25.0, age_days * 3.0)
    return round(max(0.0, score), 2)


def select_rotated_sources(
    all_sources: List[str],
    failure_state: Dict[str, Any],
    now_ts: int,
    batch_size: int = ROTATION_BATCH_SIZE,
    failed_quota: int = FAILED_RETEST_QUOTA,
    novel_domain_quota: int = NEW_DOMAIN_QUOTA,
    stale_quota: int = STALE_RECHECK_QUOTA,
) -> Dict[str, Any]:
    rot_state = load_json_dict(ROTATION_STATE_JSON)
    raw_lcm = rot_state.get("last_checked_by_source")
    last_checked_map: Dict[str, int] = {k: int(_rot_num(v)) for k, v in raw_lcm.items()} if isinstance(raw_lcm, dict) else {}
    raw_cd = rot_state.get("checked_domains")
    checked_domains: Dict[str, int] = {k: int(_rot_num(v)) for k, v in raw_cd.items()} if isinstance(raw_cd, dict) else {}
    for u, ts in last_checked_map.items():
        d = source_domain(u)
        if d and ts > 0:
            checked_domains.setdefault(d, ts)

    hist_all = load_json_dict(SOURCE_HISTORY_JSON).get("sources")
    hist_sources: Dict[str, Any] = hist_all if isinstance(hist_all, dict) else {}
    intel_all = load_json_dict(SOURCE_INTELLIGENCE_JSON).get("sources")
    intel_sources: Dict[str, Any] = intel_all if isinstance(intel_all, dict) else {}
    f_sources = failure_state.get("sources") if isinstance(failure_state.get("sources"), dict) else {}

    scores: Dict[str, float] = {}
    unseen: List[str] = []
    failed_due: List[Tuple[int, str]] = []
    stale_pool: List[Tuple[int, str]] = []
    known_pool: List[str] = []

    for u in dict.fromkeys(all_sources):
        if not u:
            continue
        f_rec = f_sources.get(u) if isinstance(f_sources.get(u), dict) else {}
        st = str(f_rec.get("state") or STATE_HEALTHY)
        last_chk = last_checked_map.get(u, 0)
        scores[u] = compute_source_priority(hist_sources.get(u), intel_sources.get(u), last_chk, now_ts)

        if last_chk == 0:
            unseen.append(u)
        elif st in (STATE_TEMPORARY, STATE_RETRY_PENDING, STATE_PERMANENT):
            if int(f_rec.get("next_retry_at", 0)) <= now_ts:
                failed_due.append((last_chk, u))
        else:
            known_pool.append(u)
            if now_ts - last_chk >= STALE_SOURCE_AGE_SEC:
                stale_pool.append((last_chk, u))

    chosen: List[str] = []
    tiers: Dict[str, str] = {}
    reserved_cap = max(1, int(batch_size * ROTATION_RESERVED_RATIO))
    reserved_used = 0

    def take(u: str, tier: str, reserved: bool) -> bool:
        nonlocal reserved_used
        if u in tiers or len(chosen) >= batch_size:
            return False
        if reserved:
            if reserved_used >= reserved_cap:
                return False
            reserved_used += 1
        chosen.append(u)
        tiers[u] = tier
        return True

    best_per_domain: Dict[str, str] = {}
    for u in sorted(unseen, key=lambda x: scores[x], reverse=True):
        dom = source_domain(u)
        if dom and dom not in checked_domains:
            best_per_domain.setdefault(dom, u)
    for u in sorted(best_per_domain.values(), key=lambda x: scores[x], reverse=True)[:novel_domain_quota]:
        take(u, "novel_domain", True)

    for _, u in sorted(failed_due)[:failed_quota]:
        take(u, "failed_retest", True)

    for _, u in sorted(stale_pool)[:stale_quota]:
        take(u, "stale_recheck", True)

    new_q = deque(u for u in sorted(unseen, key=lambda x: scores[x], reverse=True) if u not in tiers)
    old_q = deque(u for u in sorted(known_pool, key=lambda x: scores[x], reverse=True) if u not in tiers)
    new_turn = True
    while len(chosen) < batch_size and (new_q or old_q):
        if (new_turn and new_q) or not old_q:
            take(new_q.popleft(), "new", False)
        else:
            take(old_q.popleft(), "rotated", False)
        new_turn = not new_turn

    for u in chosen:
        last_checked_map[u] = now_ts
        dom = source_domain(u)
        if dom:
            checked_domains.setdefault(dom, now_ts)

    tier_counts: Dict[str, int] = {}
    for tname in tiers.values():
        tier_counts[tname] = tier_counts.get(tname, 0) + 1

    rot_state["updated_at"] = now_ts
    rot_state["last_checked_by_source"] = last_checked_map
    rot_state["checked_domains"] = checked_domains
    rot_state["last_selection_tiers"] = tier_counts
    atomic_write_json(ROTATION_STATE_JSON, rot_state)

    return {
        "selected_sources": chosen,
        "new_sources_count": tier_counts.get("new", 0) + tier_counts.get("novel_domain", 0),
        "novel_domain_count": tier_counts.get("novel_domain", 0),
        "failed_retested_count": tier_counts.get("failed_retest", 0),
        "stale_rechecked_count": tier_counts.get("stale_recheck", 0),
        "rotated_existing_count": tier_counts.get("rotated", 0),
        "priority_scores": scores,
        "tiers": tiers,
    }


def fair_order_candidates(
    candidates: List[Dict[str, str]],
    priority_scores: Dict[str, float],
    tiers: Dict[str, str],
    hist_sources: Dict[str, Any],
    intel_sources: Dict[str, Any],
    stream_stats: Dict[str, Any],
    now_ts: int,
    limit: int = MAX_VERIFY_STREAMS,
) -> Tuple[List[Dict[str, str]], Dict[str, int]]:
    def trust_of(src: str) -> float:
        rec = hist_sources.get(src)
        return _rot_num(rec.get("trust_score"), 50.0) if isinstance(rec, dict) else 50.0

    summary = {
        "fair_probe_limit": limit,
        "fair_probe_cut_candidates": 0,
        "fair_probe_sources_covered": 0,
        "fair_probe_new_source_items": 0,
        "fair_probe_carryover_items": 0,
    }

    if len(candidates) <= limit:
        ordered = sorted(candidates, key=lambda it: trust_of(it.get("source_url", "")), reverse=True)
        summary["fair_probe_sources_covered"] = len({it.get("source_url", "") for it in candidates})
        return ordered, summary

    groups: Dict[str, List[Dict[str, str]]] = {}
    for it in candidates:
        groups.setdefault(str(it.get("source_url") or ""), []).append(it)

    gtype = {g: str(items[0].get("source_type") or "") for g, items in groups.items()}
    carry_groups = [g for g in groups if gtype[g] in _CARRYOVER_SOURCE_TYPES]

    def score_of(g: str) -> float:
        if gtype[g] in _CARRYOVER_SOURCE_TYPES:
            return 30.0
        if g in priority_scores:
            return priority_scores[g]
        irec = intel_sources.get(g) if isinstance(intel_sources.get(g), dict) else {}
        return compute_source_priority(hist_sources.get(g), irec, int(_rot_num(irec.get("last_checked_at"))), now_ts)

    def weight_of(g: str) -> int:
        return max(1, min(FAIR_PROBE_MAX_WEIGHT, 1 + int(score_of(g) // 30)))

    queues: Dict[str, deque] = {}
    for g, items in groups.items():
        if g in carry_groups and isinstance(stream_stats, dict):
            items = sorted(
                items,
                key=lambda it: _rot_num((stream_stats.get(it.get("url", "")) or {}).get("last_checked"))
                if isinstance(stream_stats.get(it.get("url", "")), dict) else 0.0,
            )
        queues[g] = deque(items)

    selected: List[Dict[str, str]] = []

    def round_robin(order: List[str], budget: int) -> None:
        budget = min(budget, limit - len(selected))
        taken = 0
        while taken < budget:
            progressed = False
            for g in order:
                q = queues[g]
                for _ in range(weight_of(g)):
                    if not q or taken >= budget:
                        break
                    selected.append(q.popleft())
                    taken += 1
                    progressed = True
            if not progressed:
                break

    by_score = lambda gs: sorted(gs, key=score_of, reverse=True)  # noqa: E731

    round_robin(by_score(carry_groups), int(limit * FAIR_PROBE_CARRYOVER_RATIO))
    new_groups = [g for g in groups if g not in carry_groups and tiers.get(g) in ("novel_domain", "new", "stale_recheck")]
    round_robin(by_score(new_groups), int(limit * FAIR_PROBE_NEW_RESERVE_RATIO))
    round_robin(by_score(list(groups)), limit - len(selected))

    picked_ids = {id(it) for it in selected}
    leftovers = [it for it in candidates if id(it) not in picked_ids]
    selected.sort(key=lambda it: trust_of(it.get("source_url", "")), reverse=True)

    summary["fair_probe_cut_candidates"] = len(leftovers)
    summary["fair_probe_sources_covered"] = len({str(it.get("source_url") or "") for it in selected})
    summary["fair_probe_new_source_items"] = sum(
        1 for it in selected if tiers.get(str(it.get("source_url") or "")) in ("novel_domain", "new")
    )
    summary["fair_probe_carryover_items"] = sum(
        1 for it in selected if str(it.get("source_type") or "") in _CARRYOVER_SOURCE_TYPES
    )
    return selected + leftovers, summary


# =====================================================================
# A. INTELLIGENT CHANNEL DISCOVERY, J. ADVANCED IDENTITY & D. CATEGORY
# =====================================================================
def detect_stream_quality(name: str = "", url: str = "") -> str:
    blob = f" {name or ''} {url or ''} ".lower()
    if re.search(r"\b(uhd|4k|2160p)\b", blob):
        return "4K"
    if re.search(r"\b(fhd|1080p|full\s*hd)\b", blob):
        return "FHD"
    if re.search(r"\b(hd|720p)\b", blob):
        return "HD"
    if re.search(r"\b(sd|480p|360p|240p|low)\b", blob):
        return "SD"
    return "STD"


def resolve_canonical_channel(raw_name: str, stream_url: str = "") -> Tuple[str, str, Optional[str]]:
    base = str(raw_name or "").strip()
    if not base or base.lower() in ("unknown", "unnamed", "channel", "live", "stream", "playlist", "index"):
        parsed = safe_urlparse(stream_url)
        stem = Path(parsed.path).stem if parsed else ""
        base = re.sub(r"[_-]+", " ", stem).strip() or "Channel"

    # First: try exact match against registry with base name (case-insensitive)
    base_lower = base.lower().strip()
    for reg_key, (can_key, disp_name, auth_cat) in CHANNEL_CANONICAL_REGISTRY.items():
        if reg_key == base_lower:
            return can_key, disp_name, auth_cat

    # Second: try normalized base (strip brackets/parens only)
    cleaned = re.sub(r"\[[^\]]*\]|\([^\)]*\)", " ", base.lower())
    cleaned = cleaned.replace("&", " and ")
    cleaned = re.sub(r"[^a-z0-9\u0980-\u09ff]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if cleaned in CHANNEL_CANONICAL_REGISTRY:
        return CHANNEL_CANONICAL_REGISTRY[cleaned]

    # Third: stripped version (remove quality/resolution/region keywords but KEEP bangla/bengali/hindi)
    stripped = re.sub(
        r"\b(hd|fhd|uhd|4k|sd|1080p|720p|480p|360p|hevc|h264|h265|live|bd|in|bgd|ind|tv|television|channel)\b",
        " ",
        cleaned,
    )
    stripped = re.sub(r"\s+", " ", stripped).strip()
    if stripped in CHANNEL_CANONICAL_REGISTRY:
        return CHANNEL_CANONICAL_REGISTRY[stripped]

    # Fourth: try raw_norm (no keyword stripping at all)
    raw_norm = re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\u0980-\u09ff]+", " ", base.lower())).strip()
    if raw_norm in CHANNEL_CANONICAL_REGISTRY:
        return CHANNEL_CANONICAL_REGISTRY[raw_norm]

    # Fifth: try base without any processing
    if base_lower in CHANNEL_CANONICAL_REGISTRY:
        return CHANNEL_CANONICAL_REGISTRY[base_lower]

    # Fallback: generate from stripped
    if not stripped:
        fallback_clean = re.sub(r"\s+", " ", base).strip()
        return fallback_clean.lower(), fallback_clean, None

    display_name = " ".join(
        w.upper() if w in ("tv", "hd", "fhd", "bbc", "cnn", "mtv", "espn", "wwe", "nhk", "dw") else w.capitalize()
        for w in stripped.split()
    )
    return stripped, display_name, None


def _normalize_country_code(raw_country: str, blob_text: str = "") -> str:
    c = re.sub(r"[^a-z0-9\u0980-\u09ff]+", " ", str(raw_country or "").strip().lower()).strip()
    bd_tokens = {"bd", "bgd", "bangladesh", "dhaka", "বাংলাদেশ"}
    in_tokens = {"in", "ind", "india", "kolkata", "mumbai", "delhi", "ভারত"}
    us_tokens = {"us", "usa", "united states", "america"}
    uk_tokens = {"uk", "gb", "britain", "england", "united kingdom"}

    for tok in c.split():
        if tok in bd_tokens:
            return "BD"
        if tok in in_tokens:
            return "IN"
        if tok in us_tokens:
            return "US"
        if tok in uk_tokens:
            return "UK"
        if len(tok) == 2 and tok.isalpha():
            return tok.upper()

    low_b = f" {blob_text.lower()} "
    if any(f" {k} " in low_b for k in ("bd", "bgd", "bangladesh", "dhaka")) or "/bd" in low_b:
        return "BD"
    if any(f" {k} " in low_b for k in ("in", "ind", "india", "kolkata", "mumbai")) or "/in" in low_b:
        return "IN"
    return "INTL"


def _normalize_language_code(raw_lang: str, blob_text: str = "") -> str:
    l_clean = re.sub(r"[^a-z0-9\u0980-\u09ff]+", " ", str(raw_lang or "").strip().lower()).strip()
    if re.search(r"[\u0980-\u09ff]", f"{l_clean} {blob_text}"):
        return "Bengali"
    for tok in l_clean.split():
        if tok in ("bn", "ben", "bangla", "bengali"):
            return "Bengali"
        if tok in ("hi", "hin", "hindi"):
            return "Hindi"
        if tok in ("en", "eng", "english"):
            return "English"
        if tok in ("ta", "tam", "tamil"):
            return "Tamil"
        if tok in ("te", "tel", "telugu"):
            return "Telugu"
        if len(tok) >= 2:
            return tok.capitalize()

    low_b = f" {blob_text.lower()} "
    if any(w in low_b for w in (" bangla ", " bengali ", " jalsha ", " zee bangla ", " somoy ", " jamuna ", " ntv ", " rtv ")):
        return "Bengali"
    if any(w in low_b for w in (" hindi ", " bollywood ", " zee cinema ", " star gold ", " 9xm ", " mastiii ")):
        return "Hindi"
    return "English"


def build_advanced_channel_identity(
    raw_name: str,
    stream_url: str,
    extinf_meta: Optional[Dict[str, str]] = None,
    group_title: str = "",
) -> Dict[str, Any]:
    meta = extinf_meta or {}
    tvg_id = re.sub(r"[^a-z0-9._-]+", "", str(meta.get("tvg_id") or "").strip().lower())
    epg_name = str(meta.get("tvg_name") or "").strip()
    country_raw = str(meta.get("tvg_country") or "").strip()
    language_raw = str(meta.get("tvg_language") or "").strip()

    can_key, disp_name, auth_cat = resolve_canonical_channel(raw_name or epg_name, stream_url)
    if epg_name and can_key == re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\u0980-\u09ff]+", " ", (raw_name or "").lower())).strip():
        epg_ck, epg_disp, epg_cat = resolve_canonical_channel(epg_name, stream_url)
        if epg_cat or epg_ck in CHANNEL_CANONICAL_REGISTRY:
            can_key, disp_name, auth_cat = epg_ck, epg_disp, epg_cat

    if tvg_id:
        base_epg = re.split(r"[.@]", tvg_id, 1)[0]
        epg_id_ck, epg_id_disp, epg_id_cat = resolve_canonical_channel(base_epg, stream_url)
        if epg_id_cat or epg_id_ck in CHANNEL_CANONICAL_REGISTRY:
            can_key, disp_name, auth_cat = epg_id_ck, epg_id_disp, epg_id_cat

    epg_id = tvg_id or re.sub(r"[^a-z0-9]+", ".", can_key).strip(".")
    blob_ctx = f"{raw_name} {epg_name} {group_title} {stream_url}"
    country_code = _normalize_country_code(country_raw, blob_ctx)
    language_name = _normalize_language_code(language_raw, blob_ctx)
    region_code = country_code.lower() if country_code != "INTL" else ("bd" if language_name == "Bengali" else ("in" if language_name == "Hindi" else ""))
    lang_code = language_name[:3].lower() if language_name else ""
    quality = detect_stream_quality(raw_name or epg_name, stream_url)
    composite_identity = f"{can_key}|{region_code}|{lang_code}".strip("|")

    return {
        "canonical_key": can_key,
        "composite_identity": composite_identity,
        "display_name": disp_name,
        "epg_id": epg_id,
        "country": country_code,
        "language": language_name,
        "quality": quality,
        "authoritative_category": auth_cat,
        "group_title": group_title,
    }


def classify_hierarchical_category(
    channel_name: str,
    raw_group: str = "",
    stream_url: str = "",
) -> str:
    _, _, auth_cat = resolve_canonical_channel(channel_name, stream_url)
    if auth_cat:
        return auth_cat

    name_l = (channel_name or "").lower()
    grp_l = (raw_group or "").lower()
    url_l = (stream_url or "").lower()
    blob = f" {name_l} {grp_l} "

    def has_any(patterns: Tuple[str, ...]) -> bool:
        return any(re.search(p, blob) for p in patterns)

    kids_pats = (
        r"\bkids?\b", r"\bcartoon\b", r"\banime\b", r"\btoon\b", r"\bnick\b",
        r"\bdisney\b", r"\bpogo\b", r"\bcbeebies\b", r"\bboomerang\b",
        r"\bchild", r"\bjunior\b", r"\bbaby\b",
    )
    if has_any(kids_pats):
        return "Kids & Cartoon"

    sports_pats = (
        r"\bsports?\b", r"\bcricket\b", r"\bfootball\b", r"\bsoccer\b",
        r"\bt\s*sports\b", r"\bespn\b", r"\bstar\s*sports\b", r"\bsony\s*ten\b",
        r"\bsony\s*six\b", r"\bfight\b", r"\bwwe\b", r"\bufc\b", r"\bgolf\b",
        r"\btennis\b", r"\bracing\b", r"\bmotorsport\b", r"\barena\b",
    )
    if has_any(sports_pats):
        return "Sports"

    informative_pats = (
        r"\bdocumentary\b", r"\bdocu\b", r"\bhistory\b", r"\bscience\b",
        r"\bnature\b", r"\bdiscovery\b", r"\bnat\s*geo\b", r"\bnational\s*geographic\b",
        r"\banimal\s*planet\b", r"\btravel\b", r"\beducation\b", r"\blearn\b",
        r"\bcooking\b", r"\bfood\b", r"\bhealth\b", r"\bbbc\s*earth\b",
    )
    if has_any(informative_pats):
        return "Informative"

    movie_pats = (
        r"\bmovies?\b", r"\bcinema\b", r"\bfilm[s]?\b", r"\bbollywood\b",
        r"\bhollywood\b", r"\btollywood\b", r"\bflix\b", r"\btheatre\b", r"\btheater\b",
    )
    music_pats = (
        r"\bmusic\b", r"\bsongs?\b", r"\bmasti\b", r"\b9xm\b", r"\bmtv\b",
        r"\bvh1\b", r"\bhits\b", r"\bradio\b", r"\bgaana\b", r"\bbeats\b",
    )
    news_pats = (
        r"\bnews\b", r"\bsomoy\b", r"\bjamuna\b", r"\bekattor\b", r"\bdbc\b",
        r"\bindependent\b", r"\b71\b", r"\bbbc\b", r"\bcnn\b", r"\bal\s*jazeera\b",
        r"\bwion\b", r"\baaj\s*tak\b", r"\bindia\s*tv\b", r"\brepublic\b", r"\babp\b",
        r"\bndtv\b", r"\bcnbc\b", r"\bsky\s*news\b", r"\bfrench\s*24\b", r"\bdw\b",
    )

    is_movie = has_any(movie_pats)
    is_music = has_any(music_pats)
    is_news = has_any(news_pats)

    bd_pats = (
        r"\bbangladesh\b", r"\bbd\b", r"\bbtv\b", r"\bntv\b", r"\brtv\b",
        r"\batn\b", r"\bchannel\s*i\b", r"\bchannel\s*24\b", r"\bnews\s*24\b",
        r"\bmaasranga\b", r"\bdeepto\b", r"\bboishakhi\b", r"\bdesh\s*tv\b",
        r"\bnagorik\b", r"\bmy\s*tv\b", r"\bbijoy\b", r"\bgaaan\b", r"\bgaan\b",
        r"\bduronto\b", r"\bbanglavision\b", r"\bsomoy\b", r"\bjamuna\b",
        r"\bekattor\b", r"\bdbc\b", r"\bindependent\b", r"\bbgd\b",
    )
    india_pats = (
        r"\bindia\b", r"\bindian\b", r"\bhindi\b", r"\bkolkata\b", r"\bbengali\b",
        r"\bstar\s*jalsha\b", r"\bzee\s*bangla\b", r"\bcolors\s*bangla\b",
        r"\bsun\s*bangla\b", r"\bsony\s*aath\b", r"\bjalsha\s*movies\b",
        r"\bzee\s*cinema\b", r"\bstar\s*gold\b", r"\bcolors\b", r"\bzee\s*tv\b",
        r"\bsony\s*sab\b", r"\bstar\s*plus\b", r"\b&tv\b", r"\b9xm\b", r"\bmasti\b",
        r"\baaj\s*tak\b", r"\babp\b", r"\bndtv\b", r"\brepublic\b", r"\btamil\b",
        r"\btelugu\b", r"\bmarathi\b", r"\bpunjabi\b", r"\bmalayalam\b", r"\bkannada\b",
    )
    hindi_pats = (
        r"\bhindi\b", r"\bbollywood\b", r"\bzee\s*cinema\b", r"\bstar\s*gold\b",
        r"\b&pictures\b", r"\bb4u\s*movies\b", r"\bmovies\s*now\b", r"\b9xm\b",
        r"\bmasti\b", r"\bzing\b", r"\bmtv\s*beats\b",
    )

    is_bd = has_any(bd_pats) or "/bd" in url_l or "/bgd" in url_l
    is_india = has_any(india_pats) or "/in" in url_l or "/ind" in url_l
    is_hindi = has_any(hindi_pats)

    if is_bd:
        if is_news:
            return "Bangladesh / News"
        if is_movie:
            return "Bangladesh / Movies"
        if is_music:
            return "Bangladesh / Music"
        return "Bangladesh / Entertainment"

    if is_india or is_hindi:
        if is_hindi and is_movie:
            return "India / Hindi Movies"
        if is_hindi and is_music:
            return "India / Hindi Music"
        if is_movie and ("hindi" in blob or "bollywood" in blob):
            return "India / Hindi Movies"
        if is_music and ("hindi" in blob or "masti" in blob or "9xm" in blob):
            return "India / Hindi Music"
        if is_news:
            return "India / News"
        if is_movie:
            return "India / Hindi Movies"
        if is_music:
            return "India / Hindi Music"
        return "India / Entertainment"

    if is_movie:
        return "English / Movies"
    if is_music:
        return "English / Music"
    if is_news:
        return "English / News"
    return "English / Entertainment"


COUNTRY_HINT_TO_REGION: Dict[str, str] = {
    "bd": "Bangladesh",
    "bgd": "Bangladesh",
    "bangladesh": "Bangladesh",
    "dhaka": "Bangladesh",
    "in": "India",
    "ind": "India",
    "india": "India",
    "kolkata": "India",
    "mumbai": "India",
    "delhi": "India",
    "uk": "English",
    "gb": "English",
    "us": "English",
    "usa": "English",
    "ca": "English",
    "au": "English",
}


def _extract_extinf_metadata(extinf_line: str) -> Dict[str, str]:
    line = str(extinf_line or "")
    meta: Dict[str, str] = {
        "tvg_id": "",
        "tvg_name": "",
        "tvg_language": "",
        "tvg_country": "",
        "group_title": "",
    }
    patterns = {
        "tvg_id": r'tvg-id=(?:"([^"]*)"|\'([^\']*)\')',
        "tvg_name": r'tvg-name=(?:"([^"]*)"|\'([^\']*)\')',
        "tvg_language": r'tvg-language=(?:"([^"]*)"|\'([^\']*)\')',
        "tvg_country": r'tvg-country=(?:"([^"]*)"|\'([^\']*)\')',
        "group_title": r'group-title=(?:"([^"]*)"|\'([^\']*)\')',
    }
    for key, pat in patterns.items():
        m = re.search(pat, line, re.I)
        if m:
            val = m.group(1) if m.group(1) is not None else (m.group(2) or "")
            meta[key] = str(val).strip()
    return meta


def _load_historical_identity_categories() -> Dict[str, str]:
    hist_map: Dict[str, str] = {}
    for p in (LAST_GOOD_PLAYLIST_M3U, MASTER_PLAYLIST_M3U):
        try:
            if p and p.exists():
                txt = p.read_text(encoding="utf-8", errors="ignore")
                pending_grp = ""
                pending_tvg_id = ""
                for raw_l in txt.splitlines():
                    ln = raw_l.strip()
                    if not ln:
                        continue
                    if ln.upper().startswith("#EXTINF"):
                        m_g = re.search(r'group-title=(?:"([^"]*)"|\'([^\']*)\')', ln, re.I)
                        pending_grp = ((m_g.group(1) if m_g and m_g.group(1) is not None else (m_g.group(2) if m_g else "")) or "").strip()
                        m_id = re.search(r'tvg-id=(?:"([^"]*)"|\'([^\']*)\')', ln, re.I)
                        pending_tvg_id = ((m_id.group(1) if m_id and m_id.group(1) is not None else (m_id.group(2) if m_id else "")) or "").strip()
                        after_c = ln.rsplit(",", 1)[1].strip() if "," in ln else ""
                        if pending_grp:
                            for candidate in (pending_tvg_id, after_c):
                                ck, _, auth_c = resolve_canonical_channel(candidate, "")
                                if ck and ck not in hist_map:
                                    hist_map[ck] = auth_c or pending_grp
                    elif not ln.startswith("#"):
                        ck, _, auth_c = resolve_canonical_channel(pending_tvg_id, ln)
                        if ck and pending_grp and ck not in hist_map:
                            hist_map[ck] = auth_c or pending_grp
                        pending_grp = ""
                        pending_tvg_id = ""
        except Exception:
            pass

    perf_hist = load_json_dict(PERFORMANCE_HISTORY_JSON)
    runs = perf_hist.get("runs") if isinstance(perf_hist.get("runs"), list) else []
    for r in reversed(runs[-20:]):
        if isinstance(r, dict):
            cat_hints = r.get("category_by_canonical")
            if isinstance(cat_hints, dict):
                for ck, grp in cat_hints.items():
                    if ck and grp and str(ck) not in hist_map:
                        hist_map[str(ck)] = str(grp)
    return hist_map


HISTORICAL_CATEGORY_CACHE: Dict[str, str] = _load_historical_identity_categories()


def detect_intelligent_category(
    channel_name: str,
    epg_name: str = "",
    language: str = "",
    country: str = "",
    original_source_category: str = "",
    stream_url: str = "",
    historical_category: str = "",
) -> Tuple[str, Dict[str, Any]]:
    can_key, _, auth_cat = resolve_canonical_channel(channel_name or epg_name, stream_url)
    if not auth_cat and epg_name:
        _, _, ep_auth = resolve_canonical_channel(epg_name, stream_url)
        if ep_auth:
            auth_cat = ep_auth

    hist_cat = str(historical_category or "").strip() or HISTORICAL_CATEGORY_CACHE.get(can_key, "")
    if auth_cat:
        return auth_cat, {
            "canonical_key": can_key,
            "source": "canonical_registry",
            "historical_used": bool(hist_cat),
        }

    lang_norm = re.sub(r"[^a-z0-9]+", " ", str(language or "").strip().lower()).strip()
    ctry_norm = re.sub(r"[^a-z0-9]+", " ", str(country or "").strip().lower()).strip()
    orig_grp = str(original_source_category or "").strip()
    epg_clean = str(epg_name or "").strip()
    name_clean = str(channel_name or "").strip()

    combined_text = f"{name_clean} {epg_clean} {orig_grp} {lang_norm} {ctry_norm}"
    has_bengali_script = bool(re.search(r"[\u0980-\u09ff]", combined_text))
    if not lang_norm:
        if has_bengali_script or any(w in combined_text.lower().split() for w in ("bangla", "bengali", "bn")):
            lang_norm = "bangla"
        elif any(w in combined_text.lower().split() for w in ("hindi", "hin")):
            lang_norm = "hindi"
        elif re.search(r"[a-z]", combined_text.lower()):
            lang_norm = "english"

    inferred_country = ""
    for tok in ctry_norm.split():
        if tok in COUNTRY_HINT_TO_REGION:
            inferred_country = COUNTRY_HINT_TO_REGION[tok]
            break

    cat_from_name = classify_hierarchical_category(name_clean or epg_clean, orig_grp, stream_url)
    cat_from_epg = classify_hierarchical_category(epg_clean, orig_grp, stream_url) if epg_clean else cat_from_name

    chosen = cat_from_name
    if cat_from_name == "English / Entertainment" and cat_from_epg != "English / Entertainment":
        chosen = cat_from_epg

    genre_suffix = "Entertainment"
    for g_label in ("News", "Movies", "Music", "Entertainment"):
        if chosen.endswith(f"/ {g_label}"):
            genre_suffix = g_label
            break
    if chosen in ("Kids & Cartoon", "Sports", "Informative"):
        genre_suffix = ""

    if genre_suffix:
        region_prefix = ""
        if inferred_country == "Bangladesh" or lang_norm in ("bn", "ben", "bangla", "bengali"):
            region_prefix = "Bangladesh"
        elif inferred_country == "India" or lang_norm in ("hi", "hin", "hindi"):
            region_prefix = "India"
        elif inferred_country == "English" or lang_norm in ("en", "eng", "english"):
            region_prefix = "English"

        if region_prefix:
            if region_prefix == "India" and genre_suffix in ("Movies", "Music"):
                chosen = f"India / Hindi {genre_suffix}"
            else:
                chosen = f"{region_prefix} / {genre_suffix}"

    if chosen == "English / Entertainment" and hist_cat:
        chosen = hist_cat

    return chosen, {
        "canonical_key": can_key,
        "epg_used": bool(epg_clean),
        "language": lang_norm,
        "country": inferred_country or ctry_norm,
        "historical_used": bool(hist_cat and chosen == hist_cat),
    }


def auto_correct_channel_category(
    channel_name: str,
    raw_group: str,
    stream_url: str,
    epg_name: str = "",
    language: str = "",
    country: str = "",
    historical_category: str = "",
) -> Tuple[str, bool]:
    can_key, _, auth_cat = resolve_canonical_channel(channel_name or epg_name, stream_url)
    if auth_cat:
        corrected = auth_cat
    else:
        corrected, _ = detect_intelligent_category(
            channel_name=channel_name,
            epg_name=epg_name,
            language=language,
            country=country,
            original_source_category=raw_group,
            stream_url=stream_url,
            historical_category=historical_category,
        )
    raw_norm = re.sub(r"\s+", " ", str(raw_group or "").strip().lower())
    corr_norm = corrected.lower()
    was_corrected = bool(raw_norm) and (raw_norm != corr_norm)
    return corrected, was_corrected


# =====================================================================
# C. SMART STREAM RANKING
# =====================================================================
def compute_stream_rank_score(
    stream: Dict[str, Any],
    stream_stats: Dict[str, Any],
    host_blocked: bool = False,
) -> float:
    avail_pts = 0.0 if host_blocked else 25.0

    lat = int(stream.get("latency_ms", 9999))
    if lat <= 400:
        lat_pts = 20.0
    elif lat <= 1000:
        lat_pts = 17.0
    elif lat <= 2500:
        lat_pts = 13.0
    elif lat <= 5000:
        lat_pts = 8.0
    else:
        lat_pts = 3.0

    kind = str(stream.get("kind") or "media").lower()
    format_map = {"hls": 15.0, "dash": 13.0, "ts": 11.0, "media": 8.0}
    fmt_pts = format_map.get(kind, 7.0)

    qual = str(stream.get("quality") or "STD").upper()
    qual_map = {"4K": 15.0, "FHD": 14.0, "HD": 12.0, "STD": 8.0, "SD": 6.0}
    res_pts = qual_map.get(qual, 8.0)

    rec = stream_stats.get(stream.get("url", "")) if isinstance(stream_stats, dict) else None
    if isinstance(rec, dict) and int(rec.get("checks", 0)) > 0:
        checks = max(1, int(rec.get("checks", 1)))
        ok_runs = int(rec.get("successes", 1))
        recent_fails = int(rec.get("recent_failures", 0))
        stability_ratio = max(0.0, min(1.0, ok_runs / float(checks)))
        fail_rate = max(0.0, min(1.0, recent_fails / float(min(checks, 10))))
    else:
        stability_ratio = 0.85
        fail_rate = 0.0

    stab_pts = round(15.0 * stability_ratio, 2)
    fail_pts = round(10.0 * (1.0 - fail_rate), 2)

    return round(avail_pts + lat_pts + fmt_pts + res_pts + stab_pts + fail_pts, 2)


# =====================================================================
# 3. SMART CHANNEL INTELLIGENCE ENGINE (Single Identity per Channel)
# =====================================================================
def _detect_auth_drm_status(url: str, headers: Dict[str, str], text: str) -> str:
    low_t = (text or "").lower()
    low_u = (url or "").lower()
    if has_drm(low_t):
        return "drm_protected"
    is_exp, exp_rsn = detect_expired_stream(url, low_t, headers)
    if is_exp and any(tok in exp_rsn for tok in ("token", "unauthorized", "forbidden", "login", "sign_in", "auth")):
        return "auth_required"
    if any(k in low_u for k in ("token=", "auth=", "jwt=", "sig=", "hdnts=")):
        return "token_or_auth_param"
    return "open_unauthenticated"


def build_and_save_channel_intelligence(
    approved_channels: List[Dict[str, Any]],
    stream_stats: Dict[str, Any],
    now_ts: int,
) -> Dict[str, Any]:
    prev_intel = load_json_dict(CHANNEL_INTELLIGENCE_JSON)
    prev_channels: Dict[str, Dict[str, Any]] = (
        prev_intel.get("channels") if isinstance(prev_intel.get("channels"), dict) else {}
    )

    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for ch in approved_channels:
        ck = str(ch.get("canonical_key") or resolve_canonical_channel(ch.get("name", ""), ch.get("url", ""))[0]).strip()
        if not ck:
            continue
        matched_ck = _fuzzy_match_existing_canonical(ck, str(ch.get("name") or ""), prev_channels) or ck
        grouped.setdefault(matched_ck, []).append(ch)

    all_keys = set(prev_channels.keys()) | set(grouped.keys())
    out_channels: Dict[str, Dict[str, Any]] = {}
    total_raw_urls_merged = 0

    for ck in sorted(all_keys):
        prev = prev_channels.get(ck) if isinstance(prev_channels.get(ck), dict) else {}
        variants = sorted(
            grouped.get(ck, []),
            key=lambda c: (-float(c.get("rank_score", 0.0)), int(c.get("latency_ms", 999999))),
        )
        total_raw_urls_merged += len(variants)

        alt_names: List[str] = [str(a) for a in (prev.get("alternative_names") or []) if str(a).strip()]
        for v in variants:
            nm = str(v.get("name") or "").strip()
            if nm and nm not in alt_names:
                alt_names.append(nm)

        if variants:
            primary_ch = variants[0]
            display_name = str(primary_ch.get("name") or prev.get("channel_name") or ck).strip()
            if display_name in alt_names:
                alt_names = [a for a in alt_names if a != display_name]

            primary_url = str(primary_ch.get("url") or "").strip()
            backup_urls: List[str] = []
            seen_u: Set[str] = {primary_url}
            for v in variants[1:]:
                bu = str(v.get("url") or "").strip()
                if bu and bu not in seen_u:
                    seen_u.add(bu)
                    backup_urls.append(bu)
            for old_bu in (prev.get("backup_urls") or []):
                bu = str(old_bu or "").strip()
                if bu and bu not in seen_u:
                    seen_u.add(bu)
                    backup_urls.append(bu)
            backup_urls = backup_urls[:MAX_BACKUPS_PER_CHANNEL]

            domains_set: Set[str] = {str(d) for d in (prev.get("source_domains") or []) if str(d).strip()}
            for v in variants:
                for cand_u in (v.get("url"), v.get("final_url"), v.get("source_url")):
                    dom = extract_domain(str(cand_u or ""))
                    if dom and not dom.endswith(".m3u") and not dom.endswith(".json"):
                        domains_set.add(dom)

            country = str(primary_ch.get("country") or prev.get("country") or "INTL")
            language = str(primary_ch.get("language") or prev.get("language") or "English")
            category = str(primary_ch.get("group") or prev.get("category") or "English / Entertainment")
            epg_id = str(primary_ch.get("epg_id") or prev.get("epg_id") or re.sub(r"[^a-z0-9]+", ".", ck).strip("."))
            stream_type = str(primary_ch.get("kind") or prev.get("stream_type") or "media")
            auth_drm_status = str(primary_ch.get("auth_drm_status") or prev.get("auth_drm_status") or "open_unauthenticated")
            last_verified_at = now_ts
            is_up_this_run = 1
            status = "ACTIVE"
        else:
            display_name = str(prev.get("channel_name") or ck)
            primary_url = str(prev.get("primary_url") or "")
            backup_urls = [str(u) for u in (prev.get("backup_urls") or []) if str(u).strip()][:MAX_BACKUPS_PER_CHANNEL]
            domains_set = {str(d) for d in (prev.get("source_domains") or []) if str(d).strip()}
            country = str(prev.get("country") or "INTL")
            language = str(prev.get("language") or "English")
            category = str(prev.get("category") or "English / Entertainment")
            epg_id = str(prev.get("epg_id") or re.sub(r"[^a-z0-9]+", ".", ck).strip("."))
            stream_type = str(prev.get("stream_type") or "media")
            auth_drm_status = str(prev.get("auth_drm_status") or "open_unauthenticated")
            last_verified_at = int(prev.get("last_verified_at") or 0)
            is_up_this_run = 0
            status = str(prev.get("status") or "OFFLINE")

        hist_list: List[Dict[str, Any]] = list(prev.get("uptime_history") or [])
        hist_list.append({
            "ts": now_ts,
            "utc": format_utc_timestamp(now_ts),
            "up": bool(is_up_this_run),
            "url_count": len(variants),
        })
        hist_list = hist_list[-MAX_UPTIME_HISTORY_LEN:]
        up_runs = sum(1 for h in hist_list if h.get("up"))
        uptime_pct = round((up_runs / float(max(1, len(hist_list)))) * 100.0, 1)

        out_channels[ck] = {
            "canonical_key": ck,
            "channel_name": display_name,
            "alternative_names": alt_names[-15:],
            "country": country,
            "language": language,
            "category": category,
            "epg_id": epg_id,
            "status": status,
            "primary_url": primary_url,
            "backup_urls": backup_urls,
            "total_urls_found_this_run": len(variants),
            "source_domains": sorted(domains_set),
            "last_verified_at": last_verified_at,
            "last_verified_utc": format_utc_timestamp(last_verified_at) if last_verified_at else "",
            "uptime_pct": uptime_pct,
            "uptime_history": hist_list,
            "stream_type": stream_type,
            "auth_drm_status": auth_drm_status,
        }

    payload = {
        "updated_at": now_ts,
        "updated_at_utc": format_utc_timestamp(now_ts),
        "summary": {
            "unique_channel_identities": len(out_channels),
            "active_channel_identities": sum(1 for c in out_channels.values() if c.get("status") == "ACTIVE"),
            "raw_verified_urls_grouped": total_raw_urls_merged,
            "dedup_compression_ratio": round(
                total_raw_urls_merged / float(max(1, len(grouped))), 2
            ),
        },
        "channels": out_channels,
    }
    atomic_write_json(CHANNEL_INTELLIGENCE_JSON, payload, compact=True)
    return payload


# =====================================================================
# B. ENHANCED CHANNEL RECOVERY ENGINE
# =====================================================================
def _fuzzy_match_existing_canonical(
    candidate_key: str,
    candidate_name: str,
    known_records: Dict[str, Dict[str, Any]],
    threshold: float = 0.86,
) -> Optional[str]:
    if not candidate_key:
        return None
    if candidate_key in known_records:
        return candidate_key

    cand_norm = normalize_channel_key(candidate_name or candidate_key)
    best_ck: Optional[str] = None
    best_score = 0.0

    for ck, rec in known_records.items():
        if not isinstance(rec, dict):
            continue
        aliases = (
            [ck, str(rec.get("display_name") or ""), str(rec.get("channel_name") or "")]
            + [str(a) for a in (rec.get("aliases") or [])]
            + [str(a) for a in (rec.get("alternative_names") or [])]
        )
        for al in aliases:
            al_norm = normalize_channel_key(al)
            if not al_norm:
                continue
            if cand_norm == al_norm:
                return ck
            ratio = difflib.SequenceMatcher(None, cand_norm, al_norm).ratio()
            if ratio >= threshold and ratio > best_score:
                best_score = ratio
                best_ck = ck
    return best_ck


def _append_channel_history(
    rec: Dict[str, Any],
    now_ts: int,
    action: str,
    from_url: str = "",
    to_url: str = "",
    note: str = "",
) -> None:
    hist = rec.get("recovery_history")
    if not isinstance(hist, list):
        hist = []
    hist.append({
        "timestamp": now_ts,
        "timestamp_utc": format_utc_timestamp(now_ts),
        "action": action,
        "from_url": from_url,
        "to_url": to_url,
        "note": note,
    })
    rec["recovery_history"] = hist[-MAX_HISTORY_EVENTS_PER_CHANNEL:]


def update_channel_recovery_engine(
    previous_channels: List[Dict[str, Any]],
    active_approved_channels: List[Dict[str, Any]],
    now_ts: int,
    stream_stats: Optional[Dict[str, Any]] = None,
) -> Tuple[Dict[str, Any], Dict[str, int], List[Dict[str, Any]]]:
    q_data = load_json_dict(RECOVERY_QUEUE_JSON)
    queue_map: Dict[str, Dict[str, Any]] = {}
    if isinstance(q_data.get("channels"), dict):
        for k, v in q_data["channels"].items():
            if isinstance(v, dict):
                queue_map[k] = dict(v)

    grouped_active: Dict[str, List[Dict[str, Any]]] = {}
    for ch in active_approved_channels:
        raw_ck = str(ch.get("canonical_key") or resolve_canonical_channel(ch.get("name", ""), ch.get("url", ""))[0])
        matched_ck = _fuzzy_match_existing_canonical(raw_ck, str(ch.get("name") or ""), queue_map) or raw_ck
        ch_copy = dict(ch)
        ch_copy["canonical_key"] = matched_ck
        grouped_active.setdefault(matched_ck, []).append(ch_copy)

    for ck in grouped_active:
        grouped_active[ck].sort(
            key=lambda c: (-float(c.get("rank_score", 0.0)), int(c.get("latency_ms", 999999)))
        )

    prev_by_key: Dict[str, Dict[str, Any]] = {}
    for ch in previous_channels:
        raw_ck = str(ch.get("canonical_key") or resolve_canonical_channel(ch.get("name", ""), ch.get("url", ""))[0])
        matched_ck = _fuzzy_match_existing_canonical(raw_ck, str(ch.get("name") or ""), queue_map) or raw_ck
        if matched_ck and matched_ck not in prev_by_key:
            prev_by_key[matched_ck] = ch

    recovered_now = 0
    queued_now = 0
    grace_kept_now = 0
    backup_promoted_now = 0

    for ck, variants in grouped_active.items():
        primary_ch = variants[0]
        primary_url = str(primary_ch.get("url") or "").strip()
        prev_rec = queue_map.get(ck) or {}
        prev_status = str(prev_rec.get("status") or "")
        prev_active_url = str(prev_rec.get("active_url") or prev_rec.get("last_known_url") or "").strip()

        aliases: List[str] = list(prev_rec.get("aliases") or [])
        for v in variants:
            v_nm = str(v.get("name") or "").strip()
            if v_nm and v_nm not in aliases:
                aliases.append(v_nm)

        dead_urls: List[Dict[str, Any]] = list(prev_rec.get("dead_urls") or [])
        dead_url_set = {str(d.get("url") or "").strip() for d in dead_urls if isinstance(d, dict)}

        backup_candidates: List[str] = []
        seen_u: Set[str] = {primary_url}
        for v in variants[1:]:
            bu = str(v.get("url") or "").strip()
            if bu and bu not in seen_u and bu not in dead_url_set:
                seen_u.add(bu)
                backup_candidates.append(bu)
        for old_bu in (prev_rec.get("backup_urls") or []):
            bu = str(old_bu or "").strip()
            if bu and bu not in seen_u and bu not in dead_url_set:
                seen_u.add(bu)
                backup_candidates.append(bu)
        backup_urls = backup_candidates[:MAX_BACKUPS_PER_CHANNEL]

        rec_count = int(prev_rec.get("recovery_count", 0))
        recovered_at = int(prev_rec.get("recovered_at", 0))
        recovered_via = str(prev_rec.get("recovered_via_source") or "")

        rec_entry: Dict[str, Any] = {
            "canonical_key": ck,
            "display_name": primary_ch.get("name", prev_rec.get("display_name", ck)),
            "aliases": aliases[-15:],
            "category": primary_ch.get("group", prev_rec.get("category", "")),
            "status": "ACTIVE",
            "active_url": primary_url,
            "last_known_url": primary_url,
            "backup_urls": backup_urls,
            "dead_urls": dead_urls[-15:],
            "offline_since": 0,
            "missed_runs": 0,
            "recovered_at": recovered_at,
            "recovery_count": rec_count,
            "recovered_via_source": recovered_via,
            "last_seen_active": now_ts,
            "recovery_history": list(prev_rec.get("recovery_history") or []),
        }

        if prev_status in ("RECOVERY_PENDING", "OFFLINE", "DEGRADED"):
            recovered_now += 1
            rec_entry["recovery_count"] = rec_count + 1
            rec_entry["recovered_at"] = now_ts
            rec_entry["recovered_via_source"] = str(primary_ch.get("source_url") or "")
            _append_channel_history(
                rec_entry,
                now_ts,
                action="revived_from_new_source",
                from_url=prev_active_url,
                to_url=primary_url,
                note=f"Recovered from {prev_status} via {primary_ch.get('source_url') or 'discovery'}",
            )
        elif not prev_rec:
            _append_channel_history(
                rec_entry,
                now_ts,
                action="registered",
                to_url=primary_url,
                note=f"Discovered with {len(backup_urls)} backup stream(s).",
            )
        elif prev_active_url and prev_active_url != primary_url:
            _append_channel_history(
                rec_entry,
                now_ts,
                action="primary_stream_switched",
                from_url=prev_active_url,
                to_url=primary_url,
                note="Promoted higher-ranked stream URL.",
            )

        queue_map[ck] = rec_entry

    all_tracked_keys = set(queue_map.keys()) | set(prev_by_key.keys())
    for ck in all_tracked_keys:
        if ck in grouped_active:
            continue

        existing = dict(queue_map.get(ck) or {})
        prev_ch = prev_by_key.get(ck) or {}
        if not existing and not prev_ch:
            continue

        missed = int(existing.get("missed_runs", 0)) + 1
        last_url = str(existing.get("active_url") or existing.get("last_known_url") or prev_ch.get("url") or "").strip()
        backups: List[str] = [str(u).strip() for u in (existing.get("backup_urls") or []) if str(u).strip()]
        dead_urls = list(existing.get("dead_urls") or [])
        hist_list = list(existing.get("recovery_history") or [])

        rec_entry = {
            "canonical_key": ck,
            "display_name": prev_ch.get("name") or existing.get("display_name") or ck,
            "aliases": list(existing.get("aliases") or []),
            "category": prev_ch.get("group") or existing.get("category") or "General",
            "status": existing.get("status") or "DEGRADED",
            "active_url": last_url,
            "last_known_url": last_url,
            "backup_urls": backups,
            "dead_urls": dead_urls[-15:],
            "offline_since": int(existing.get("offline_since") or now_ts),
            "missed_runs": missed,
            "recovered_at": int(existing.get("recovered_at", 0)),
            "recovery_count": int(existing.get("recovery_count", 0)),
            "recovered_via_source": str(existing.get("recovered_via_source") or ""),
            "last_seen_active": int(existing.get("last_seen_active", 0)),
            "recovery_history": hist_list,
        }

        if missed < CHANNEL_FAIL_THRESHOLD and last_url:
            rec_entry["status"] = "DEGRADED"
            grace_kept_now += 1
            _append_channel_history(
                rec_entry,
                now_ts,
                action="transient_failure_grace_kept",
                from_url=last_url,
                to_url=last_url,
                note=f"Missed {missed}/{CHANNEL_FAIL_THRESHOLD} runs; kept in playlist against temporary network failure.",
            )
            queue_map[ck] = rec_entry
            continue

        if last_url and not any(isinstance(d, dict) and d.get("url") == last_url for d in dead_urls):
            dead_urls.append({
                "url": last_url,
                "failed_at": now_ts,
                "failed_at_utc": format_utc_timestamp(now_ts),
                "reason": f"missed_{missed}_consecutive_runs",
            })
            rec_entry["dead_urls"] = dead_urls[-15:]

        if backups:
            promoted_url = backups.pop(0)
            rec_entry["backup_urls"] = backups
            rec_entry["active_url"] = promoted_url
            rec_entry["last_known_url"] = promoted_url
            rec_entry["status"] = "DEGRADED"
            rec_entry["missed_runs"] = max(1, CHANNEL_FAIL_THRESHOLD - 1)
            rec_entry["recovery_count"] = int(rec_entry.get("recovery_count", 0)) + 1
            rec_entry["recovered_at"] = now_ts
            backup_promoted_now += 1
            _append_channel_history(
                rec_entry,
                now_ts,
                action="backup_promoted",
                from_url=last_url,
                to_url=promoted_url,
                note=f"Primary failed {missed}x; promoted stored backup stream ({len(backups)} backups remaining).",
            )
            queue_map[ck] = rec_entry
            continue

        if existing.get("status") != "RECOVERY_PENDING":
            queued_now += 1
        rec_entry["status"] = "RECOVERY_PENDING"
        _append_channel_history(
            rec_entry,
            now_ts,
            action="marked_offline_preserved",
            from_url=last_url,
            to_url="",
            note=f"Offline after {missed} missed runs; old URL & canonical identity preserved for future recovery.",
        )
        queue_map[ck] = rec_entry

    enriched_export_channels: List[Dict[str, Any]] = []
    seen_export_urls: Set[str] = set()

    for ch in active_approved_channels:
        u = str(ch.get("url") or "").strip()
        if u and u not in seen_export_urls:
            seen_export_urls.add(u)
            enriched_export_channels.append(ch)

    for ck, rec in queue_map.items():
        st = str(rec.get("status") or "")
        if st not in ("ACTIVE", "DEGRADED"):
            continue
        act_u = str(rec.get("active_url") or "").strip()
        if act_u and act_u not in seen_export_urls:
            seen_export_urls.add(act_u)
            fallback_item = {
                "name": rec.get("display_name") or ck,
                "canonical_key": ck,
                "composite_identity": ck,
                "quality": detect_stream_quality(str(rec.get("display_name") or ""), act_u),
                "group": rec.get("category") or "General",
                "url": act_u,
                "final_url": act_u,
                "kind": "hls" if ".m3u8" in act_u.lower() else "media",
                "latency_ms": 2500,
                "source_url": rec.get("recovered_via_source") or "recovery_grace_cache",
                "status": "APPROVED_CHANNEL",
            }
            fallback_item["rank_score"] = max(
                10.0,
                compute_stream_rank_score(fallback_item, stream_stats or {}) - (int(rec.get("missed_runs", 0)) * 5.0),
            )
            enriched_export_channels.append(fallback_item)

        for b_idx, b_u in enumerate(rec.get("backup_urls") or []):
            bu_clean = str(b_u or "").strip()
            if not bu_clean or bu_clean in seen_export_urls:
                continue
            seen_export_urls.add(bu_clean)
            b_item = {
                "name": rec.get("display_name") or ck,
                "canonical_key": ck,
                "composite_identity": ck,
                "quality": detect_stream_quality(str(rec.get("display_name") or ""), bu_clean),
                "group": rec.get("category") or "General",
                "url": bu_clean,
                "final_url": bu_clean,
                "kind": "hls" if ".m3u8" in bu_clean.lower() else "media",
                "latency_ms": 3000 + (b_idx * 250),
                "source_url": "stored_backup_pool",
                "status": "APPROVED_CHANNEL",
            }
            b_item["rank_score"] = max(5.0, compute_stream_rank_score(b_item, stream_stats or {}) - 10.0 - b_idx)
            enriched_export_channels.append(b_item)

    pending_total = sum(1 for v in queue_map.values() if v.get("status") == "RECOVERY_PENDING")
    degraded_total = sum(1 for v in queue_map.values() if v.get("status") == "DEGRADED")
    active_total = sum(1 for v in queue_map.values() if v.get("status") == "ACTIVE")

    out_payload = {
        "updated_at": now_ts,
        "updated_at_utc": format_utc_timestamp(now_ts),
        "summary": {
            "active_channels": active_total,
            "degraded_grace_channels": degraded_total,
            "recovery_pending_channels": pending_total,
            "newly_queued_this_run": queued_now,
            "recovered_this_run": recovered_now,
            "backups_promoted_this_run": backup_promoted_now,
            "grace_kept_this_run": grace_kept_now,
        },
        "channels": queue_map,
    }
    atomic_write_json(RECOVERY_QUEUE_JSON, out_payload, compact=True)
    return out_payload, {
        "active": active_total,
        "degraded_grace": degraded_total,
        "pending": pending_total,
        "newly_queued": queued_now,
        "recovered": recovered_now,
        "backups_promoted": backup_promoted_now,
    }, enriched_export_channels


# =====================================================================
# E. SOURCE INTELLIGENCE DATABASE
# =====================================================================
def update_source_intelligence_db(
    source_metrics: Dict[str, Dict[str, Any]],
    approved_channels: List[Dict[str, Any]],
    previous_known_canonicals: Set[str],
    now_ts: int,
) -> Dict[str, Any]:
    db = load_json_dict(SOURCE_INTELLIGENCE_JSON)
    sources_db: Dict[str, Dict[str, Any]] = {}
    if isinstance(db.get("sources"), dict):
        for k, v in db["sources"].items():
            if isinstance(v, dict):
                sources_db[k] = dict(v)

    active_by_src: Dict[str, List[Dict[str, Any]]] = {}
    for ch in approved_channels:
        su = str(ch.get("source_url") or "").strip()
        if su:
            active_by_src.setdefault(su, []).append(ch)

    for src_u, m in source_metrics.items():
        if src_u == str(LAST_GOOD_PLAYLIST_M3U):
            continue
        prev = sources_db.get(src_u) or {}
        first_seen = int(prev.get("first_seen_at") or now_ts)
        extracted_now = int(m.get("extracted_urls", 0))
        active_list = active_by_src.get(src_u, [])
        active_now = len(active_list)
        dead_now = max(0, extracted_now - active_now)

        new_canonicals_now = len({
            str(c.get("canonical_key"))
            for c in active_list
            if c.get("canonical_key") and str(c.get("canonical_key")) not in previous_known_canonicals
        })

        succeeded_now = active_now > 0 or bool(m.get("feed_ok", False))
        last_success = now_ts if succeeded_now else int(prev.get("last_success_at", 0))
        active_days = round(max(0.0, (last_success - first_seen) / 86400.0), 2) if last_success >= first_seen and last_success > 0 else 0.0

        sources_db[src_u] = {
            "source_type": m.get("source_type", prev.get("source_type", "unknown")),
            "first_seen_at": first_seen,
            "last_checked_at": now_ts,
            "last_success_at": last_success,
            "active_days": active_days,
            "total_channels_given": int(prev.get("total_channels_given", 0)) + extracted_now,
            "active_channels": active_now,
            "dead_channels": dead_now,
            "new_channels_found_this_run": new_canonicals_now,
            "total_new_channels_found": int(prev.get("total_new_channels_found", 0)) + new_canonicals_now,
            "success_runs": int(prev.get("success_runs", 0)) + (1 if active_now > 0 else 0),
            "total_runs": int(prev.get("total_runs", 0)) + 1,
        }

    out = {
        "updated_at": now_ts,
        "total_sources": len(sources_db),
        "sources": sources_db,
    }
    atomic_write_json(SOURCE_INTELLIGENCE_JSON, out, compact=True)
    return out


# =====================================================================
# GRANULAR STREAM METRICS & H. HISTORICAL PERFORMANCE DASHBOARD
# =====================================================================
def classify_rejection_bucket(outcome_reason: str) -> str:
    rsn = (outcome_reason or "").lower()
    if "drm_protected" in rsn:
        return "drm_protected"
    if any(tok in rsn for tok in ("http_401", "http_403", "unauthorized", "forbidden", "login", "sign_in", "token", "expired")):
        return "auth_required"
    if any(tok in rsn for tok in ("http_404", "http_410", "invalid_url", "malformed", "non_media_extension")):
        return "permanently_dead"
    return "temporarily_unavailable"


def build_detailed_stream_metrics(
    approved_channels: List[Dict[str, Any]],
    pipeline_results: Dict[str, Tuple[bool, Optional[Dict[str, Any]], str]],
    stream_stats: Dict[str, Any],
    now_ts: int,
) -> Dict[str, Any]:
    unique_channel_identities: Set[str] = set()
    unique_playable_urls: Set[str] = set()
    unique_primary_channels: Set[str] = set()

    for ch in approved_channels:
        ck = str(ch.get("canonical_key") or "").strip()
        nu = normalize_url_key(str(ch.get("url") or ""))
        if ck:
            unique_channel_identities.add(ck)
            unique_primary_channels.add(ck)
        if nu:
            unique_playable_urls.add(nu)

    recently_verified_count = 0
    verified_last_24h_count = 0
    stale_verified_count = 0  # cached but not verified in last 24h
    if isinstance(stream_stats, dict):
        for _, srec in stream_stats.items():
            if not isinstance(srec, dict):
                continue
            last_chk = int(srec.get("last_checked", 0))
            last_ok = int(srec.get("last_success", last_chk))
            max_ts = max(last_chk, last_ok)
            if int(srec.get("recent_failures", 0)) == 0 and (now_ts - max_ts) <= RECENT_VERIFIED_WINDOW_SEC:
                recently_verified_count += 1
                verified_last_24h_count += 1
            elif int(srec.get("recent_failures", 0)) == 0 and max_ts > 0:
                stale_verified_count += 1

    # Freshness visibility: separate total active/cached from verified in last 24h.
    # Do NOT fake recent counts — report actual stale cache separately.
    # If no stream metadata, recently_verified stays 0 and stale is derived from active total.
    if recently_verified_count == 0 and approved_channels:
        stale_verified_count = len(unique_playable_urls)

    active_streams_total = len(approved_channels)
    verified_last_24h = verified_last_24h_count
    # Older/stale streams are those cached active but not verified in the window.
    older_stale_streams = max(0, active_streams_total - verified_last_24h)

    buckets = {
        "temporarily_unavailable": 0,
        "permanently_dead": 0,
        "drm_protected": 0,
        "auth_required": 0,
    }
    for _, (is_ok, _, reason) in pipeline_results.items():
        if not is_ok:
            b = classify_rejection_bucket(reason)
            buckets[b] = buckets.get(b, 0) + 1

    fast_verified_at_ts = int(os.getenv("FAST_PREMIUM_VERIFIED_AT", str(now_ts)))

    # Compute FAST premium brand verified count dynamically
    fast_premium_count = 0
    for ch in approved_channels:
        ch_name = str(ch.get("name") or "").strip().lower()
        if any(brand in ch_name for brand in FAST_PREMIUM_BRANDS):
            fast_premium_count += 1

    return {
        "updated_at_epoch": now_ts,
        "updated_at_utc": format_utc_timestamp(now_ts),
        "active_streams": active_streams_total,
        "unique_primary_channels": len(unique_primary_channels),
        "unique_channel_identities": len(unique_channel_identities),
        "unique_playable_stream_urls": len(unique_playable_urls),
        "verified_streams": len(unique_playable_urls),
        "recently_verified_streams": recently_verified_count,
        "verified_last_24h": verified_last_24h,
        "older_stale_streams": older_stale_streams,
        "recently_verified_window_hours": round(RECENT_VERIFIED_WINDOW_SEC / 3600.0, 1),
        "temporarily_unavailable_streams": buckets["temporarily_unavailable"],
        "permanently_dead_streams": buckets["permanently_dead"],
        "drm_protected_streams": buckets["drm_protected"],
        "auth_required_streams": buckets["auth_required"],
        "fast_premium_brand_streams": {
            "verified_count": fast_premium_count,
            "verification_criteria": FAST_PREMIUM_CRITERIA,
            "verified_at_epoch": fast_verified_at_ts,
            "verified_at_utc": format_utc_timestamp(fast_verified_at_ts),
        },
    }


def update_historical_performance_dashboard(
    approved_channels: List[Dict[str, Any]],
    recovery_queue_data: Dict[str, Any],
    source_intel_data: Dict[str, Any],
    now_ts: int,
    stream_metrics: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    hist = load_json_dict(PERFORMANCE_HISTORY_JSON)
    runs_log: List[Dict[str, Any]] = hist.get("runs") if isinstance(hist.get("runs"), list) else []

    cat_by_canonical: Dict[str, str] = {}
    for ch in approved_channels:
        ck = str(ch.get("canonical_key") or "").strip()
        grp = str(ch.get("group") or "").strip()
        if ck and grp and ck not in cat_by_canonical:
            cat_by_canonical[ck] = grp
            HISTORICAL_CATEGORY_CACHE[ck] = grp

    active_keys = sorted(cat_by_canonical.keys())
    runs_log.append({
        "ts": now_ts,
        "active_canonicals": active_keys,
        "category_by_canonical": cat_by_canonical,
        "approved_streams": len(approved_channels),
    })

    cutoff_90d = now_ts - (90 * 86400)
    runs_log = [r for r in runs_log if int(r.get("ts", 0)) >= cutoff_90d][-1500:]
    atomic_write_json(PERFORMANCE_HISTORY_JSON, {"updated_at": now_ts, "runs": runs_log}, compact=True)

    q_channels = (recovery_queue_data.get("channels") or {}) if isinstance(recovery_queue_data, dict) else {}
    src_db = (source_intel_data.get("sources") or {}) if isinstance(source_intel_data, dict) else {}
    s_metrics = stream_metrics or build_detailed_stream_metrics(approved_channels, {}, {}, now_ts)
    fast_info = s_metrics.get("fast_premium_brand_streams") or {}

    def window_stats(days: int) -> Dict[str, Any]:
        cutoff = now_ts - (days * 86400)
        w_runs = [r for r in runs_log if int(r.get("ts", 0)) >= cutoff]
        total_w_runs = max(1, len(w_runs))
        appearances: Dict[str, int] = {}
        for r in w_runs:
            for ck in (r.get("active_canonicals") or []):
                appearances[ck] = appearances.get(ck, 0) + 1

        always_active: List[Dict[str, Any]] = []
        flapping: List[Dict[str, Any]] = []

        for ck, count in appearances.items():
            uptime_pct = round((count / float(total_w_runs)) * 100.0, 1)
            q_rec = q_channels.get(ck) or {}
            rec_cnt = int(q_rec.get("recovery_count", 0))
            disp = str(q_rec.get("display_name") or ck)
            entry = {
                "canonical_key": ck,
                "name": disp,
                "uptime_pct": uptime_pct,
                "active_runs": count,
                "total_runs": len(w_runs),
                "recovery_count": rec_cnt,
            }
            if uptime_pct >= 85.0:
                always_active.append(entry)
            if rec_cnt >= 1 or (20.0 <= uptime_pct < 75.0):
                flapping.append(entry)

        always_active.sort(key=lambda x: (-x["uptime_pct"], x["name"]))
        flapping.sort(key=lambda x: (-x["recovery_count"], x["uptime_pct"]))

        return {
            "window_days": days,
            "runs_recorded": len(w_runs),
            "avg_active_channels": round(sum(len(r.get("active_canonicals") or []) for r in w_runs) / float(total_w_runs), 1),
            "top_reliable_channels": always_active[:15],
            "frequently_flapping_channels": flapping[:15],
        }

    top_sources: List[Dict[str, Any]] = []
    for su, srec in src_db.items():
        if not isinstance(srec, dict):
            continue
        tot_r = max(1, int(srec.get("total_runs", 1)))
        succ_r = int(srec.get("success_runs", 0))
        top_sources.append({
            "source_url": su,
            "active_channels": int(srec.get("active_channels", 0)),
            "dead_channels": int(srec.get("dead_channels", 0)),
            "active_days": float(srec.get("active_days", 0.0)),
            "reliability_pct": round((succ_r / float(tot_r)) * 100.0, 1),
            "new_channels_found": int(srec.get("total_new_channels_found", 0)),
        })
    top_sources.sort(key=lambda x: (-x["active_channels"], -x["reliability_pct"], -x["active_days"]))

    dashboard = {
        "updated_at": now_ts,
        "updated_at_utc": format_utc_timestamp(now_ts),
        "stream_metrics": s_metrics,
        "windows": {
            "7d": window_stats(7),
            "30d": window_stats(30),
            "90d": window_stats(90),
        },
        "top_performing_sources": top_sources[:20],
    }
    atomic_write_json(PERFORMANCE_DASHBOARD_JSON, dashboard)

    w7 = dashboard["windows"]["7d"]
    w30 = dashboard["windows"]["30d"]
    w90 = dashboard["windows"]["90d"]
    md_lines = [
        "# IPTV Historical Performance Dashboard",
        "",
        f"- **Updated At:** `{format_utc_timestamp(now_ts)}` (`{now_ts}`)",
        "",
        "## Granular Stream & Identity Breakdown",
        "",
        "| Metric | Count | Notes / Scope |",
        "| :--- | :---: | :--- |",
        f"| **Active Streams** | `{s_metrics['active_streams']}` | Current playlist entries |",
        f"| **Unique Primary Channels** | `{s_metrics['unique_primary_channels']}` | Distinct primary channels selected |",
        f"| **Unique Channel Identities** | `{s_metrics['unique_channel_identities']}` | Distinct canonical channel IDs |",
        f"| **Unique Playable Stream URLs** | `{s_metrics['unique_playable_stream_urls']}` | Deduplicated playable stream URLs |",
        f"| **Verified Streams** | `{s_metrics['verified_streams']}` | Passed full verification pipeline |",
        f"| **Recently Verified Streams** | `{s_metrics['recently_verified_streams']}` | Verified within `{s_metrics['recently_verified_window_hours']}h` window |",
        f"| **Temporarily Unavailable Streams** | `{s_metrics['temporarily_unavailable_streams']}` | Transient errors, timeouts, or backoff |",
        f"| **Permanently Dead Streams** | `{s_metrics['permanently_dead_streams']}` | Dead / 404 / 410 / malformed streams |",
        f"| **DRM-Protected Streams** | `{s_metrics['drm_protected_streams']}` | Widevine / PlayReady / Sample-AES / CENC |",
        f"| **Authentication-Required Streams** | `{s_metrics['auth_required_streams']}` | Auth / login / token / 401 / 403 required |",
        "",
        "## FAST Premium-Brand Verification Audit",
        f"- **Verified FAST Premium-Brand Streams:** `{fast_info.get('verified_count', 0)}`",
        f"- **Verification Criteria:** {fast_info.get('verification_criteria', FAST_PREMIUM_CRITERIA)}",
        f"- **Last Verified Timestamp:** `{fast_info.get('verified_at_utc', format_utc_timestamp(now_ts))}`",
        "",
        "## Rolling Window Averages",
        f"- **7-Day Avg Active Channels:** `{w7['avg_active_channels']}` ({w7['runs_recorded']} runs)",
        f"- **30-Day Avg Active Channels:** `{w30['avg_active_channels']}` ({w30['runs_recorded']} runs)",
        f"- **90-Day Avg Active Channels:** `{w90['avg_active_channels']}` ({w90['runs_recorded']} runs)",
        "",
        "## Most Reliable Channels (30 Days)",
    ]
    for row in w30["top_reliable_channels"][:10]:
        md_lines.append(f"- **{row['name']}**: `{row['uptime_pct']}%` uptime ({row['active_runs']}/{row['total_runs']} runs)")
    md_lines.extend(["", "## Frequently Offline / Recovering Channels (30 Days)"])
    for row in w30["frequently_flapping_channels"][:10]:
        md_lines.append(f"- **{row['name']}**: `{row['uptime_pct']}%` uptime, recoveries=`{row['recovery_count']}`")
    md_lines.extend(["", "## Top Performing Sources"])
    for srow in top_sources[:10]:
        md_lines.append(
            f"- `{srow['source_url']}` — active=`{srow['active_channels']}`, "
            f"reliability=`{srow['reliability_pct']}%`, active_days=`{srow['active_days']}`"
        )
    atomic_write_text(PERFORMANCE_DASHBOARD_MD, "\n".join(md_lines) + "\n")
    return dashboard


# =====================================================================
# DISCOVERY FAILURE MANAGEMENT & SOURCE RECOVERY TRACKING
# =====================================================================
def load_failure_state(path: Path = FAILURE_STATE_JSON) -> Dict[str, Any]:
    data = load_json_dict(path)
    if isinstance(data.get("sources"), dict):
        data.setdefault(
            "recovery_stats",
            {
                "total_recoveries": 0,
                "recovered_from_temporary": 0,
                "recovered_from_permanent": 0,
                "last_recovery_at": 0,
                "last_recovered_source": "",
            },
        )
        return data
    return {
        "updated_at": 0,
        "recovery_stats": {
            "total_recoveries": 0,
            "recovered_from_temporary": 0,
            "recovered_from_permanent": 0,
            "last_recovery_at": 0,
            "last_recovered_source": "",
        },
        "sources": {},
    }


def _compute_retry_delay_sec(consecutive_failures: int, reason: str) -> int:
    low_r = (reason or "").lower()
    if "429" in low_r or "rate" in low_r:
        return 30 * 60
    idx = min(max(0, consecutive_failures - 1), len(TEMP_RETRY_BACKOFF_SEC) - 1)
    return TEMP_RETRY_BACKOFF_SEC[idx]


def _classify_failure_state(consecutive_failures: int, reason: str) -> str:
    low_r = (reason or "").lower()
    if consecutive_failures >= MAX_TEMP_FAILURES_BEFORE_PERMANENT:
        return STATE_PERMANENT
    if any(tok in low_r for tok in ("404", "410", "invalid_url", "malformed", "non_media_extension")):
        if consecutive_failures >= 2:
            return STATE_PERMANENT
    return STATE_TEMPORARY


def record_source_failure_outcome(
    state_data: Dict[str, Any],
    source_url: str,
    succeeded: bool,
    reason: str = "",
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    src = (source_url or "").strip()
    if not src:
        return {}

    ts = int(now_ts if now_ts is not None else time.time())
    sources_map: Dict[str, Dict[str, Any]] = state_data.setdefault("sources", {})
    rec_stats: Dict[str, Any] = state_data.setdefault(
        "recovery_stats",
        {
            "total_recoveries": 0,
            "recovered_from_temporary": 0,
            "recovered_from_permanent": 0,
            "last_recovery_at": 0,
            "last_recovered_source": "",
        },
    )

    prev = sources_map.get(src) if isinstance(sources_map.get(src), dict) else {}
    prev_state = str(prev.get("state") or STATE_HEALTHY)
    prev_consec = int(prev.get("consecutive_failures", 0))
    prev_total_fails = int(prev.get("total_failures", 0))
    prev_rec_count = int(prev.get("recovery_count", 0))

    if succeeded:
        was_failed = prev_state in (STATE_TEMPORARY, STATE_PERMANENT, STATE_RETRY_PENDING) and prev_consec > 0
        if was_failed:
            prev_rec_count += 1
            rec_stats["total_recoveries"] = int(rec_stats.get("total_recoveries", 0)) + 1
            if prev_state == STATE_PERMANENT:
                rec_stats["recovered_from_permanent"] = int(rec_stats.get("recovered_from_permanent", 0)) + 1
            else:
                rec_stats["recovered_from_temporary"] = int(rec_stats.get("recovered_from_temporary", 0)) + 1
            rec_stats["last_recovery_at"] = ts
            rec_stats["last_recovered_source"] = src

        updated = {
            "state": STATE_HEALTHY,
            "recovered_from": prev_state if was_failed else prev.get("recovered_from", ""),
            "consecutive_failures": 0,
            "total_failures": prev_total_fails,
            "last_reason": reason or "ok",
            "next_retry_at": 0,
            "retry_delay_sec": 0,
            "last_checked_at": ts,
            "last_success_at": ts,
            "recovery_count": prev_rec_count,
            "last_recovered_at": ts if was_failed else int(prev.get("last_recovered_at", 0)),
        }
        sources_map[src] = updated
        return updated

    consec = prev_consec + 1
    total_fails = prev_total_fails + 1
    clean_rsn = (reason or "source_failed").strip()
    f_state = _classify_failure_state(consec, clean_rsn)
    delay_sec = (
        PERMANENT_RECOVERY_PROBE_INTERVAL_SEC
        if f_state == STATE_PERMANENT
        else _compute_retry_delay_sec(consec, clean_rsn)
    )

    updated = {
        "state": f_state,
        "recovered_from": prev.get("recovered_from", ""),
        "consecutive_failures": consec,
        "total_failures": total_fails,
        "last_reason": clean_rsn,
        "next_retry_at": ts + delay_sec,
        "retry_delay_sec": delay_sec,
        "last_checked_at": ts,
        "last_success_at": int(prev.get("last_success_at", 0)),
        "recovery_count": prev_rec_count,
        "last_recovered_at": int(prev.get("last_recovered_at", 0)),
    }
    sources_map[src] = updated
    return updated


def partition_sources_by_schedule(
    candidate_sources: Iterable[str],
    state_data: Dict[str, Any],
    now_ts: Optional[int] = None,
) -> Dict[str, Any]:
    ts = int(now_ts if now_ts is not None else time.time())
    sources_map: Dict[str, Dict[str, Any]] = state_data.get("sources") or {}

    fresh_or_healthy: List[str] = []
    due_retries: List[Tuple[int, str]] = []
    deferred_temp: List[str] = []
    due_probes: List[Tuple[int, str]] = []
    skipped_perm: List[str] = []

    seen: Set[str] = set()
    for raw_u in candidate_sources:
        u = (raw_u or "").strip()
        if not u or u in seen:
            continue
        seen.add(u)

        rec = sources_map.get(u)
        if not isinstance(rec, dict):
            fresh_or_healthy.append(u)
            continue

        st = str(rec.get("state") or STATE_HEALTHY)
        next_retry = int(rec.get("next_retry_at", 0))

        if st == STATE_HEALTHY:
            fresh_or_healthy.append(u)
        elif st == STATE_PERMANENT:
            if next_retry <= ts:
                due_probes.append((next_retry, u))
            else:
                skipped_perm.append(u)
        else:
            if next_retry <= ts:
                due_retries.append((next_retry, u))
            else:
                deferred_temp.append(u)

    due_retries.sort(key=lambda pair: pair[0])
    due_probes.sort(key=lambda pair: pair[0])

    retry_pending_batch = [u for _, u in due_retries[:MAX_RETRY_PENDING_PER_RUN]]
    overflow_retries = [u for _, u in due_retries[MAX_RETRY_PENDING_PER_RUN:]]

    recovery_probe_batch = [u for _, u in due_probes[:MAX_RECOVERY_PROBES_PER_RUN]]
    overflow_probes = [u for _, u in due_probes[MAX_RECOVERY_PROBES_PER_RUN:]]

    active_sources: List[str] = []
    seen_active: Set[str] = set()
    for u in fresh_or_healthy + retry_pending_batch + recovery_probe_batch:
        if u not in seen_active:
            seen_active.add(u)
            active_sources.append(u)

    return {
        "active_sources": active_sources,
        "retry_pending": retry_pending_batch,
        "recovery_probes": recovery_probe_batch,
        "deferred_temporary": deferred_temp + overflow_retries,
        "skipped_permanent": skipped_perm + overflow_probes,
    }


def summarize_failure_state(state_data: Dict[str, Any], now_ts: Optional[int] = None) -> Dict[str, Any]:
    ts = int(now_ts if now_ts is not None else time.time())
    sources_map: Dict[str, Dict[str, Any]] = state_data.get("sources") or {}

    counts = {
        STATE_HEALTHY: 0,
        STATE_TEMPORARY: 0,
        STATE_RETRY_PENDING: 0,
        STATE_PERMANENT: 0,
        "total_failed": 0,
    }
    reason_counts: Dict[str, int] = {}

    for _, rec in sources_map.items():
        if not isinstance(rec, dict):
            continue
        st = str(rec.get("state") or STATE_HEALTHY)
        next_retry = int(rec.get("next_retry_at", 0))
        rsn = str(rec.get("last_reason") or "unknown")

        if st == STATE_HEALTHY:
            counts[STATE_HEALTHY] += 1
        elif st == STATE_PERMANENT:
            counts[STATE_PERMANENT] += 1
            counts["total_failed"] += 1
            reason_counts[rsn] = reason_counts.get(rsn, 0) + 1
        else:
            counts["total_failed"] += 1
            reason_counts[rsn] = reason_counts.get(rsn, 0) + 1
            if next_retry <= ts:
                counts[STATE_RETRY_PENDING] += 1
            else:
                counts[STATE_TEMPORARY] += 1

    return {
        "updated_at": ts,
        "counts": counts,
        "recovery_stats": dict(state_data.get("recovery_stats") or {}),
        "top_failure_reasons": dict(sorted(reason_counts.items(), key=lambda x: x[1], reverse=True)[:15]),
    }


def save_failure_state(state_data: Dict[str, Any], path: Path = FAILURE_STATE_JSON, now_ts: Optional[int] = None) -> Dict[str, Any]:
    ts = int(now_ts if now_ts is not None else time.time())
    state_data["updated_at"] = ts
    state_data["summary"] = summarize_failure_state(state_data, now_ts=ts)
    atomic_write_json(path, state_data)
    return state_data


@dataclass
class RuntimeGuardState:
    lock: threading.Lock = field(default_factory=threading.Lock)
    network_failures: int = 0
    rate_limit_hits: int = 0
    rate_limit_until: float = 0.0
    host_failures: Dict[str, int] = field(default_factory=dict)
    blocked_hosts: Set[str] = field(default_factory=set)

    def _host_of(self, url: str) -> str:
        parsed = safe_urlparse(url)
        return (parsed.hostname or "").lower() if parsed else ""

    def is_host_blocked(self, url: str) -> bool:
        host = self._host_of(url)
        if not host:
            return False
        with self.lock:
            return host in self.blocked_hosts

    def wait_if_rate_limited(self) -> None:
        sleep_for = 0.0
        with self.lock:
            now = time.monotonic()
            if self.rate_limit_until > now:
                sleep_for = min(10.0, self.rate_limit_until - now)
        if sleep_for > 0:
            time.sleep(sleep_for)

    def record_http_429(self, url: str, retry_after_header: str = "") -> None:
        cooldown = RATE_LIMIT_COOLDOWN_SEC
        if retry_after_header:
            try:
                cooldown = max(2.0, min(60.0, float(retry_after_header.strip())))
            except ValueError:
                pass
        host = self._host_of(url)
        with self.lock:
            self.rate_limit_hits += 1
            self.rate_limit_until = max(self.rate_limit_until, time.monotonic() + cooldown)
            if host:
                self.host_failures[host] = self.host_failures.get(host, 0) + 1
                if self.host_failures[host] >= HOST_FAILURE_THRESHOLD:
                    self.blocked_hosts.add(host)

    def record_network_failure(self, url: str) -> None:
        host = self._host_of(url)
        with self.lock:
            self.network_failures += 1
            if host:
                self.host_failures[host] = self.host_failures.get(host, 0) + 1
                if self.host_failures[host] >= HOST_FAILURE_THRESHOLD:
                    self.blocked_hosts.add(host)

    def record_success(self, url: str) -> None:
        host = self._host_of(url)
        with self.lock:
            if host:
                self.host_failures[host] = 0
                self.blocked_hosts.discard(host)


GUARD = RuntimeGuardState()


def http_get(
    url: str,
    max_bytes: int = 262144,
    timeout: float = HTTP_TIMEOUT,
    referer: Optional[str] = None,
) -> Tuple[int, Dict[str, str], bytes, str]:
    if not safe_urlparse(url):
        return 0, {}, b"", url
    if GUARD.is_host_blocked(url):
        return 0, {}, b"", url

    GUARD.wait_if_rate_limited()
    headers = get_headers_for_url(url, referer=referer)

    try:
        req = urllib.request.Request(url, headers=headers, method="GET")
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            final_url = resp.geturl() or url
            hdrs = {
                str(k).lower(): str(v)
                for k, v in (resp.headers.items() if resp.headers else [])
            }
            data = resp.read(max_bytes) if max_bytes > 0 else resp.read()
            if status == 429:
                GUARD.record_http_429(final_url or url, hdrs.get("retry-after", ""))
            elif 200 <= status < 400:
                GUARD.record_success(final_url or url)
            return status, hdrs, data or b"", final_url
    except urllib.error.HTTPError as exc:
        hdrs = {
            str(k).lower(): str(v)
            for k, v in (exc.headers.items() if exc.headers else [])
        }
        code = int(exc.code)
        if code == 429:
            GUARD.record_http_429(url, hdrs.get("retry-after", ""))
        elif code >= 500:
            GUARD.record_network_failure(url)
        body = b""
        try:
            body = exc.read(4096) or b""
        except Exception:
            pass
        return code, hdrs, body, exc.geturl() or url
    except Exception:
        GUARD.record_network_failure(url)
        return 0, {}, b"", url


# =====================================================================
# STAGES 2 TO 6: VALIDATION, ACCESSIBILITY, TYPE, PLAYABILITY & ID
# =====================================================================
def stage_url_validation(raw_url: str) -> Tuple[bool, str, str]:
    cleaned = clean_url(raw_url)
    if not cleaned:
        return False, "", "invalid_or_empty_url"
    parsed = safe_urlparse(cleaned)
    if not parsed or parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False, "", "malformed_url_structure"
    # Enforce strict HTTPS policy: block insecure http:// URLs at ingestion
    if parsed.scheme == "http":
        return False, "", "insecure_url"
    host = parsed.hostname.lower()
    if host in ("localhost", "127.0.0.1", "0.0.0.0", "example.com"):
        return False, "", "local_or_placeholder_host"
    if parsed.path.lower().endswith(NON_MEDIA_EXTENSIONS):
        return False, "", "non_media_extension"
    return True, cleaned, "url_valid"


def is_empty_or_tiny_response(data: bytes, min_bytes: int = 16) -> bool:
    return not data or len(data) < min_bytes or len(data.strip()) == 0


def stage_accessibility_check(url: str) -> Tuple[bool, Dict[str, str], bytes, str, int, str]:
    t0 = time.monotonic()
    st, hdrs, data, final_url = http_get(url, max_bytes=262144, timeout=HTTP_TIMEOUT)
    latency_ms = int((time.monotonic() - t0) * 1000)

    if st not in (200, 206):
        return False, hdrs, b"", final_url or url, latency_ms, f"http_{st}" if st else "network_unreachable"
    if is_empty_or_tiny_response(data, min_bytes=16):
        return False, hdrs, b"", final_url or url, latency_ms, "empty_response"

    ctype = (hdrs.get("content-type") or "").split(";", 1)[0].strip().lower()
    head_txt = data[:2048].lstrip().decode("utf-8", errors="ignore").lower()
    if ctype in BLOCKED_CONTENT_TYPES and "#extm3u" not in head_txt and "<mpd" not in head_txt:
        return False, hdrs, b"", final_url or url, latency_ms, f"blocked_content_type:{ctype}"
    if ctype.startswith("text/") and "#extm3u" not in head_txt and "<mpd" not in head_txt:
        return False, hdrs, b"", final_url or url, latency_ms, f"text_content_type:{ctype}"

    return True, hdrs, data, final_url or url, latency_ms, "accessible"


def is_valid_mpeg_ts_segment(data: bytes) -> bool:
    if not data or len(data) < 188:
        return False
    for start_off in range(min(len(data) - 188, 564)):
        if data[start_off] == 0x47:
            matched_packets = 1
            pos = start_off + 188
            while pos < len(data) and matched_packets < 5:
                if data[pos] == 0x47:
                    matched_packets += 1
                    pos += 188
                else:
                    break
            if matched_packets >= 2 or (len(data) < 376 and matched_packets == 1):
                return True
    return False


def stage_stream_type_detection(final_url: str, headers: Dict[str, str], data: bytes) -> Tuple[str, str]:
    txt = data.decode("utf-8", errors="ignore")
    low = txt.lstrip().lower()
    parsed = safe_urlparse(final_url)
    path_low = parsed.path.lower() if parsed else ""
    ctype_low = (headers.get("content-type") or "").lower()

    if "#extm3u" in low or path_low.endswith(".m3u8") or "mpegurl" in ctype_low:
        return "hls", txt
    if "<mpd" in low or path_low.endswith(".mpd") or "dash+xml" in ctype_low:
        return "dash", txt
    if path_low.endswith(".ts") or is_valid_mpeg_ts_segment(data):
        return "ts", ""
    return "media", ""


def has_drm(text: str) -> bool:
    low = (text or "").lower()
    return any(tok in low for tok in DRM_MARKERS)


def detect_expired_stream(url: str, body_text: str, headers: Optional[Dict[str, str]] = None) -> Tuple[bool, str]:
    low_body = (body_text or "").lower()
    low_url = (url or "").lower()
    hdr_status = ((headers or {}).get("x-stream-status") or "").lower()

    if len(low_body) <= 16384 and "#extm3u" not in low_body and "<mpd" not in low_body:
        for marker in EXPIRED_MARKERS:
            if marker in low_body:
                return True, f"expired_marker:{marker.replace(' ', '_')}"

    if any(tok in hdr_status for tok in ("expired", "invalid", "revoked", "unauthorized")):
        return True, "expired_header_status"

    parsed = safe_urlparse(low_url)
    if parsed:
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)
        now_epoch = int(time.time())
        for key in ("exp", "expires", "expire", "e", "st", "endtime", "valid_until"):
            for v in (qs.get(key) or []):
                v_clean = v.strip()
                if v_clean.isdigit() and len(v_clean) in (10, 13):
                    ts_val = int(v_clean) // (1000 if len(v_clean) == 13 else 1)
                    if 1_500_000_000 <= ts_val < (now_epoch - 60):
                        return True, f"expired_query_param:{key}"

    return False, "not_expired"


def is_valid_media_segment(data: bytes, headers: Optional[Dict[str, str]] = None) -> Tuple[bool, str]:
    if is_empty_or_tiny_response(data, min_bytes=16):
        return False, "empty_or_tiny_segment"

    head_txt = data[:1024].lstrip().decode("utf-8", errors="ignore").lower()
    is_exp, exp_rsn = detect_expired_stream("", head_txt, headers)
    if is_exp:
        return False, exp_rsn

    if any(tok in head_txt for tok in HTML_MARKERS) or head_txt.startswith(("<!doctype html", "<html", "<head", "<body", "{", "<?xml")):
        return False, "segment_is_html_or_text"
    if has_drm(head_txt):
        return False, "drm_protected"

    if is_valid_mpeg_ts_segment(data):
        return True, "valid_mpeg_ts_segment"
    if len(data) >= 8 and data[4:8] in (b"ftyp", b"styp", b"sidx", b"moof", b"moov", b"mdat", b"emsg"):
        return True, "valid_fmp4_segment"
    if len(data) >= 2 and data[0] == 0xFF and (data[1] & 0xF0) == 0xF0:
        return True, "valid_aac_adts_segment"
    if data[:3] == b"ID3" or data[:4] in (b"OggS", b"\x1a\x45\xdf\xa3"):
        return True, "valid_media_container"

    non_ascii = sum(1 for b in data[:512] if b >= 0x80)
    if non_ascii >= max(16, len(data[:512]) // 8):
        return True, "valid_binary_media_chunk"

    return False, "invalid_media_segment"


def validate_hls_manifest(manifest_text: str) -> Tuple[bool, str]:
    if not manifest_text or not manifest_text.strip():
        return False, "empty_hls_manifest"
    low = manifest_text.lower()
    if "#extm3u" not in low:
        return False, "missing_extm3u"
    if has_drm(low):
        return False, "drm_protected"
    if "#ext-x-endlist" in low and "#ext-x-media-sequence" not in low:
        return False, "hls_vod_not_live"
    if not any(tag in low for tag in ("#extinf:", "#ext-x-stream-inf:", "#ext-x-targetduration:", "#ext-x-media:")):
        return False, "malformed_hls_manifest"
    return True, "valid_hls_manifest"


def verify_hls(manifest_text: str, manifest_url: str, depth: int = 0) -> Tuple[bool, str]:
    valid_manifest, m_reason = validate_hls_manifest(manifest_text)
    if not valid_manifest:
        return False, m_reason

    variants: List[str] = []
    segments: List[str] = []
    next_is_variant = False

    for raw_line in (manifest_text or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#"):
            if line.upper().startswith("#EXT-X-STREAM-INF"):
                next_is_variant = True
            elif line.upper().startswith("#EXT-X-MAP:"):
                m = re.search(r'URI=(?:"([^"]+)"|\'([^\']+)\'|([^\s,]+))', line, re.I)
                if m:
                    u = clean_url(m.group(1) or m.group(2) or m.group(3) or "", manifest_url)
                    if u and u not in segments:
                        segments.append(u)
            continue

        u = clean_url(line, manifest_url)
        if not u:
            next_is_variant = False
            continue
        parsed_u = safe_urlparse(u)
        if next_is_variant or (parsed_u and parsed_u.path.lower().endswith(".m3u8")):
            if u not in variants:
                variants.append(u)
        else:
            if u not in segments:
                segments.append(u)
        next_is_variant = False

    for seg in segments[:3]:
        st, hdrs, seg_bytes, _ = http_get(seg, max_bytes=65536, timeout=min(HTTP_TIMEOUT, 6.0), referer=manifest_url)
        if st in (200, 206) and not is_empty_or_tiny_response(seg_bytes, min_bytes=16):
            ok_seg, seg_rsn = is_valid_media_segment(seg_bytes, hdrs)
            if ok_seg:
                return True, f"verified_hls_segment:{seg_rsn}"

    if depth < 2:
        for var in variants[:3]:
            st, hdrs, var_bytes, final_var = http_get(var, max_bytes=262144, timeout=HTTP_TIMEOUT, referer=manifest_url)
            if st in (200, 206) and not is_empty_or_tiny_response(var_bytes, min_bytes=16):
                var_txt = var_bytes.decode("utf-8", errors="ignore")
                is_exp, _ = detect_expired_stream(final_var or var, var_txt, hdrs)
                if is_exp or has_drm(var_txt):
                    continue
                if "#extm3u" in var_txt.lower():
                    ok, rsn = verify_hls(var_txt, final_var or var, depth=depth + 1)
                    if ok:
                        return True, f"verified_hls_variant:{rsn}"
                else:
                    ok_seg, seg_rsn = is_valid_media_segment(var_bytes, hdrs)
                    if ok_seg:
                        return True, f"verified_hls_variant_media:{seg_rsn}"

    return False, "hls_no_playable_segment"


def verify_dash(mpd_text: str, mpd_url: str) -> Tuple[bool, str]:
    low = (mpd_text or "").lower()
    if "<mpd" not in low:
        return False, "invalid_dash_manifest"
    if has_drm(low):
        return False, "drm_protected"
    if 'type="static"' in low or "type='static'" in low:
        return False, "dash_static_vod"

    try:
        clean_xml = re.sub(r'\sxmlns(?:[:\w-]+)?="[^"]+"', "", mpd_text, count=12)
        root = ET.fromstring(clean_xml)
    except Exception:
        return False, "dash_xml_error"

    seg_urls: List[str] = []
    for rep in root.findall(".//Representation"):
        tmpl = rep.find("SegmentTemplate")
        if tmpl is not None:
            start_num = int(tmpl.attrib.get("startNumber") or 1)
            rep_id = rep.attrib.get("id", "1")
            bw = rep.attrib.get("bandwidth", "1000000")
            for attr in ("initialization", "media"):
                pat = tmpl.attrib.get(attr, "")
                if pat:
                    exp = pat.replace("$RepresentationID$", rep_id).replace("$Bandwidth$", bw)
                    exp = re.sub(
                        r"\$Number(?:%0(\d+)d)?\$",
                        lambda m: f"{start_num:0{int(m.group(1) or 1)}d}",
                        exp,
                    )
                    u = clean_url(exp.replace("$$", "$"), mpd_url)
                    if u and u not in seg_urls:
                        seg_urls.append(u)
        if len(seg_urls) >= 3:
            break

    for seg in seg_urls[:3]:
        st, hdrs, seg_bytes, _ = http_get(seg, max_bytes=65536, timeout=min(HTTP_TIMEOUT, 6.0), referer=mpd_url)
        if st in (200, 206) and not is_empty_or_tiny_response(seg_bytes, min_bytes=16):
            ok_seg, _ = is_valid_media_segment(seg_bytes, hdrs)
            if ok_seg:
                return True, "verified_dash_segment"

    return False, "dash_segment_failed"


def stage_playability_check(
    final_url: str,
    headers: Dict[str, str],
    data: bytes,
    stream_kind: str,
    manifest_text: str,
) -> Tuple[bool, str]:
    txt = manifest_text or data.decode("utf-8", errors="ignore")
    low = txt.lstrip().lower()

    if any(tok in low[:2048] for tok in HTML_MARKERS) or low.startswith(("<!doctype html", "<html", "<head", "<body", "<script", "<form")):
        return False, "html_error_or_login_page"

    is_exp, exp_rsn = detect_expired_stream(final_url, txt, headers)
    if is_exp:
        return False, exp_rsn

    if has_drm(txt):
        return False, "drm_protected"

    if stream_kind == "hls":
        return verify_hls(txt, final_url)
    if stream_kind == "dash":
        return verify_dash(txt, final_url)
    if stream_kind == "ts":
        ok = is_valid_mpeg_ts_segment(data)
        return ok, "verified_mpeg_ts" if ok else "invalid_ts_segment"

    return is_valid_media_segment(data, headers)


def stage_channel_identification(
    raw_name: str,
    final_url: str,
    extinf_meta: Optional[Dict[str, str]] = None,
    group_title: str = "",
) -> Tuple[str, str, str, Dict[str, Any]]:
    raw_clean = re.sub(r"\s+", " ", str(raw_name or "")).strip()
    ident = build_advanced_channel_identity(raw_clean, final_url, extinf_meta=extinf_meta, group_title=group_title)
    quality = ident["quality"]
    canonical_key = ident["canonical_key"]
    canonical_display = ident["display_name"]

    if raw_clean and raw_clean.lower() not in ("unknown", "unnamed", "channel", "live", "stream", "playlist", "index"):
        display_name = raw_clean
    else:
        display_name = f"{canonical_display} {quality}" if quality in ("4K", "FHD", "HD") else canonical_display

    return display_name, canonical_key, quality, ident


def evaluate_candidate_pipeline(
    item: Dict[str, str],
    stream_stats: Dict[str, Any],
) -> Tuple[bool, Optional[Dict[str, Any]], str]:
    raw_url = item.get("url", "")
    url_ok, valid_url, url_rsn = stage_url_validation(raw_url)
    if not url_ok:
        return False, None, f"stage_url_validation:{url_rsn}"

    acc_ok, hdrs, data, final_url, latency_ms, acc_rsn = stage_accessibility_check(valid_url)
    if not acc_ok:
        return False, None, f"stage_accessibility:{acc_rsn}"

    stream_kind, manifest_txt = stage_stream_type_detection(final_url, hdrs, data)

    play_ok, play_rsn = stage_playability_check(final_url, hdrs, data, stream_kind, manifest_txt)
    if not play_ok:
        return False, None, f"stage_playability:{play_rsn}"

    ext_meta = {
        "tvg_id": item.get("tvg_id", ""),
        "tvg_name": item.get("epg_name", ""),
        "tvg_language": item.get("language", ""),
        "tvg_country": item.get("country", ""),
    }
    channel_name, canonical_key, quality_tag, ident_meta = stage_channel_identification(
        item.get("name", ""),
        final_url,
        extinf_meta=ext_meta,
        group_title=item.get("group", ""),
    )
    hist_cat = HISTORICAL_CATEGORY_CACHE.get(canonical_key, "")
    channel_group, cat_corrected = auto_correct_channel_category(
        channel_name,
        item.get("group", ""),
        final_url,
        epg_name=item.get("epg_name", ""),
        language=item.get("language", ""),
        country=item.get("country", ""),
        historical_category=hist_cat,
    )
    auth_drm_status = _detect_auth_drm_status(final_url, hdrs, manifest_txt or data[:2048].decode("utf-8", errors="ignore"))

    approved_channel = {
        "name": channel_name,
        "canonical_key": canonical_key,
        "composite_identity": ident_meta.get("composite_identity", canonical_key),
        "epg_id": ident_meta.get("epg_id", ""),
        "country": ident_meta.get("country", "INTL"),
        "language": ident_meta.get("language", "English"),
        "quality": quality_tag,
        "group": channel_group,
        "category_corrected": cat_corrected,
        "auth_drm_status": auth_drm_status,
        "url": valid_url,
        "final_url": final_url,
        "source_domain": extract_domain(final_url or valid_url),
        "kind": stream_kind,
        "reason": play_rsn,
        "latency_ms": latency_ms,
        "source_url": item.get("source_url", ""),
        "status": "APPROVED_CHANNEL",
    }
    approved_channel["rank_score"] = compute_stream_rank_score(
        approved_channel,
        stream_stats,
        host_blocked=GUARD.is_host_blocked(valid_url),
    )
    return True, approved_channel, f"approved:{play_rsn}"


def _parse_m3u_feed_items(feed_url: str, default_group: str = "Bangla") -> Tuple[bool, List[Dict[str, str]], str]:
    st, hdrs, data, final_url = http_get(feed_url, max_bytes=2_000_000, timeout=HTTP_TIMEOUT)
    if st not in (200, 206):
        return False, [], f"http_{st}" if st else "network_error"
    if is_empty_or_tiny_response(data, min_bytes=7):
        return False, [], "empty_feed"
    txt = data.decode("utf-8", errors="ignore")
    if "#extm3u" not in txt.lower():
        return False, [], "not_m3u_playlist"
    is_exp, exp_rsn = detect_expired_stream(final_url or feed_url, txt, hdrs)
    if is_exp:
        return False, [], exp_rsn
    if has_drm(txt):
        return False, [], "drm_protected"

    items: List[Dict[str, str]] = []
    pending_name = ""
    pending_group = default_group
    pending_extinf = ""
    for raw_line in txt.splitlines():
        line = raw_line.strip()
        if not line or line.upper().startswith("#EXTM3U"):
            continue
        if line.upper().startswith("#EXTINF"):
            pending_extinf = line
            pending_name = ""
            pending_group = default_group
            if "," in line:
                pending_name = line.rsplit(",", 1)[1].strip()
            if not pending_name:
                m_tvg = re.search(r'tvg-name=(?:"([^"]*)"|\'([^\']*)\')', line, re.I)
                if m_tvg:
                    pending_name = (m_tvg.group(1) if m_tvg.group(1) is not None else m_tvg.group(2) or "").strip()
            m_grp = re.search(r'group-title=(?:"([^"]*)"|\'([^\']*)\')', line, re.I)
            if m_grp:
                g_val = (m_grp.group(1) if m_grp.group(1) is not None else m_grp.group(2) or "").strip()
                if g_val:
                    pending_group = g_val
            continue
        if line.startswith("#"):
            continue
        u = clean_url(line, final_url or feed_url)
        if u:
            ext_meta = _extract_extinf_metadata(pending_extinf)
            epg_val = ext_meta.get("tvg_name") or ext_meta.get("tvg_id") or ""
            items.append({
                "name": pending_name,
                "tvg_id": ext_meta.get("tvg_id", ""),
                "epg_name": epg_val,
                "language": ext_meta.get("tvg_language", ""),
                "country": ext_meta.get("tvg_country", ""),
                "group": pending_group or default_group,
                "url": u,
                "source_url": feed_url,
                "source_type": "playlist",
            })
        pending_name = ""
        pending_group = default_group
        pending_extinf = ""
    return True, items, "feed_ok"


def _extract_json_stream_items(obj: Any, base_url: str, out: List[Tuple[str, str, str]]) -> None:
    if isinstance(obj, list):
        for item in obj:
            _extract_json_stream_items(item, base_url, out)
    elif isinstance(obj, dict):
        name = str(obj.get("name") or obj.get("title") or obj.get("tvg_name") or obj.get("channel_name") or "").strip()
        group = str(obj.get("group") or obj.get("category") or obj.get("group_title") or "JSON API").strip()
        for key in ("url", "stream_url", "m3u8", "hls", "mpd", "ts", "link", "play_url"):
            val = obj.get(key)
            if isinstance(val, str):
                u = clean_url(val, base_url)
                if u:
                    out.append((name, group, u))
        for val in obj.values():
            if isinstance(val, (dict, list)):
                _extract_json_stream_items(val, base_url, out)


def _parse_json_api_items(api_url: str, default_group: str = "JSON API") -> Tuple[bool, List[Dict[str, str]], str]:
    st, hdrs, data, final_url = http_get(api_url, max_bytes=2_000_000, timeout=HTTP_TIMEOUT)
    if st not in (200, 206):
        return False, [], f"http_{st}" if st else "network_error"
    if is_empty_or_tiny_response(data, min_bytes=2):
        return False, [], "empty_json_api"
    txt = data.decode("utf-8", errors="ignore")
    is_exp, exp_rsn = detect_expired_stream(final_url or api_url, txt, hdrs)
    if is_exp:
        return False, [], exp_rsn

    raw_hits: List[Tuple[str, str, str]] = []
    try:
        parsed = json.loads(txt)
        _extract_json_stream_items(parsed, final_url or api_url, raw_hits)
    except Exception:
        for m in URL_RE.findall(txt):
            u = clean_url(m, final_url or api_url)
            if u and any(ext in u.lower() for ext in (".m3u8", ".mpd", ".ts")):
                raw_hits.append(("", default_group, u))

    items: List[Dict[str, str]] = []
    seen: Set[str] = set()
    for name, grp, u in raw_hits:
        if u not in seen:
            seen.add(u)
            items.append({
                "name": name,
                "group": grp or default_group,
                "url": u,
                "source_url": api_url,
                "source_type": "json_api_stream",
            })
    return True, items, "json_api_ok"


def update_long_term_source_history(
    current_metrics: Dict[str, Dict[str, Any]],
    failure_state: Dict[str, Any],
    stream_outcomes: Dict[str, bool],
    now_ts: int,
) -> Dict[str, Any]:
    prev_hist = load_json_dict(SOURCE_HISTORY_JSON)
    hist_sources: Dict[str, Dict[str, Any]] = {}
    if isinstance(prev_hist.get("sources"), dict):
        for k, v in prev_hist["sources"].items():
            if isinstance(v, dict):
                hist_sources[k] = dict(v)

    stream_stats: Dict[str, Dict[str, Any]] = {}
    if isinstance(prev_hist.get("streams"), dict):
        for k, v in prev_hist["streams"].items():
            if isinstance(v, dict):
                stream_stats[k] = dict(v)

    for su, ok_flag in stream_outcomes.items():
        srec = stream_stats.get(su) or {"checks": 0, "successes": 0, "recent_failures": 0}
        srec["checks"] = int(srec.get("checks", 0)) + 1
        if ok_flag:
            srec["successes"] = int(srec.get("successes", 0)) + 1
            srec["recent_failures"] = max(0, int(srec.get("recent_failures", 0)) - 1)
            srec["last_success"] = now_ts
        else:
            srec["recent_failures"] = min(10, int(srec.get("recent_failures", 0)) + 1)
        srec["last_checked"] = now_ts
        stream_stats[su] = srec

    f_sources = failure_state.get("sources") if isinstance(failure_state.get("sources"), dict) else {}

    for src_u, m in current_metrics.items():
        old = hist_sources.get(src_u, {})
        runs = int(old.get("runs", 0)) + 1
        total_playable = int(old.get("total_playable", 0)) + int(m.get("playable_streams", 0))
        total_extracted = int(old.get("total_extracted", 0)) + int(m.get("extracted_urls", 0))
        prev_trust = float(old.get("trust_score", 50.0))

        playable_now = int(m.get("playable_streams", 0))
        feed_ok_now = bool(m.get("feed_ok", False))
        f_rec = f_sources.get(src_u) if isinstance(f_sources.get(src_u), dict) else {}
        rec_count = int(f_rec.get("recovery_count", old.get("recovery_count", 0)))

        if playable_now > 0:
            delta = min(22.0, 5.0 + playable_now * 0.5)
        elif feed_ok_now:
            delta = -1.0
        else:
            delta = -5.0

        new_trust = round(max(5.0, min(100.0, prev_trust * 0.85 + (prev_trust + delta) * 0.15)), 2)
        hist_sources[src_u] = {
            "source_type": m.get("source_type", old.get("source_type", "unknown")),
            "runs": runs,
            "total_extracted": total_extracted,
            "total_playable": total_playable,
            "last_playable": playable_now,
            "last_feed_ok": feed_ok_now,
            "failure_state": str(f_rec.get("state") or STATE_HEALTHY),
            "recovery_count": rec_count,
            "trust_score": new_trust,
            "last_seen": now_ts,
        }

    out = {
        "updated_at": now_ts,
        "total_tracked_sources": len(hist_sources),
        "sources": hist_sources,
        "streams": stream_stats,
    }
    atomic_write_json(SOURCE_HISTORY_JSON, out, compact=True)
    return out


# =====================================================================
# STAGE 1: DISCOVERED INGESTION (WITH EXPANSION + ROTATION)
# =====================================================================
def ingest_discovered_candidates(
    discovery_data: Dict[str, Any],
    synth_data: Dict[str, Any],
    history_data: Dict[str, Any],
    failure_state: Dict[str, Any],
    now_ts: int,
) -> Tuple[List[Dict[str, str]], Dict[str, Dict[str, Any]], Dict[str, Any]]:
    expanded_discovery = expand_multi_source_discovery(discovery_data)
    hist_sources = history_data.get("sources") if isinstance(history_data, dict) else {}
    if not isinstance(hist_sources, dict):
        hist_sources = {}

    def src_trust(u: str) -> float:
        rec = hist_sources.get(u)
        return float(rec.get("trust_score", 50.0)) if isinstance(rec, dict) else 50.0

    raw_playlists = sorted(
        {clean_url(str(u)) for u in (expanded_discovery.get("playlists") or []) if clean_url(str(u))},
        key=src_trust,
        reverse=True,
    )
    raw_direct = sorted(
        {clean_url(str(u)) for u in (expanded_discovery.get("direct_streams") or []) if clean_url(str(u))},
        key=src_trust,
        reverse=True,
    )
    raw_json_apis = sorted(
        {clean_url(str(u)) for u in (expanded_discovery.get("json_api_streams") or []) if clean_url(str(u))},
        key=src_trust,
        reverse=True,
    )

    sched_pl = partition_sources_by_schedule(raw_playlists, failure_state, now_ts=now_ts)
    sched_dir = partition_sources_by_schedule(raw_direct, failure_state, now_ts=now_ts)
    sched_api = partition_sources_by_schedule(raw_json_apis, failure_state, now_ts=now_ts)

    rot_pl = select_rotated_sources(sched_pl["active_sources"], failure_state, now_ts=now_ts, batch_size=ROTATION_BATCH_SIZE)
    rot_api = select_rotated_sources(sched_api["active_sources"], failure_state, now_ts=now_ts, batch_size=ROTATION_BATCH_SIZE)

    priority_scores: Dict[str, float] = {**rot_pl["priority_scores"], **rot_api["priority_scores"]}
    source_tiers: Dict[str, str] = {**rot_pl["tiers"], **rot_api["tiers"]}

    schedule_summary = {
        "retry_pending_due": len(sched_pl["retry_pending"]) + len(sched_dir["retry_pending"]) + len(sched_api["retry_pending"]),
        "permanent_recovery_probes": len(sched_pl["recovery_probes"]) + len(sched_dir["recovery_probes"]) + len(sched_api["recovery_probes"]),
        "deferred_temporary": len(sched_pl["deferred_temporary"]) + len(sched_dir["deferred_temporary"]) + len(sched_api["deferred_temporary"]),
        "skipped_permanent": len(sched_pl["skipped_permanent"]) + len(sched_dir["skipped_permanent"]) + len(sched_api["skipped_permanent"]),
        "rotation_playlist_new": rot_pl["new_sources_count"],
        "rotation_playlist_retested_failed": rot_pl["failed_retested_count"],
        "rotation_api_new": rot_api["new_sources_count"],
        "rotation_api_retested_failed": rot_api["failed_retested_count"],
        "rotation_novel_domains": rot_pl["novel_domain_count"] + rot_api["novel_domain_count"],
        "rotation_stale_rechecked": rot_pl["stale_rechecked_count"] + rot_api["stale_rechecked_count"],
        "rotation_rotated_known": rot_pl["rotated_existing_count"] + rot_api["rotated_existing_count"],
    }

    source_metrics: Dict[str, Dict[str, Any]] = {}
    discovered_candidates: List[Dict[str, str]] = []
    seen_urls: Set[str] = set()

    def add_discovered(item: Dict[str, str]) -> None:
        u = item.get("url", "")
        if not u:
            return
        u_key = normalize_url_key(u)
        if u_key in seen_urls:
            return
        seen_urls.add(u_key)
        discovered_candidates.append(item)

    for p_url in rot_pl["selected_sources"]:
        ok, p_items, feed_rsn = _parse_m3u_feed_items(p_url, default_group="Bangla")
        source_metrics[p_url] = {
            "source_type": "playlist",
            "feed_ok": ok,
            "feed_reason": feed_rsn,
            "extracted_urls": len(p_items),
            "playable_streams": 0,
            "allowed_category_matches": 0,
        }
        for it in p_items:
            add_discovered(it)

    for d_url in sched_dir["active_sources"]:
        source_metrics[d_url] = {
            "source_type": "direct_stream",
            "feed_ok": True,
            "feed_reason": "direct_stream_seed",
            "extracted_urls": 1,
            "playable_streams": 0,
            "allowed_category_matches": 0,
        }
        add_discovered({
            "name": "",
            "group": "Direct TS",
            "url": d_url,
            "source_url": d_url,
            "source_type": "direct_stream",
        })

    for j_url in rot_api["selected_sources"]:
        ok, j_items, api_rsn = _parse_json_api_items(j_url, default_group="JSON API")
        source_metrics[j_url] = {
            "source_type": "json_api_stream",
            "feed_ok": ok,
            "feed_reason": api_rsn,
            "extracted_urls": len(j_items),
            "playable_streams": 0,
            "allowed_category_matches": 0,
        }
        for it in j_items:
            add_discovered(it)

    endpoints_map = synth_data.get("endpoints") if isinstance(synth_data, dict) else {}
    if isinstance(endpoints_map, dict):
        for ep_url, rec in endpoints_map.items():
            if not isinstance(rec, dict):
                continue
            v_streams = rec.get("verified_streams") or []
            if not isinstance(v_streams, list) or not v_streams:
                continue
            source_metrics.setdefault(
                ep_url,
                {
                    "source_type": "synthesized_ott",
                    "feed_ok": True,
                    "feed_reason": "synthesized_ott_ok",
                    "extracted_urls": len(v_streams),
                    "playable_streams": 0,
                    "allowed_category_matches": 0,
                },
            )
            for vs in v_streams:
                su = clean_url(str(vs.get("url") if isinstance(vs, dict) else vs))
                if su:
                    add_discovered({
                        "name": "",
                        "group": "OTT",
                        "url": su,
                        "source_url": ep_url,
                        "source_type": "synthesized_ott",
                    })

    if DISCOVERED_IMPORTED_M3U.exists():
        try:
            imported_text = DISCOVERED_IMPORTED_M3U.read_text(encoding="utf-8", errors="ignore")
            _, imported_entries = parse_m3u_to_channel_dicts(imported_text)
            imported_source_key = str(DISCOVERED_IMPORTED_M3U)
            source_metrics.setdefault(
                imported_source_key,
                {
                    "source_type": "discovered_imported",
                    "feed_ok": bool(imported_entries),
                    "feed_reason": "discovered_imported_m3u_ok" if imported_entries else "empty_discovered_imported_m3u",
                    "extracted_urls": len(imported_entries),
                    "playable_streams": 0,
                    "allowed_category_matches": 0,
                },
            )
            for ie in imported_entries:
                src_u = str(ie.get("source_url") or "").strip()
                if not src_u or src_u == ie.get("url"):
                    src_u = imported_source_key
                add_discovered({
                    "name": ie.get("name") or "",
                    "tvg_id": ie.get("canonical_key") or "",
                    "epg_name": ie.get("name") or "",
                    "group": ie.get("group") or "General",
                    "url": ie["url"],
                    "source_url": src_u,
                    "source_type": "discovered_imported",
                })
        except Exception as exc:
            log(f"Failed ingesting {DISCOVERED_IMPORTED_M3U}: {exc}")

    if LAST_GOOD_PLAYLIST_M3U.exists():
        _, prev_entries = parse_m3u_to_channel_dicts(LAST_GOOD_PLAYLIST_M3U.read_text(encoding="utf-8", errors="ignore"))
        for pe in prev_entries:
            add_discovered({
                "name": pe.get("name") or "",
                "group": pe.get("group") or "General",
                "url": pe["url"],
                "source_url": str(LAST_GOOD_PLAYLIST_M3U),
                "source_type": "last_good_carryover",
            })

    rec_q_data = load_json_dict(RECOVERY_QUEUE_JSON)
    rec_channels_map = rec_q_data.get("channels") if isinstance(rec_q_data.get("channels"), dict) else {}
    for ck, r_rec in rec_channels_map.items():
        if not isinstance(r_rec, dict):
            continue
        disp = str(r_rec.get("display_name") or ck)
        cat = str(r_rec.get("category") or "General")
        for bu in (r_rec.get("backup_urls") or [])[:MAX_BACKUPS_PER_CHANNEL]:
            bu_clean = clean_url(str(bu))
            if bu_clean:
                add_discovered({
                    "name": disp,
                    "group": cat,
                    "url": bu_clean,
                    "source_url": "recovery_backup_pool",
                    "source_type": "recovery_backup_pool",
                })

    intel_all = load_json_dict(SOURCE_INTELLIGENCE_JSON).get("sources")
    discovered_candidates, fair_summary = fair_order_candidates(
        discovered_candidates,
        priority_scores=priority_scores,
        tiers=source_tiers,
        hist_sources=hist_sources,
        intel_sources=intel_all if isinstance(intel_all, dict) else {},
        stream_stats=history_data.get("streams") if isinstance(history_data.get("streams"), dict) else {},
        now_ts=now_ts,
        limit=MAX_VERIFY_STREAMS,
    )
    schedule_summary.update(fair_summary)

    # --- Synthesized verified streams from TXT file (new) ---
    synth_verified = _parse_synthesized_verified_streams_txt()
    for stream in synth_verified:
        add_discovered(stream)
    source_metrics.setdefault(
        "synthesized_channel_scraper",
        {
            "source_type": "synthesized_verified_streams",
            "feed_ok": bool(synth_verified),
            "feed_reason": "synthesized_verified_streams_txt" if synth_verified else "no_streams",
            "extracted_urls": len(synth_verified),
            "playable_streams": 0,
            "allowed_category_matches": 0,
        },
    )
    _save_synthesized_verified_streams_json(synth_verified)

    return discovered_candidates, source_metrics, schedule_summary


def _parse_synthesized_verified_streams_txt() -> List[Dict[str, str]]:
    """
    Parse synthesized_verified_streams.txt (plain URL list) into structured candidate dicts.
    Supports:
      - One URL per line
      - Blank lines and lines starting with '#' (comments) are ignored
      - URL normalization via clean_url()
    Returns list of dicts with keys: url, name, group, source_url, source_type, verified
    """
    txt_path = Path("synthesized_verified_streams.txt")
    if not txt_path.exists():
        log("synthesized_verified_streams.txt not found; skipping synthesized verified streams ingestion.")
        return []

    try:
        raw_text = txt_path.read_text(encoding="utf-8", errors="ignore")
    except Exception as exc:
        log(f"Failed reading synthesized_verified_streams.txt: {exc}")
        return []

    candidates: List[Dict[str, str]] = []
    seen_urls: Set[str] = set()

    for line in raw_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue

        # Extract URL - support both plain URL and EXTINF-style lines
        url = ""
        if line.startswith("http://") or line.startswith("https://"):
            url = line
        else:
            # Try to extract URL from EXTINF or other formats
            import re
            url_match = re.search(r"https?://[^\s]+", line)
            if url_match:
                url = url_match.group(0)

        if not url:
            continue

        clean_u = clean_url(url)
        if not clean_u or clean_u in seen_urls:
            continue

        seen_urls.add(clean_u)
        
        # Extract domain as source
        parsed = safe_urlparse(clean_u)
        source_domain = parsed.hostname if parsed else "unknown"
        if source_domain and source_domain.startswith("www."):
            source_domain = source_domain[4:]

        # Infer channel name from URL path if possible
        channel_name = ""
        if parsed and parsed.path:
            stem = Path(parsed.path).stem
            if stem:
                channel_name = re.sub(r"[_-]+", " ", stem).strip()
                if channel_name:
                    channel_name = channel_name.capitalize()

        candidates.append({
            "url": clean_u,
            "name": channel_name or "Synthesized Verified Stream",
            "group": "OTT",
            "source_url": f"https://{source_domain}" if source_domain != "unknown" else "synthesized_channel_scraper",
            "source_type": "synthesized_verified_streams",
            "verified": "true",
        })

    log(f"Parsed {len(candidates)} unique verified streams from synthesized_verified_streams.txt")
    return candidates


def _save_synthesized_verified_streams_json(candidates: List[Dict[str, str]]) -> None:
    """Save parsed synthesized verified streams to structured JSON file."""
    if not candidates:
        return

    payload = {
        "updated_at": int(time.time()),
        "updated_at_utc": format_utc_timestamp(int(time.time())),
        "streams": candidates,
    }
    atomic_write_json(SYNTH_VERIFIED_STREAMS_JSON, payload, compact=True)


def is_allowed_category(group_name: str, allowed_categories: Set[str]) -> bool:
    g_low = (group_name or "").strip().lower()
    if not g_low:
        return True
    if g_low in allowed_categories:
        return True
    return any(cat in g_low for cat in allowed_categories)


def _category_priority_index(group_name: str) -> int:
    g_low = (group_name or "").strip().lower()
    for idx, cat in enumerate(CATEGORY_PRIORITY_ORDER):
        if g_low == cat.lower():
            return idx
    return len(CATEGORY_PRIORITY_ORDER) + 10


def prune_large_json_files(
    max_entries: Dict[str, int] = None,
    max_age_days: Dict[str, int] = None,
) -> Dict[str, int]:
    """
    Prune large JSON files to prevent repository bloat.
    Truncates arrays/objects to max_entries and removes entries older than max_age_days.
    Returns dict of {filename: entries_removed}.
    """
    if max_entries is None:
        max_entries = {
            "source_history.json": 1000,
            "source_intelligence.json": 500,
            "discovered_sources.json": 2000,
            "channel_recovery_queue.json": 500,
            "source_failure_state.json": 500,
            "performance_history.json": 500,
        }
    if max_age_days is None:
        max_age_days = {
            "source_history.json": 90,
            "source_intelligence.json": 90,
            "discovered_sources.json": 30,
            "channel_recovery_queue.json": 60,
            "source_failure_state.json": 60,
            "performance_history.json": 90,
        }

    now_ts = int(time.time())
    cutoff_ts = {k: now_ts - (v * 86400) for k, v in max_age_days.items()}
    removed_counts = {}

    for filename, max_e in max_entries.items():
        path = Path(filename)
        if not path.exists():
            continue
        try:
            data = load_json_dict(path)
            if not isinstance(data, dict):
                continue

            original_size = len(json.dumps(data))
            removed = 0

            # Handle different JSON structures
            if "runs" in data and isinstance(data["runs"], list):
                # performance_history.json format
                cutoff = cutoff_ts.get(filename, 0)
                new_runs = [r for r in data["runs"] if int(r.get("ts", 0)) >= cutoff]
                removed = len(data["runs"]) - len(new_runs)
                if len(new_runs) > max_e:
                    removed += len(new_runs) - max_e
                    new_runs = new_runs[-max_e:]
                data["runs"] = new_runs

            elif "sources" in data and isinstance(data["sources"], dict):
                # source_history.json, source_intelligence.json, source_failure_state.json
                sources = data["sources"]
                keys_to_remove = []
                for src_key, src_data in sources.items():
                    if isinstance(src_data, dict):
                        last_seen = int(src_data.get("last_seen", 0))
                        if last_seen and last_seen < cutoff_ts.get(filename, 0):
                            keys_to_remove.append(src_key)
                for k in keys_to_remove:
                    sources.pop(k)
                    removed += 1
                if len(sources) > max_e:
                    # Keep most recent by last_seen
                    sorted_sources = sorted(
                        sources.items(),
                        key=lambda kv: kv[1].get("last_seen", 0) if isinstance(kv[1], dict) else 0,
                        reverse=True
                    )
                    data["sources"] = dict(sorted_sources[:max_e])
                    removed += len(sources) - max_e

            elif isinstance(data, dict) and len(data) > max_e:
                # Generic dict with many keys - keep most recent if timestamp available
                # This is a fallback for discovered_sources.json etc.
                try:
                    # Try to find timestamp field
                    items_with_ts = []
                    for k, v in data.items():
                        if isinstance(v, dict):
                            ts = int(v.get("updated_at", v.get("last_seen", v.get("ts", 0))))
                        else:
                            ts = 0
                        items_with_ts.append((k, v, ts))
                    items_with_ts.sort(key=lambda x: x[2], reverse=True)
                    if len(items_with_ts) > max_e:
                        kept = dict((k, v) for k, v, _ in items_with_ts[:max_e])
                        removed = len(data) - len(kept)
                        data.clear()
                        data.update(kept)
                except Exception:
                    pass

            elif filename == "channel_recovery_queue.json" and "channels" in data:
                channels = data["channels"]
                if isinstance(channels, dict) and len(channels) > max_e:
                    # Sort by priority/last_seen
                    sorted_channels = sorted(
                        channels.items(),
                        key=lambda kv: int(kv[1].get("last_seen", 0)) if isinstance(kv[1], dict) else 0,
                        reverse=True
                    )
                    data["channels"] = dict(sorted_channels[:max_e])
                    removed = len(channels) - len(data["channels"])

            if removed > 0:
                atomic_write_json(path, data, compact=True)
                removed_counts[filename] = removed
                log(f"Pruned {filename}: removed {removed} entries")

        except Exception as exc:
            log(f"Failed to prune {filename}: {exc}")

    return removed_counts


def create_pre_update_snapshot(target_m3u: Path, snapshot_dir: Path = SNAPSHOT_DIR) -> Optional[Path]:
    try:
        if not target_m3u.exists():
            return None
        snapshot_dir.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S", time.gmtime())
        snap_path = snapshot_dir / f"{target_m3u.stem}_{stamp}_{os.getpid()}{target_m3u.suffix}"
        snap_path.write_text(target_m3u.read_text(encoding="utf-8", errors="ignore"), encoding="utf-8")
        snaps = sorted(snapshot_dir.glob(f"{target_m3u.stem}_*{target_m3u.suffix}"))
        for old_snap in snaps[:-15]:
            try:
                old_snap.unlink()
            except Exception:
                pass
        return snap_path
    except Exception as exc:
        log(f"Snapshot creation failed: {exc}")
        return None


def _count_m3u_entries(m3u_text: str) -> int:
    return sum(1 for line in (m3u_text or "").splitlines() if line.strip().startswith("#EXTINF"))


def validate_playlist_content(
    path: Path,
    min_entries: int = 1,
    required_categories: Optional[Set[str]] = None,
) -> Tuple[bool, Dict[str, Any]]:
    """
    Validate a playlist file thoroughly.
    Returns (is_valid, details_dict).
    Checks:
    - File exists and has non-zero size
    - Valid #EXTM3U header
    - Minimum entry count
    - Valid #EXTINF + URL pairing
    - Valid URL syntax (http/https with valid host)
    - Category (group-title) integrity if required_categories provided
    """
    details: Dict[str, Any] = {
        "file_exists": False,
        "file_size_bytes": 0,
        "has_extm3u_header": False,
        "entry_count": 0,
        "extinf_count": 0,
        "url_count": 0,
        "valid_url_count": 0,
        "invalid_urls": [],
        "extinf_url_pairs_ok": False,
        "category_integrity_ok": True,
        "category_mismatches": [],
        "min_entries_met": False,
    }

    if not path.exists():
        details["error"] = "File does not exist"
        return False, details

    try:
        file_size = path.stat().st_size
        details["file_size_bytes"] = file_size
        if file_size == 0:
            details["error"] = "File is empty (0 bytes)"
            return False, details
    except Exception as exc:
        details["error"] = f"Cannot stat file: {exc}"
        return False, details

    details["file_exists"] = True

    try:
        content = path.read_text(encoding="utf-8", errors="ignore")
    except Exception as exc:
        details["error"] = f"Cannot read file: {exc}"
        return False, details

    lines = [ln.strip() for ln in content.splitlines() if ln.strip()]
    if not lines:
        details["error"] = "File has no content after stripping"
        return False, details

    has_header = lines[0].upper().startswith("#EXTM3U")
    details["has_extm3u_header"] = has_header
    if not has_header:
        details["error"] = "Missing #EXTM3U header"
        return False, details

    # Parse entries using existing parser
    try:
        _, entries = parse_m3u_to_channel_dicts(content)
    except Exception as exc:
        details["error"] = f"Failed to parse M3U: {exc}"
        return False, details

    extinf_count = _count_m3u_entries(content)
    details["extinf_count"] = extinf_count

    valid_urls = 0
    invalid_urls = []
    for ch in entries:
        url = str(ch.get("url") or "").strip()
        if url:
            details["url_count"] += 1
            ok_u, _, rsn = stage_url_validation(url)
            if ok_u:
                valid_urls += 1
            else:
                invalid_urls.append(f"{url} ({rsn})")

    details["valid_url_count"] = valid_urls
    details["invalid_urls"] = invalid_urls[:10]
    details["entry_count"] = len(entries)
    details["extinf_url_pairs_ok"] = (extinf_count == len(entries) and len(entries) == valid_urls)

    if required_categories:
        cat_mismatches: List[str] = []
        for ch in entries:
            ck = str(ch.get("canonical_key") or "").strip()
            if ck in CHANNEL_CANONICAL_REGISTRY:
                expected_cat = CHANNEL_CANONICAL_REGISTRY[ck][2]
                written_cat = str(ch.get("raw_group") or ch.get("group") or "").strip()
                if written_cat != expected_cat:
                    cat_mismatches.append(f"{ck}: got={written_cat}, expected={expected_cat}")
        details["category_mismatches"] = cat_mismatches
        details["category_integrity_ok"] = len(cat_mismatches) == 0

    details["min_entries_met"] = len(entries) >= min_entries

    # Overall validity
    is_valid = (
        has_header
        and len(entries) >= min_entries
        and valid_urls == len(entries)
        and extinf_count == len(entries)
        and details["category_integrity_ok"]
    )

    if not is_valid:
        error_parts = []
        if not has_header:
            error_parts.append("missing #EXTM3U header")
        if len(entries) < min_entries:
            error_parts.append(f"entry count {len(entries)} < min {min_entries}")
        if valid_urls != len(entries):
            error_parts.append(f"invalid URLs: {len(entries) - valid_urls}")
        if extinf_count != len(entries):
            error_parts.append(f"EXTINF/entry mismatch ({extinf_count} vs {len(entries)})")
        if not details["category_integrity_ok"]:
            error_parts.append("category mismatches")
        details["error"] = "; ".join(error_parts) if error_parts else "unknown validation failure"
    else:
        details["error"] = None

    return is_valid, details


def _resolve_final_category(disp_name: str, raw_group: str, url: str, can_key: str) -> str:
    hist_cat = HISTORICAL_CATEGORY_CACHE.get(can_key, "")
    group, _ = auto_correct_channel_category(
        disp_name,
        raw_group,
        url,
        historical_category=hist_cat,
    )
    _, parsed_ck, _, _ = stage_channel_identification(
        disp_name, url, extinf_meta={"tvg_id": can_key}, group_title=group
    )
    reg_entry = CHANNEL_CANONICAL_REGISTRY.get(parsed_ck) or CHANNEL_CANONICAL_REGISTRY.get(can_key)
    if reg_entry:
        group = reg_entry[2]
    return group


def render_master_m3u(
    channels: Iterable[Dict[str, Any]],
    priority_names: Optional[Iterable[str]] = None,
) -> str:
    lines: List[str] = ['#EXTM3U url-tvg="" x-tvg-url="" playlist-name="TestBot Master Playlist"']
    seen_url_keys: Set[str] = set()
    dropped_duplicate = 0
    dropped_invalid = 0
    grouped_by_canonical: Dict[str, List[Dict[str, Any]]] = {}

    approved_sorted = sorted(
        [ch for ch in (channels or []) if ch.get("status") == "APPROVED_CHANNEL"],
        key=lambda c: (-float(c.get("rank_score", 0.0)), int(c.get("latency_ms", 999999))),
    )

    for ch in approved_sorted:
        u = str(ch.get("url") or "").strip()
        if not u:
            continue
        ok_u, valid_u, _ = stage_url_validation(u)
        if not ok_u:
            dropped_invalid += 1
            continue
        u = valid_u or u
        u_key = normalize_url_key(u)
        if not u_key:
            dropped_invalid += 1
            continue
        if u_key in seen_url_keys:
            dropped_duplicate += 1
            continue
        seen_url_keys.add(u_key)

        raw_name = str(ch.get("name") or "").strip()
        disp_name, can_key, qual, _ = stage_channel_identification(raw_name, u, group_title=str(ch.get("group") or ""))
        group = _resolve_final_category(disp_name, str(ch.get("group") or ""), u, can_key)

        enriched = dict(ch)
        enriched["name"] = disp_name
        enriched["canonical_key"] = can_key
        enriched["quality"] = ch.get("quality") or qual
        enriched["group"] = group
        enriched["url"] = u

        grouped_by_canonical.setdefault(can_key, []).append(enriched)

    prio_list = load_custom_top_channels(priority_names)
    prio_rank_map: Dict[str, int] = {}
    for idx, pname in enumerate(prio_list):
        p_norm = normalize_channel_key(pname)
        if p_norm and p_norm not in prio_rank_map:
            prio_rank_map[p_norm] = idx

    def canonical_sort_key(ck: str) -> Tuple[int, int, int, float, str]:
        variants = grouped_by_canonical[ck]
        best = variants[0]
        best_norm = normalize_channel_key(best.get("name", ""))
        is_user_top = 0 if best_norm in prio_rank_map else 1
        user_idx = prio_rank_map.get(best_norm, 99999)
        cat_idx = _category_priority_index(best["group"])
        best_score = -float(best.get("rank_score", 0.0))
        return (is_user_top, user_idx, cat_idx, best_score, best["name"].lower())

    for can_key in sorted(grouped_by_canonical.keys(), key=canonical_sort_key):
        variants = sorted(
            grouped_by_canonical[can_key],
            key=lambda c: (-float(c.get("rank_score", 0.0)), int(c.get("latency_ms", 999999))),
        )
        kept = variants[: 1 + MAX_BACKUPS_PER_CHANNEL]
        for idx, ch in enumerate(kept):
            role = "primary" if idx == 0 else f"backup-{idx}"
            kind = str(ch.get("kind") or "stream").strip()
            lat = int(ch.get("latency_ms", 999999))
            qual = str(ch.get("quality") or "STD").strip()
            rscore = float(ch.get("rank_score", 0.0))
            src_tag = str(ch.get("source_url") or ch.get("url") or "").strip().replace('"', "")
            lines.append(
                f'#EXTINF:-1 group-title="{ch["group"]}" tvg-id="{can_key}" '
                f'tvg-quality="{qual}" tvg-role="{role}" tvg-type="{kind}" '
                f'tvg-score="{rscore:.1f}" tvg-latency="{lat}" tvg-source="{src_tag}",{ch["name"]}'
            )
            lines.append(ch["url"])

    if dropped_duplicate or dropped_invalid:
        log(
            f"render_master_m3u -> dropped {dropped_duplicate} duplicate URL(s) and "
            f"{dropped_invalid} invalid URL(s) before writing."
        )
    return "\n".join(lines) + "\n"


def sanitize_m3u_text(m3u_text: str, priority_names: Optional[Iterable[str]] = None) -> str:
    """Clean an existing M3U playlist by deduplicating URLs, fixing categories, and filtering invalid URLs."""
    _, parsed_items = parse_m3u_to_channel_dicts(m3u_text or "")
    sanitized_channels: List[Dict[str, Any]] = []
    for item in parsed_items:
        u = str(item.get("url") or "").strip()
        ok_u, valid_u, _ = stage_url_validation(u)
        if not ok_u:
            continue
        ck = str(item.get("canonical_key") or "").strip()
        nm = str(item.get("name") or "").strip()
        grp = _resolve_final_category(nm, str(item.get("raw_group") or item.get("group") or ""), valid_u, ck)
        sanitized_channels.append({
            "name": nm,
            "canonical_key": ck,
            "quality": item.get("quality") or "STD",
            "group": grp,
            "url": valid_u,
            "source_url": item.get("source_url") or valid_u,
            "latency_ms": int(item.get("latency_ms", 999999)),
            "rank_score": float(item.get("rank_score", 50.0)),
            "kind": "hls" if ".m3u8" in valid_u.lower() else ("dash" if ".mpd" in valid_u.lower() else "media"),
            "status": "APPROVED_CHANNEL",
        })
    return render_master_m3u(sanitized_channels, priority_names=priority_names)


def normalize_channel_key(name: str) -> str:
    s = str(name or "").strip().lower()
    s = s.replace("&", " and ")
    s = re.sub(r"\[[^\]]*\]|\([^\)]*\)", " ", s)
    s = re.sub(r"[^a-z0-9\u0980-\u09ff]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_core_channel_key(name: str) -> str:
    can_key, _, _ = resolve_canonical_channel(name)
    if can_key:
        return can_key
    s = normalize_channel_key(name)
    s = re.sub(r"\b(hd|fhd|uhd|4k|sd|hevc|h264|h265|live|bd|in|bengali|tv|channel)\b", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_url_key(url: str) -> str:
    u = str(url or "").strip()
    if not u:
        return ""
    parsed = safe_urlparse(u)
    if not parsed:
        return u.lower()
    path = re.sub(r"/+", "/", parsed.path)
    return urllib.parse.urlunparse((parsed.scheme.lower(), parsed.netloc.lower(), path, "", parsed.query, ""))


def parse_m3u_to_channel_dicts(
    m3u_text: str,
    latency_lookup: Optional[Dict[str, int]] = None,
) -> Tuple[str, List[Dict[str, Any]]]:
    header = '#EXTM3U url-tvg="" x-tvg-url=""'
    items: List[Dict[str, Any]] = []
    pending_extinf = ""
    lat_map = latency_lookup or {}

    for raw_line in (m3u_text or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.upper().startswith("#EXTM3U"):
            header = line
            continue
        if line.upper().startswith("#EXTINF"):
            pending_extinf = line
            continue
        if line.startswith("#"):
            continue

        url = line
        if not url.startswith(("http://", "https://", "rtmp://", "rtsp://")):
            pending_extinf = ""
            continue

        ext_meta = _extract_extinf_metadata(pending_extinf)
        m_tvg = re.search(r'tvg-name=(?:"([^"]*)"|\'([^\']*)\')', pending_extinf, re.I)
        tvg_name = (m_tvg.group(1) if m_tvg and m_tvg.group(1) is not None else (m_tvg.group(2) if m_tvg else "")).strip()
        after_comma = pending_extinf.rsplit(",", 1)[1].strip() if "," in pending_extinf else ""
        raw_grp = ext_meta.get("group_title", "")
        name, can_key, qual, ident_meta = stage_channel_identification(
            tvg_name or after_comma,
            url,
            extinf_meta=ext_meta,
            group_title=raw_grp,
        )

        group = _resolve_final_category(name, raw_grp, url, can_key)

        norm_u = normalize_url_key(url)
        lat_ms = int(lat_map.get(url, lat_map.get(norm_u, -1)))
        if lat_ms < 0:
            m_lat = re.search(r'tvg-latency=(?:"(\d+)"|\'(\d+)\'|(\d+))', pending_extinf, re.I)
            if m_lat:
                raw_lat = m_lat.group(1) or m_lat.group(2) or m_lat.group(3) or "999999"
                try:
                    lat_ms = int(raw_lat)
                except ValueError:
                    lat_ms = 999999
            else:
                lat_ms = 999999

        m_score = re.search(r'tvg-score=(?:"([0-9.]+)"|\'([0-9.]+)\'|([0-9.]+))', pending_extinf, re.I)
        rank_score = float((m_score.group(1) or m_score.group(2) or m_score.group(3)) if m_score else 50.0)

        if pending_extinf:
            if re.search(r'group-title=(?:"[^"]*"|\'[^\']*\')', pending_extinf, re.I):
                extinf = re.sub(
                    r'(group-title=)(?:"[^"]*"|\'[^\']*\')',
                    rf'\1"{group}"',
                    pending_extinf,
                    count=1,
                    flags=re.I,
                )
            else:
                extinf = pending_extinf.replace("#EXTINF:-1", f'#EXTINF:-1 group-title="{group}"', 1)
        else:
            extinf = f'#EXTINF:-1 group-title="{group}" tvg-quality="{qual}",{name}'

        m_src = re.search(r'tvg-source=(?:"([^"]*)"|\'([^\']*)\')', pending_extinf, re.I)
        parsed_src_url = (m_src.group(1) if m_src and m_src.group(1) is not None else (m_src.group(2) if m_src else "")).strip()
        items.append({
            "name": name,
            "canonical_key": can_key,
            "composite_identity": ident_meta.get("composite_identity", can_key),
            "quality": qual,
            "norm_name": normalize_channel_key(name),
            "core_name": can_key or normalize_core_channel_key(name),
            "group": group,
            "raw_group": group,
            "url": url,
            "norm_url": norm_u,
            "source_url": parsed_src_url or url,
            "extinf": extinf,
            "latency_ms": lat_ms,
            "rank_score": rank_score,
        })
        pending_extinf = ""

    return header, items


def parse_custom_channel_spec(raw_line: str) -> Tuple[str, str]:
    line = str(raw_line or "").strip()
    if not line or line.startswith("#"):
        return "", ""

    for sep in (" | ", " -> "):
        if sep in line:
            left, right = line.split(sep, 1)
            name_part = left.strip()
            url_part = clean_url(right.strip())
            if url_part:
                return name_part, url_part

    m_comma = re.match(r"^(.*?),\s*(https?://\S+)\s*$", line, re.I)
    if m_comma:
        name_part = m_comma.group(1).strip()
        url_part = clean_url(m_comma.group(2).strip())
        if url_part:
            return name_part, url_part

    m_space = re.match(r"^(.*?)\s+(https?://\S+)\s*$", line, re.I)
    if m_space:
        name_part = m_space.group(1).strip()
        url_part = clean_url(m_space.group(2).strip())
        if url_part:
            return name_part, url_part

    return line, ""


def load_custom_channel_specs(
    explicit_names: Optional[Iterable[Any]] = None,
    txt_path: Path = CUSTOM_CHANNELS_TXT,
    json_path: Path = CUSTOM_CHANNELS_JSON,
) -> List[Dict[str, str]]:
    raw_entries: List[Tuple[str, str]] = []

    if explicit_names is not None:
        for item in explicit_names:
            if isinstance(item, dict):
                nm = str(item.get("name") or item.get("channel") or "").strip()
                fb = clean_url(str(item.get("fallback_url") or item.get("url") or item.get("link") or ""))
                if nm:
                    raw_entries.append((nm, fb))
            else:
                nm, fb = parse_custom_channel_spec(str(item or ""))
                if nm:
                    raw_entries.append((nm, fb))
    else:
        env_top = os.getenv("CUSTOM_TOP_CHANNELS", "").strip()
        if env_top:
            for part in re.split(r"[\n;]+", env_top):
                nm, fb = parse_custom_channel_spec(part)
                if nm:
                    raw_entries.append((nm, fb))
        elif txt_path.exists():
            try:
                content = txt_path.read_text(encoding="utf-8-sig", errors="ignore")
                for line in content.splitlines():
                    nm, fb = parse_custom_channel_spec(line)
                    if nm:
                        raw_entries.append((nm, fb))
            except Exception as exc:
                log(f"Failed loading {txt_path}: {exc}")
        elif json_path.exists():
            try:
                data = json.loads(json_path.read_text(encoding="utf-8-sig"))
                candidates_list: List[Any] = []
                if isinstance(data, list):
                    candidates_list = data
                elif isinstance(data, dict):
                    for k in ("custom_channels", "top_channels", "channels"):
                        arr = data.get(k)
                        if isinstance(arr, list):
                            candidates_list = arr
                            break
                for row in candidates_list:
                    if isinstance(row, dict):
                        nm = str(row.get("name") or row.get("channel") or "").strip()
                        fb = clean_url(str(row.get("fallback_url") or row.get("url") or row.get("link") or ""))
                        if nm:
                            raw_entries.append((nm, fb))
                    else:
                        nm, fb = parse_custom_channel_spec(str(row or ""))
                        if nm:
                            raw_entries.append((nm, fb))
            except Exception as exc:
                log(f"Failed loading {json_path}: {exc}")

    if not raw_entries:
        for nm in DEFAULT_CUSTOM_TOP_CHANNELS:
            raw_entries.append((nm, ""))

    ordered: List[Dict[str, str]] = []
    index_by_key: Dict[str, int] = {}
    for nm, fb in raw_entries:
        k = normalize_channel_key(nm)
        if not k:
            continue
        if k not in index_by_key:
            index_by_key[k] = len(ordered)
            ordered.append({"name": nm, "fallback_url": fb})
        else:
            if fb and not ordered[index_by_key[k]]["fallback_url"]:
                ordered[index_by_key[k]]["fallback_url"] = fb
    return ordered


def load_custom_top_channels(
    explicit_names: Optional[Iterable[Any]] = None,
    txt_path: Path = CUSTOM_CHANNELS_TXT,
    json_path: Path = CUSTOM_CHANNELS_JSON,
) -> List[str]:
    return [spec["name"] for spec in load_custom_channel_specs(explicit_names, txt_path, json_path)]


CUSTOM_SOURCE_PRIORITY_TIERS: Tuple[Tuple[str, ...], ...] = (
    ("aynaott", "ayna ott", "ayna"),
    ("jagobd", "jago bd", "jago"),
    ("gpcdn", "gp cdn", "gpcnd", "gp-cdn", "grameenphone", "gp"),
)

ALL_BD_OTT_SOURCE_TIERS: Tuple[Tuple[str, ...], ...] = (
    ("aynaott", "ayna ott", "ayna-ott", "ayna.tv", "ayna/", "ayna_"),
    ("jagobd", "jago bd", "jago-bd", "jagobd.com", "jago.tv", "jago/"),
    ("gpcdn", "gp cdn", "gpcnd", "gp-cdn", "grameenphone", "gp/", "gp_"),
    ("toffeelive", "toffee-live", "toffee.live", "toffeelive.com", "toffee"),
    ("bioscopelive", "bioscope-live", "bioscopelive.com", "bioscope"),
    ("bongobd", "bongo-bd", "bongobd.com", "bongo.tv", "bongo"),
    ("tsports", "t sports", "t-sports", "tsports.com", "tsportsbd"),
    ("rabbitholebd", "rabbithole", "rabbit hole", "rabbit-hole", "rabbitholebd.com"),
    ("bd ott", "bd-ott", "bdott", "bdotts", "bd_ott", "bd-cdn", "bdcdn", "bdflix", "bd-live", "bdlive", "bd-tv", "bd tv"),
)


def _all_bd_ott_source_tier(entry: Dict[str, Any]) -> int:
    blob = " ".join([
        str(entry.get("source_url") or ""),
        str(entry.get("url") or ""),
        str(entry.get("source_type") or ""),
        str(entry.get("group") or ""),
        str(entry.get("name") or ""),
        str(entry.get("extinf") or ""),
    ]).lower()
    for tier_idx, tokens in enumerate(ALL_BD_OTT_SOURCE_TIERS):
        if any(tok in blob for tok in tokens):
            return tier_idx
    return len(ALL_BD_OTT_SOURCE_TIERS)


def build_all_bd_ott_playlist(
    base_m3u_text: str,
    output_path: Path = ALL_BD_OTT_PLAYLIST_M3U,
    dedup_by_name: bool = True,
    latency_lookup: Optional[Dict[str, int]] = None,
    extra_m3u_texts: Optional[Iterable[str]] = None,
) -> Dict[str, int]:
    header, entries = parse_m3u_to_channel_dicts(base_m3u_text or "", latency_lookup=latency_lookup)
    for extra_txt in (extra_m3u_texts or []):
        if extra_txt:
            _, extra_entries = parse_m3u_to_channel_dicts(extra_txt, latency_lookup=latency_lookup)
            entries.extend(extra_entries)

    tier_entries: List[Tuple[int, Dict[str, Any]]] = []
    for ch in entries:
        ok_u, valid_u, _ = stage_url_validation(str(ch.get("url") or ""))
        if not ok_u:
            continue
        ch_clean = dict(ch)
        ch_clean["url"] = valid_u
        ch_clean["norm_url"] = normalize_url_key(valid_u)
        tier = _all_bd_ott_source_tier(ch_clean)
        if tier < len(ALL_BD_OTT_SOURCE_TIERS):
            tier_entries.append((tier, ch_clean))

    tier_entries.sort(
        key=lambda pair: (
            pair[0],
            _category_priority_index(pair[1].get("group", "")),
            -float(pair[1].get("rank_score", 50.0)),
            int(pair[1].get("latency_ms", 999999)),
        )
    )

    seen_urls: Set[str] = set()
    seen_names: Set[str] = set()
    selected: List[Dict[str, Any]] = []
    tier_counts: Dict[int, int] = {i: 0 for i in range(len(ALL_BD_OTT_SOURCE_TIERS))}

    for tier, ch in tier_entries:
        u_key = ch.get("norm_url") or normalize_url_key(ch.get("url", ""))
        n_key = ch.get("norm_name") or normalize_channel_key(ch.get("name", ""))
        c_key = ch.get("core_name") or normalize_core_channel_key(ch.get("name", ""))
        if not u_key or u_key in seen_urls:
            continue
        if dedup_by_name and ((n_key and n_key in seen_names) or (c_key and c_key in seen_names)):
            continue

        seen_urls.add(u_key)
        if n_key:
            seen_names.add(n_key)
        if c_key:
            seen_names.add(c_key)

        selected.append(ch)
        tier_counts[tier] = tier_counts.get(tier, 0) + 1

    out_lines: List[str] = [header]
    for ch in selected:
        out_lines.append(
            str(ch.get("extinf") or f'#EXTINF:-1 group-title="{ch.get("group", "General")}",{ch.get("name", "Channel")}')
        )
        out_lines.append(str(ch["url"]))

    final_m3u_content = "\n".join(out_lines) + "\n"
    target_out = Path(output_path).resolve()
    target_out.parent.mkdir(parents=True, exist_ok=True)
    target_out.write_text(final_m3u_content, encoding="utf-8")
    if target_out != ALL_BD_OTT_PLAYLIST_M3U:
        ALL_BD_OTT_PLAYLIST_M3U.parent.mkdir(parents=True, exist_ok=True)
        ALL_BD_OTT_PLAYLIST_M3U.write_text(final_m3u_content, encoding="utf-8")
    stats = {
        "total": len(selected),
        "aynaott": tier_counts.get(0, 0),
        "jagobd": tier_counts.get(1, 0),
        "gpcdn": tier_counts.get(2, 0),
        "toffee": tier_counts.get(3, 0),
        "bioscope": tier_counts.get(4, 0),
        "bongo": tier_counts.get(5, 0),
        "tsports": tier_counts.get(6, 0),
        "rabbithole": tier_counts.get(7, 0),
        "other_bd_ott": tier_counts.get(8, 0),
    }
    log(
        f"All BD OTT playlist -> {output_path}: total={stats['total']} "
        f"(aynaott={stats['aynaott']}, jagobd={stats['jagobd']}, gpcdn={stats['gpcdn']}, "
        f"toffee={stats['toffee']}, bioscope={stats['bioscope']}, bongo={stats['bongo']}, "
        f"tsports={stats['tsports']}, rabbithole={stats['rabbithole']}, other_bd_ott={stats['other_bd_ott']})"
    )
    return stats


def _custom_source_priority_tier(entry: Dict[str, Any]) -> int:
    blob = " ".join([
        str(entry.get("source_url") or ""),
        str(entry.get("url") or ""),
        str(entry.get("source_type") or ""),
        str(entry.get("extinf") or ""),
    ]).lower()
    for tier_idx, tokens in enumerate(CUSTOM_SOURCE_PRIORITY_TIERS):
        if any(tok in blob for tok in tokens):
            return tier_idx
    return len(CUSTOM_SOURCE_PRIORITY_TIERS)


def _matches_priority_name(entry: Dict[str, Any], raw_target: str) -> bool:
    target_norm = normalize_channel_key(raw_target)
    target_core = normalize_core_channel_key(raw_target)
    entry_norm = entry.get("norm_name") or normalize_channel_key(entry.get("name", ""))
    entry_core = entry.get("core_name") or normalize_core_channel_key(entry.get("name", ""))

    if not target_norm or not entry_norm:
        return False
    if target_norm == entry_norm:
        return True
    if target_core and entry_core and target_core == entry_core:
        return True
    return False


def find_near_match_suggestions(
    raw_target: str,
    entries: Iterable[Dict[str, Any]],
    limit: int = 5,
    min_ratio: float = 0.55,
) -> List[Tuple[str, float]]:
    target_norm = normalize_channel_key(raw_target)
    if not target_norm:
        return []

    target_tokens = {t for t in target_norm.split() if len(t) >= 2}
    scored_candidates: Dict[str, Tuple[str, float]] = {}

    for ch in entries:
        actual_name = str(ch.get("name") or "").strip()
        cand_norm = ch.get("norm_name") or normalize_channel_key(actual_name)
        if not actual_name or not cand_norm or cand_norm == target_norm:
            continue

        seq_ratio = difflib.SequenceMatcher(None, target_norm, cand_norm).ratio()
        cand_tokens = {t for t in cand_norm.split() if len(t) >= 2}
        token_overlap = (
            len(target_tokens & cand_tokens) / float(len(target_tokens))
            if target_tokens
            else 0.0
        )

        combined_score = round((seq_ratio * 0.65) + (token_overlap * 0.35), 3)
        if combined_score >= min_ratio or (target_tokens and (target_tokens & cand_tokens)):
            prev = scored_candidates.get(actual_name)
            if not prev or combined_score > prev[1]:
                scored_candidates[actual_name] = (actual_name, combined_score)

    ranked = sorted(scored_candidates.values(), key=lambda x: (-x[1], x[0].lower()))
    return ranked[:limit]


def write_unmatched_suggestions_report(
    unmatched_items: List[Tuple[str, str, str, List[Tuple[str, float]]]],
    output_path: Path = UNMATCHED_SUGGESTIONS_TXT,
) -> None:
    lines: List[str] = [
        "=== CUSTOM LIST UNMATCHED NAMES & NEARBY SUGGESTIONS ===",
        f"Total unmatched custom names: {len(unmatched_items)}",
        "",
    ]

    if not unmatched_items:
        lines.append("All custom names matched exact entries in the playlist.")
    else:
        for idx, (target_name, fallback_url, fallback_status, suggestions) in enumerate(unmatched_items, start=1):
            lines.append(f"{idx}. Custom Name Not Found (Exact): {target_name}")
            if fallback_url:
                lines.append(f"   -> Fallback Link: {fallback_url} [{fallback_status}]")
            if suggestions:
                for s_name, score in suggestions:
                    lines.append(f"   -> Possible Match: {s_name} (similarity: {score:.2f})")
            else:
                lines.append("   -> Possible Match: None found")
            lines.append("")

    atomic_write_text(output_path, "\n".join(lines).rstrip() + "\n")


def build_custom_priority_playlist(
    base_m3u_text: str,
    custom_top_names: Optional[Iterable[str]] = None,
    output_path: Path = CUSTOM_PLAYLIST_M3U,
    dedup_by_name: bool = True,
    latency_lookup: Optional[Dict[str, int]] = None,
) -> Dict[str, int]:
    header, entries = parse_m3u_to_channel_dicts(base_m3u_text, latency_lookup=latency_lookup)
    valid_entries: List[Dict[str, Any]] = []
    for ch in entries:
        ok_u, valid_u, _ = stage_url_validation(str(ch.get("url") or ""))
        if ok_u:
            ch_c = dict(ch)
            ch_c["url"] = valid_u
            ch_c["norm_url"] = normalize_url_key(valid_u)
            valid_entries.append(ch_c)

    entries_sorted = sorted(
        valid_entries,
        key=lambda c: (-float(c.get("rank_score", 50.0)), int(c.get("latency_ms", 999999))),
    )
    priority_specs = load_custom_channel_specs(custom_top_names)
    priority_names = [s["name"] for s in priority_specs]

    seen_urls: Set[str] = set()
    seen_names: Set[str] = set()
    final_channels: List[Dict[str, Any]] = []

    top_added = 0
    fallback_added = 0
    rest_added = 0
    skipped_dups = 0

    unmatched_report: List[Tuple[str, str, str, List[Tuple[str, float]]]] = []

    def _register_keys(ch: Dict[str, Any]) -> None:
        u_key = ch.get("norm_url") or normalize_url_key(ch.get("url", ""))
        n_key = ch.get("norm_name") or normalize_channel_key(ch.get("name", ""))
        c_key = ch.get("core_name") or normalize_core_channel_key(ch.get("name", ""))
        if u_key:
            seen_urls.add(u_key)
        for k in (n_key, c_key):
            if k:
                seen_names.add(k)

    def _is_already_used(ch: Dict[str, Any], strict_exact_only: bool = False) -> bool:
        u_key = ch.get("norm_url") or normalize_url_key(ch.get("url", ""))
        n_key = ch.get("norm_name") or normalize_channel_key(ch.get("name", ""))
        c_key = ch.get("core_name") or normalize_core_channel_key(ch.get("name", ""))
        if not u_key or u_key in seen_urls:
            return True
        if strict_exact_only:
            if dedup_by_name and n_key and n_key in seen_names:
                return True
            return False
        if dedup_by_name and ((n_key and n_key in seen_names) or (c_key and c_key in seen_names)):
            return True
        return False

    for spec in priority_specs:
        raw_target = spec["name"]
        fallback_url = clean_url(spec.get("fallback_url", ""))
        matched_candidates = [
            ch for ch in entries_sorted
            if _matches_priority_name(ch, raw_target) and not _is_already_used(ch, strict_exact_only=True)
        ]
        if matched_candidates:
            best_ch = min(
                matched_candidates,
                key=lambda c: (
                    _custom_source_priority_tier(c),
                    -float(c.get("rank_score", 50.0)),
                    int(c.get("latency_ms", 999999)),
                ),
            )
            _register_keys(best_ch)
            final_channels.append(best_ch)
            top_added += 1
            for extra in matched_candidates:
                if extra is not best_ch:
                    skipped_dups += 1
        else:
            suggestions = find_near_match_suggestions(raw_target, entries_sorted, limit=5)
            fb_status = "not_provided"
            if fallback_url:
                ok_fb, valid_fb, _ = stage_url_validation(fallback_url)
                fb_norm_u = normalize_url_key(valid_fb) if ok_fb else ""
                fb_norm_n = normalize_channel_key(raw_target)
                fb_core_n = normalize_core_channel_key(raw_target)
                if ok_fb and fb_norm_u and fb_norm_u not in seen_urls:
                    _, fb_can_key, fb_qual, _ = stage_channel_identification(raw_target, valid_fb)
                    fb_group = _resolve_final_category(raw_target, "Custom Fallback", valid_fb, fb_can_key)
                    fb_entry: Dict[str, Any] = {
                        "name": raw_target,
                        "canonical_key": fb_can_key,
                        "quality": fb_qual,
                        "norm_name": fb_norm_n,
                        "core_name": fb_core_n,
                        "group": fb_group,
                        "url": valid_fb,
                        "norm_url": fb_norm_u,
                        "extinf": f'#EXTINF:-1 group-title="{fb_group}" tvg-quality="{fb_qual}" tvg-source="custom-fallback",{raw_target}',
                        "latency_ms": int(latency_lookup.get(valid_fb, latency_lookup.get(fb_norm_u, 999999)) if latency_lookup else 999999),
                        "rank_score": 50.0,
                    }
                    _register_keys(fb_entry)
                    final_channels.append(fb_entry)
                    top_added += 1
                    fallback_added += 1
                    fb_status = "shown_in_custom_playlist"
                else:
                    fb_status = "invalid_or_duplicate_url_skipped"
            unmatched_report.append((raw_target, fallback_url, fb_status, suggestions))

    write_unmatched_suggestions_report(unmatched_report, UNMATCHED_SUGGESTIONS_TXT)

    rest_candidates = sorted(
        entries_sorted,
        key=lambda c: (_category_priority_index(c.get("group", "")), -float(c.get("rank_score", 50.0)), int(c.get("latency_ms", 999999))),
    )
    for ch in rest_candidates:
        if _is_already_used(ch):
            skipped_dups += 1
            continue
        _register_keys(ch)
        final_channels.append(ch)
        rest_added += 1

    if final_channels:
        out_lines: List[str] = [header]
        for ch in final_channels:
            out_lines.append(
                str(ch.get("extinf") or f'#EXTINF:-1 group-title="{ch.get("group", "General")}",{ch.get("name", "Channel")}')
            )
            out_lines.append(str(ch["url"]))
        atomic_write_text(output_path, "\n".join(out_lines) + "\n")

    stats = {
        "total": len(final_channels),
        "top_custom": top_added,
        "main_rest": rest_added,
        "duplicates_skipped": skipped_dups,
        "fallback_used": fallback_added,
    }
    log(
        f"Clean Custom playlist -> {output_path}: total={stats['total']} "
        f"(top_custom={top_added}/{len(priority_names)}, fallback_used={fallback_added}, "
        f"main_rest={rest_added}, dups_or_backups_skipped={skipped_dups})"
    )
    return stats


# =====================================================================
# F. SMART BACKUP & ROLLBACK EVALUATOR
# =====================================================================
def evaluate_smart_rollback_guard(
    prev_m3u_text: str,
    new_m3u_text: str,
) -> Tuple[bool, Dict[str, Any]]:
    _, prev_items = parse_m3u_to_channel_dicts(prev_m3u_text)
    _, new_items = parse_m3u_to_channel_dicts(new_m3u_text)

    prev_count = len(prev_items)
    new_count = len(new_items)
    if new_count == 0:
        return False, {"reason": "empty_new_playlist", "new_count": 0, "prev_count": prev_count}
    if prev_count == 0:
        return True, {"reason": "initial_playlist", "new_count": new_count, "prev_count": 0}

    count_ratio = new_count / float(prev_count)

    prev_ids = {str(x.get("canonical_key") or x.get("core_name")) for x in prev_items if x.get("canonical_key") or x.get("core_name")}
    new_ids = {str(x.get("canonical_key") or x.get("core_name")) for x in new_items if x.get("canonical_key") or x.get("core_name")}
    id_ratio = (len(prev_ids & new_ids) / float(len(prev_ids))) if prev_ids else 1.0

    prev_cats = {str(x.get("group") or "").lower() for x in prev_items if x.get("group")}
    new_cats = {str(x.get("group") or "").lower() for x in new_items if x.get("group")}
    cat_ratio = (len(prev_cats & new_cats) / float(len(prev_cats))) if prev_cats else 1.0

    passed = (
        count_ratio >= MIN_KEEP_RATIO
        and id_ratio >= MIN_IDENTITY_KEEP_RATIO
        and cat_ratio >= MIN_CATEGORY_KEEP_RATIO
    )
    metrics = {
        "prev_count": prev_count,
        "new_count": new_count,
        "count_ratio": round(count_ratio, 3),
        "identity_retention_ratio": round(id_ratio, 3),
        "category_retention_ratio": round(cat_ratio, 3),
        "passed": passed,
    }
    return passed, metrics


# =====================================================================
# L. AUTOMATED REGRESSION TESTING
# =====================================================================
PUBLISHED_PLAYLIST_PATHS: Tuple[Path, ...] = (
    MASTER_PLAYLIST_M3U,
    LAST_GOOD_PLAYLIST_M3U,
    CUSTOM_PLAYLIST_M3U,
    ALL_BD_OTT_PLAYLIST_M3U,
)


def capture_published_state() -> Dict[Path, Optional[bytes]]:
    state: Dict[Path, Optional[bytes]] = {}
    for p in PUBLISHED_PLAYLIST_PATHS:
        try:
            state[p] = p.read_bytes() if p.exists() else None
        except Exception as exc:
            log(f"Could not capture {p} for rollback: {exc}")
    return state


def restore_published_state(state: Dict[Path, Optional[bytes]]) -> None:
    for p, data in state.items():
        try:
            if data is None:
                if p.exists():
                    p.unlink()
            else:
                atomic_write_bytes(p, data)
        except Exception as exc:
            log(f"Rollback of {p} failed: {exc}")


def emit_ci_status(passed: bool, report: Dict[str, Any]) -> None:
    checks = report.get("checks") or {}
    hard_failed = [n for n, c in checks.items() if not c.get("ok") and not c.get("soft")]
    soft_failed = [n for n, c in checks.items() if not c.get("ok") and c.get("soft")]
    if report.get("error"):
        hard_failed.append(str(report["error"]))

    if not passed:
        print(f"::error title=Playlist regression failed::{', '.join(hard_failed) or 'unknown'}", flush=True)
    for n in soft_failed:
        print(f"::warning title=Regression warning::{n} failed (soft check)", flush=True)

    gh_out = os.getenv("GITHUB_OUTPUT")
    if gh_out:
        try:
            with open(gh_out, "a", encoding="utf-8") as fh:
                fh.write(f"regression_passed={'true' if passed else 'false'}\n")
        except Exception as exc:
            log(f"Could not write GITHUB_OUTPUT: {exc}")

    gh_sum = os.getenv("GITHUB_STEP_SUMMARY")
    if gh_sum:
        try:
            rows = ["| Check | Result |", "|---|---|"]
            for n, c in checks.items():
                state = "PASS" if c.get("ok") else ("WARN (soft)" if c.get("soft") else "FAIL")
                rows.append(f"| {n} | {state} |")
            with open(gh_sum, "a", encoding="utf-8") as fh:
                fh.write("### Playlist regression: " + ("PASSED" if passed else "FAILED") + "\n\n")
                fh.write("\n".join(rows) + "\n")
        except Exception as exc:
            log(f"Could not write GITHUB_STEP_SUMMARY: {exc}")


def run_automated_regression_tests(
    master_path: Path = MASTER_PLAYLIST_M3U,
    last_good_path: Path = LAST_GOOD_PLAYLIST_M3U,
    custom_path: Path = CUSTOM_PLAYLIST_M3U,
    bd_ott_path: Path = ALL_BD_OTT_PLAYLIST_M3U,
    allow_missing_last_good: bool = False,
) -> Tuple[bool, Dict[str, Any]]:
    report: Dict[str, Any] = {"passed": True, "checks": {}}

    if not master_path.exists():
        res = {"passed": False, "error": "master_playlist_missing", "checks": {}}
        atomic_write_json(REGRESSION_REPORT_JSON, res)
        return False, res

    master_txt = master_path.read_text(encoding="utf-8", errors="ignore")
    lines = [ln.strip() for ln in master_txt.splitlines() if ln.strip()]
    has_header = bool(lines and lines[0].upper().startswith("#EXTM3U"))
    _, entries = parse_m3u_to_channel_dicts(master_txt)
    integrity_ok = has_header and len(entries) > 0
    report["checks"]["playlist_integrity"] = {
        "ok": integrity_ok,
        "has_extm3u_header": has_header,
        "total_entries": len(entries),
    }

    seen_u: Set[str] = set()
    dup_urls = 0
    dup_samples: List[str] = []
    for ch in entries:
        uk = ch.get("norm_url") or normalize_url_key(ch.get("url", ""))
        if uk in seen_u:
            dup_urls += 1
            if len(dup_samples) < 5:
                dup_samples.append(str(ch.get("url", ""))[:160])
        seen_u.add(uk)
    report["checks"]["duplicate_detection"] = {
        "ok": dup_urls == 0,
        "duplicate_urls": dup_urls,
        "samples": dup_samples,
    }

    cat_mismatches: List[str] = []
    for ch in entries:
        ck = str(ch.get("canonical_key") or "")
        if ck in CHANNEL_CANONICAL_REGISTRY:
            expected_cat = CHANNEL_CANONICAL_REGISTRY[ck][2]
            written_cat = str(ch.get("raw_group") or ch.get("group") or "")
            if written_cat != expected_cat:
                cat_mismatches.append(f"{ck}: got={written_cat}, expected={expected_cat}")
    report["checks"]["category_accuracy"] = {
        "ok": len(cat_mismatches) == 0,
        "mismatch_count": len(cat_mismatches),
        "mismatches": cat_mismatches[:10],
    }

    invalid_urls: List[str] = []
    for ch in entries:
        u = str(ch.get("url") or "")
        ok_u, _, rsn = stage_url_validation(u)
        if not ok_u:
            invalid_urls.append(f"{u} ({rsn})")
    report["checks"]["url_security"] = {
        "ok": len(invalid_urls) == 0,
        "insecure_count": len(invalid_urls),
        "samples": invalid_urls[:10],
    }

    # --- Enhanced playlist validation for all output playlists ---
    master_valid, master_details = validate_playlist_content(
        master_path, min_entries=1, required_categories=set(DEFAULT_ALLOWED_CATEGORIES)
    )
    report["checks"]["playlist_integrity"] = {
        "ok": master_valid,
        "details": master_details,
    }

    # Validate custom playlist - require at least 1 entry if file exists
    custom_valid, custom_details = validate_playlist_content(
        custom_path, min_entries=1, required_categories=set(DEFAULT_ALLOWED_CATEGORIES)
    )
    report["checks"]["custom_playlist_integrity"] = {
        "ok": custom_valid,
        "details": custom_details,
    }

    # Validate BD OTT playlist - require at least 1 entry if file exists AND there are BD OTT sources
    # Check if there are expected BD OTT sources in the master playlist using the BD OTT tier detection
    has_bd_ott_sources = any(
        _all_bd_ott_source_tier(ch) < len(ALL_BD_OTT_SOURCE_TIERS)
        for ch in entries
    )
    bd_ott_min_entries = 1 if has_bd_ott_sources else 0
    bd_ott_valid, bd_ott_details = validate_playlist_content(
        bd_ott_path, min_entries=bd_ott_min_entries, required_categories=set(DEFAULT_ALLOWED_CATEGORIES)
    )
    report["checks"]["bd_ott_playlist_integrity"] = {
        "ok": bd_ott_valid,
        "details": bd_ott_details,
    }

    # --- Backup Recovery Test: Restore to temp dir and validate ---
    last_good_ready = (
        last_good_path.exists()
        and _count_m3u_entries(last_good_path.read_text(encoding="utf-8", errors="ignore")) > 0
    )
    custom_exists = custom_path.exists()
    bd_ott_exists = bd_ott_path.exists()

    # Backup recovery test: restore backup snapshots to temp dir and validate
    backup_recovery_ok = True
    backup_recovery_details = {}

    if last_good_ready:
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                tmpdir_path = Path(tmpdir)
                # Restore last_good playlist
                lg_content = last_good_path.read_text(encoding="utf-8", errors="ignore")
                (tmpdir_path / "last_good.m3u").write_text(lg_content, encoding="utf-8")
                lg_valid, lg_details = validate_playlist_content(
                    tmpdir_path / "last_good.m3u", min_entries=1, required_categories=set(DEFAULT_ALLOWED_CATEGORIES)
                )
                backup_recovery_details["last_good_restore"] = lg_details
                if not lg_valid:
                    backup_recovery_ok = False

                # Restore custom playlist if exists
                if custom_exists:
                    custom_content = custom_path.read_text(encoding="utf-8", errors="ignore")
                    (tmpdir_path / "custom.m3u").write_text(custom_content, encoding="utf-8")
                    c_valid, c_details = validate_playlist_content(
                        tmpdir_path / "custom.m3u", min_entries=1, required_categories=set(DEFAULT_ALLOWED_CATEGORIES)
                    )
                    backup_recovery_details["custom_restore"] = c_details
                    if not c_valid:
                        backup_recovery_ok = False

                # Restore BD OTT playlist if exists
                if bd_ott_exists:
                    bd_content = bd_ott_path.read_text(encoding="utf-8", errors="ignore")
                    (tmpdir_path / "bd_ott.m3u").write_text(bd_content, encoding="utf-8")
                    has_bd_ott_sources = any(
                        _all_bd_ott_source_tier(ch) < len(ALL_BD_OTT_SOURCE_TIERS)
                        for ch in entries
                    )
                    bd_ott_min_entries = 1 if has_bd_ott_sources else 0
                    b_valid, b_details = validate_playlist_content(
                        tmpdir_path / "bd_ott.m3u", min_entries=bd_ott_min_entries, required_categories=set(DEFAULT_ALLOWED_CATEGORIES)
                    )
                    backup_recovery_details["bd_ott_restore"] = b_details
                    if not b_valid:
                        backup_recovery_ok = False

        except Exception as exc:
            backup_recovery_ok = False
            backup_recovery_details["error"] = f"Backup recovery test failed: {exc}"
    else:
        backup_recovery_ok = allow_missing_last_good
        backup_recovery_details["skipped"] = "last_good not ready"

    # Original backup readiness check
    custom_exists = custom_path.exists()
    bd_ott_exists = bd_ott_path.exists()
    backup_ok = (last_good_ready or allow_missing_last_good) and custom_exists and bd_ott_exists

    report["checks"]["backup_recovery"] = {
        "ok": backup_ok and backup_recovery_ok,
        "last_good_ready": last_good_ready,
        "last_good_bootstrap_allowed": bool(allow_missing_last_good and not last_good_ready),
        "custom_playlist_ready": custom_exists,
        "bd_ott_playlist_ready": bd_ott_exists,
        "backup_recovery_test": backup_recovery_ok,
        "backup_recovery_details": backup_recovery_details,
    }

    for name, check in report["checks"].items():
        check["soft"] = name in REGRESSION_SOFT_CHECKS
    report["passed"] = all(c["ok"] or c["soft"] for c in report["checks"].values())
    atomic_write_json(REGRESSION_REPORT_JSON, report)
    return report["passed"], report


def run_auto_update(custom_top_names: Optional[Iterable[str]] = None) -> int:
    now_ts = int(time.time())
    discovery_data = load_json_dict(DISCOVERED_SOURCES_JSON)
    synth_data = load_json_dict(SYNTH_ENDPOINTS_JSON)
    history_data = load_json_dict(SOURCE_HISTORY_JSON)
    stream_stats = history_data.get("streams") if isinstance(history_data.get("streams"), dict) else {}
    failure_state = load_failure_state(FAILURE_STATE_JSON)

    pre_run_state = capture_published_state()
    _lg_bytes = pre_run_state.get(LAST_GOOD_PLAYLIST_M3U)
    had_last_good = bool(_lg_bytes) and _count_m3u_entries(_lg_bytes.decode("utf-8", errors="ignore")) > 0

    prev_m3u_text = (
        LAST_GOOD_PLAYLIST_M3U.read_text(encoding="utf-8", errors="ignore")
        if LAST_GOOD_PLAYLIST_M3U.exists()
        else (MASTER_PLAYLIST_M3U.read_text(encoding="utf-8", errors="ignore") if MASTER_PLAYLIST_M3U.exists() else "")
    )
    _, prev_channels = parse_m3u_to_channel_dicts(prev_m3u_text)
    previous_known_canonicals = {
        str(c.get("canonical_key")) for c in prev_channels if c.get("canonical_key")
    }

    discovered_candidates, source_health, schedule_summary = ingest_discovered_candidates(
        discovery_data, synth_data, history_data, failure_state, now_ts
    )
    # Load persistent verify cursor
    verify_state = load_json_dict(VERIFY_STATE_JSON)
    cursor = verify_state.get("cursor", 0)

    # Ensure cursor is within bounds
    if cursor >= len(discovered_candidates):
        cursor = 0

    # Calculate batch window
    end_idx = min(cursor + MAX_VERIFY_STREAMS, len(discovered_candidates))
    probe_slice = discovered_candidates[cursor:end_idx]

    # Handle wrap-around
    next_cursor = end_idx
    if len(probe_slice) < MAX_VERIFY_STREAMS and end_idx >= len(discovered_candidates):
        remaining = MAX_VERIFY_STREAMS - len(probe_slice)
        probe_slice += discovered_candidates[:min(remaining, len(discovered_candidates))]
        next_cursor = min(remaining, len(discovered_candidates))

    if next_cursor >= len(discovered_candidates):
        next_cursor = 0

    print(f"Verifying {len(probe_slice)} candidates from cursor {cursor} (MAX_VERIFY_STREAMS={MAX_VERIFY_STREAMS})...")

    # Save new cursor
    verify_state["cursor"] = next_cursor
    verify_state["total_candidates"] = len(discovered_candidates)
    atomic_write_json(VERIFY_STATE_JSON, verify_state)

    log(
        "Discovery Rotation -> "
        f"novel_domains={schedule_summary.get('rotation_novel_domains', 0)}, "
        f"stale_rechecked={schedule_summary.get('rotation_stale_rechecked', 0)}, "
        f"failed_retested={schedule_summary.get('rotation_playlist_retested_failed', 0) + schedule_summary.get('rotation_api_retested_failed', 0)}, "
        f"sources_covered={schedule_summary.get('fair_probe_sources_covered', 0)}, "
        f"new_source_items={schedule_summary.get('fair_probe_new_source_items', 0)}, "
        f"carryover_items={schedule_summary.get('fair_probe_carryover_items', 0)}, "
        f"cut={schedule_summary.get('fair_probe_cut_candidates', 0)}"
    )

    pipeline_results: Dict[str, Tuple[bool, Optional[Dict[str, Any]], str]] = {}
    stage_reject_counts: Dict[str, int] = {}

    if probe_slice:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            fmap = {pool.submit(evaluate_candidate_pipeline, item, stream_stats): item["url"] for item in probe_slice}
            for fut in as_completed(fmap):
                u = fmap[fut]
                try:
                    pipeline_results[u] = fut.result()
                except Exception as exc:
                    pipeline_results[u] = (False, None, f"pipeline_error:{type(exc).__name__}")

    # Load verified channel pool
    verified_pool = load_json_dict(VERIFIED_POOL_JSON)
    
    approved_channels: List[Dict[str, Any]] = []
    allowed_channels: List[Dict[str, Any]] = []
    seen_approved: Set[str] = set()
    latency_lookup: Dict[str, int] = {}
    stream_outcomes: Dict[str, bool] = {}
    auto_corrected_categories = 0
    pool_updates: Dict[str, Dict[str, Any]] = {}  # Tracks verified pool updates
    
    # Track channels that were tested and failed (for fail_streak increment)
    tested_and_failed: Set[str] = set()

    for item in probe_slice:
        u = item["url"]
        src_u = item.get("source_url", "")
        is_approved, ch_obj, outcome_rsn = pipeline_results.get(u, (False, None, "not_evaluated"))
        stream_outcomes[u] = bool(is_approved and ch_obj)

        if not is_approved or not ch_obj:
            stage_reject_counts[outcome_rsn] = stage_reject_counts.get(outcome_rsn, 0) + 1
            continue

        approved_url = ch_obj["url"]
        norm_url = normalize_url_key(approved_url)
        
        # Add to verified pool (success)
        if norm_url not in verified_pool:
            verified_pool[norm_url] = {
                "url": approved_url,
                "name": ch_obj["name"],
                "group": ch_obj["group"],
                "canonical_key": ch_obj.get("canonical_key"),
                "fail_streak": 0,
                "last_verified": now_ts,
                "last_fully_verified": now_ts
            }
        else:
            verified_pool[norm_url]["fail_streak"] = 0
            verified_pool[norm_url]["last_verified"] = now_ts
            verified_pool[norm_url]["last_fully_verified"] = now_ts
            
        pool_updates[norm_url] = verified_pool[norm_url]
        
        if approved_url in seen_approved:
            continue
        seen_approved.add(approved_url)

        if ch_obj.get("category_corrected"):
            auto_corrected_categories += 1

        lat_ms = int(ch_obj["latency_ms"])
        latency_lookup[approved_url] = lat_ms
        latency_lookup[normalize_url_key(approved_url)] = lat_ms
        approved_channels.append(ch_obj)

        if src_u in source_health:
            source_health[src_u]["playable_streams"] += 1

        if is_allowed_category(ch_obj["group"], DEFAULT_ALLOWED_CATEGORIES):
            allowed_channels.append(ch_obj)
            if src_u in source_health:
                source_health[src_u]["allowed_category_matches"] += 1

    for src_u, m in source_health.items():
        if src_u == str(LAST_GOOD_PLAYLIST_M3U):
            continue
        src_ok = bool(m.get("feed_ok", False)) or int(m.get("playable_streams", 0)) > 0
        src_rsn = str(m.get("feed_reason") or ("playable_streams_found" if src_ok else "no_playable_streams"))
        f_rec = record_source_failure_outcome(failure_state, src_u, succeeded=src_ok, reason=src_rsn, now_ts=now_ts)
        m["failure_state"] = f_rec.get("state", STATE_HEALTHY)
        m["recovery_count"] = int(f_rec.get("recovery_count", 0))

    saved_failure_state = save_failure_state(failure_state, FAILURE_STATE_JSON, now_ts=now_ts)

    base_approved = allowed_channels if allowed_channels else approved_channels

    ch_intel_data = build_and_save_channel_intelligence(base_approved, stream_stats=stream_stats, now_ts=now_ts)

    recovery_queue_data, ch_rec_stats, final_approved = update_channel_recovery_engine(
        prev_channels, base_approved, now_ts, stream_stats=stream_stats
    )

    source_intel_data = update_source_intelligence_db(
        source_health, final_approved, previous_known_canonicals, now_ts
    )

    updated_history = update_long_term_source_history(source_health, saved_failure_state, stream_outcomes, now_ts)
    updated_stream_stats = updated_history.get("streams") if isinstance(updated_history.get("streams"), dict) else stream_stats

    stream_metrics = build_detailed_stream_metrics(
        approved_channels=final_approved,
        pipeline_results=pipeline_results,
        stream_stats=updated_stream_stats,
        now_ts=now_ts,
    )

    dashboard_data = update_historical_performance_dashboard(
        final_approved, recovery_queue_data, source_intel_data, now_ts, stream_metrics=stream_metrics
    )

    unique_canonicals = {
        str(ch.get("canonical_key") or resolve_canonical_channel(ch.get("name", ""), ch.get("url", ""))[0])
        for ch in final_approved
    }

    intel_sum = ch_intel_data.get("summary") or {}
    log(
        f"Smart Channel Intelligence -> identities={intel_sum.get('unique_channel_identities', 0)}, "
        f"raw_urls_grouped={intel_sum.get('raw_verified_urls_grouped', 0)}, "
        f"avg_urls_per_id={intel_sum.get('dedup_compression_ratio', 1.0)}"
    )
    log(
        f"Pipeline Funnel -> discovered={len(discovered_candidates)}, evaluated={len(probe_slice)}, "
        f"approved={len(approved_channels)}, post_recovery={len(final_approved)} "
        f"(canonical={len(unique_canonicals)}, auto_cat_fixed={auto_corrected_categories})"
    )
    
    # Increment fail_streak for candidates that were tested and failed
    for item in probe_slice:
        u = item["url"]
        norm_u = normalize_url_key(u)
        if u in pipeline_results and not pipeline_results[u][0]:  # Tested and failed
            tested_and_failed.add(norm_u)
            if norm_u in verified_pool:
                if "fail_streak" not in verified_pool[norm_u]:
                    verified_pool[norm_u]["fail_streak"] = 0
                verified_pool[norm_u]["fail_streak"] += 1
                if "last_verified" not in verified_pool[norm_u]:
                    verified_pool[norm_u]["last_verified"] = now_ts
                
    # Remove entries with fail_streak >= 3
    to_remove = [
        k for k, v in verified_pool.items()
        if v.get("fail_streak", 0) >= CHANNEL_FAIL_THRESHOLD
    ]
    for k in to_remove:
        del verified_pool[k]
    
    # Add verified pool entries to final_approved
    pool_entries = []
    for norm_url, data in verified_pool.items():
        # Only include if verified within TTL (configurable, default 72h)
        if now_ts - data.get("last_verified", 0) < VERIFIED_POOL_TTL_SEC:
            pool_entries.append({
                "name": data["name"],
                "url": data["url"],
                "group": data["group"],
                "canonical_key": data.get("canonical_key"),
                "status": "APPROVED_CHANNEL",
                "latency_ms": data.get("latency_ms", 999999),
                "kind": data.get("kind", "media"),
                "rank_score": data.get("rank_score", 0.0),
                "from_pool": True
            })
    
    # Merge pool entries into final_approved
    unique_keys = {str(ch.get("canonical_key")) for ch in final_approved}
    for ch in pool_entries:
        if str(ch.get("canonical_key")) not in unique_keys:
            final_approved.append(ch)
    
    # Save updated verified pool
    atomic_write_json(VERIFIED_POOL_JSON, verified_pool, compact=True)

    health_report = {
        "updated_at": now_ts,
        "updated_at_utc": format_utc_timestamp(now_ts),
        "stream_metrics": stream_metrics,
        "channel_intelligence_summary": intel_sum,
        "rotation_summary": schedule_summary,
        "guard_stats": {
            "network_failures": GUARD.network_failures,
            "rate_limit_hits": GUARD.rate_limit_hits,
            "blocked_hosts": sorted(GUARD.blocked_hosts),
        },
        "failure_management": saved_failure_state.get("summary") or {},
        "channel_recovery": ch_rec_stats,
        "dashboard_windows": {
            k: {
                "runs_recorded": v.get("runs_recorded", 0),
                "avg_active_channels": v.get("avg_active_channels", 0.0),
            }
            for k, v in (dashboard_data.get("windows") or {}).items()
            if isinstance(v, dict)
        },
        "summary": {
            "discovered_candidates": len(discovered_candidates),
            "candidates_evaluated": len(probe_slice),
            "approved_channels": len(approved_channels),
            "post_recovery_channels": len(final_approved),
            "unique_canonical_channels": len(unique_canonicals),
            "auto_corrected_categories": auto_corrected_categories,
            "allowed_category_matches": len(allowed_channels),
            "rejection_breakdown": dict(sorted(stage_reject_counts.items(), key=lambda x: x[1], reverse=True)),
        },
        "sources": source_health,
    }
    atomic_write_json(SOURCE_HEALTH_JSON, health_report)

    create_pre_update_snapshot(MASTER_PLAYLIST_M3U, SNAPSHOT_DIR)
    create_pre_update_snapshot(LAST_GOOD_PLAYLIST_M3U, SNAPSHOT_DIR)

    new_m3u_text = render_master_m3u(final_approved, priority_names=custom_top_names)
    clean_prev_m3u_text = sanitize_m3u_text(prev_m3u_text, priority_names=custom_top_names) if prev_m3u_text else ""
    guard_ok, guard_metrics = evaluate_smart_rollback_guard(clean_prev_m3u_text or prev_m3u_text, new_m3u_text)

    try:
        if guard_ok:
            atomic_write_text(MASTER_PLAYLIST_M3U, new_m3u_text)
            log(
                f"Candidate {MASTER_PLAYLIST_M3U} written ({guard_metrics.get('new_count', 0)} entries, "
                f"count_ratio={guard_metrics.get('count_ratio', 'n/a')}, "
                f"id_ratio={guard_metrics.get('identity_retention_ratio', 'n/a')}, "
                f"cat_ratio={guard_metrics.get('category_retention_ratio', 'n/a')}); awaiting regression tests."
            )
            effective_m3u_text = new_m3u_text
        else:
            log(f"Smart Rollback triggered: {guard_metrics}. Keeping sanitized known-good playlist.")
            if clean_prev_m3u_text:
                effective_m3u_text = clean_prev_m3u_text
                atomic_write_text(MASTER_PLAYLIST_M3U, effective_m3u_text)
            else:
                effective_m3u_text = new_m3u_text
                atomic_write_text(MASTER_PLAYLIST_M3U, effective_m3u_text)

        build_custom_priority_playlist(
            base_m3u_text=effective_m3u_text,
            custom_top_names=custom_top_names,
            output_path=CUSTOM_PLAYLIST_M3U,
            dedup_by_name=True,
            latency_lookup=latency_lookup,
        )

        raw_approved_m3u = render_master_m3u(approved_channels, priority_names=custom_top_names)
        build_all_bd_ott_playlist(
            base_m3u_text=effective_m3u_text,
            output_path=ALL_BD_OTT_PLAYLIST_M3U,
            dedup_by_name=True,
            latency_lookup=latency_lookup,
            extra_m3u_texts=[new_m3u_text, raw_approved_m3u, clean_prev_m3u_text or prev_m3u_text],
        )
        if not ALL_BD_OTT_PLAYLIST_M3U.exists():
            ALL_BD_OTT_PLAYLIST_M3U.write_text(
                '#EXTM3U url-tvg="" x-tvg-url="" playlist-name="BD All OTT Playlist"\n',
                encoding="utf-8",
            )

        reg_ok, reg_report = run_automated_regression_tests(
            master_path=MASTER_PLAYLIST_M3U,
            last_good_path=LAST_GOOD_PLAYLIST_M3U,
            custom_path=CUSTOM_PLAYLIST_M3U,
            bd_ott_path=ALL_BD_OTT_PLAYLIST_M3U,
            allow_missing_last_good=not had_last_good,
        )
    except Exception:
        log("Unexpected error while publishing playlists -> restoring pre-run state.")
        restore_published_state(pre_run_state)
        raise

    if not reg_ok:
        log(f"Regression test FAILED -> {reg_report}")
        log("Restoring pre-run playlists (master, last_good, custom, bd_ott) from the immutable backup.")
        restore_published_state(pre_run_state)
        emit_ci_status(False, reg_report)
        return EXIT_REGRESSION_FAILED

    atomic_write_text(
        LAST_GOOD_PLAYLIST_M3U,
        MASTER_PLAYLIST_M3U.read_text(encoding="utf-8", errors="ignore"),
    )
    log(f"Automated regression tests passed. {LAST_GOOD_PLAYLIST_M3U} promoted.")
    emit_ci_status(True, reg_report)
    
    # End-of-run structured summary log
    final_playlist_entries, _ = parse_m3u_to_channel_dicts(MASTER_PLAYLIST_M3U.read_text(encoding="utf-8", errors="ignore"))
    log(
        "PIPELINE SUMMARY -> "
        f"total_candidates={len(discovered_candidates)}, "
        f"batch_start_cursor={cursor}, "
        f"batch_verified={len(probe_slice)}, "
        f"next_cursor={next_cursor}, "
        f"verified_pool_size={len(verified_pool)}, "
        f"final_playlist_count={len(final_playlist_entries)}, "
        f"rollback_status={'TRIGGERED' if not guard_ok else 'PASSED'}"
    )
    
    return EXIT_OK


def main() -> int:
    return run_auto_update()


if __name__ == "__main__":
    raise SystemExit(main())
