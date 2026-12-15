"""
Autonomous Multi-Platform OTT & Recursive Scraper Discovery Engine (V10.0)
-------------------------------------------------------------------------
- Keeps all existing public sources (`iptv-org`, existing JSON buckets,
  `mined_scraper_patterns.json`, `source_history.json`, `domain_headers.json`) intact.
- Adds recursive multi-depth source discovery:
    1. Deep Source Crawler (web pages, raw indexes, open repos)
    2. Domain Discovery (IPTV / OTT / HLS / M3U / BDIX / BD & IN TV domains)
    3. Playlist Index Scanner (.m3u, .m3u8, .json, .txt index discovery)
    4. GitHub Repository Scanner (quota-aware search + repo tree/file scanning)
    5. Source Expansion (extracts new domains/sub-feeds/API paths recursively)
    6. Search Engine Discovery (query-driven public search / DuckDuckGo HTML endpoints)
    7. SQLite Self-Learning Store (`discovery_learning.db`) scoring domains & sources
- Properly repairs and parses malformed/truncated JSON payloads (fixing unterminated
  strings and trailing commas) instead of skipping or hiding parse warnings.
- Properly sanitizes and normalizes IPv6 URLs (wrapping bare IPv6 hosts in `[...]`
  and stripping stray brackets from IPv4/domain hosts) before URL parsing and HTTP
  requests so `Invalid IPv6 URL` exceptions are prevented at the root.
- Outputs clean typed buckets (`playlists`, `direct_streams`, `json_api_streams`) plus
  `discovered_imported.m3u`.
"""
from __future__ import annotations

import base64
import hashlib
import html
import ipaddress
import json
import os
import re
import sqlite3
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

DISCOVERED_SOURCES_JSON = Path(os.getenv("DISCOVERED_SOURCES_JSON", "discovered_sources.json"))
MINED_PATTERNS_JSON = Path(os.getenv("MINED_PATTERNS_JSON", "mined_scraper_patterns.json"))
SOURCE_HISTORY_JSON = Path(os.getenv("SOURCE_HISTORY_JSON", "source_history.json"))
DOMAIN_HEADERS_JSON = Path(os.getenv("DOMAIN_HEADERS_JSON", "domain_headers.json"))
IMPORTED_PLAYLIST_M3U = Path(os.getenv("DISCOVERED_IMPORTED_M3U", "discovered_imported.m3u"))
DISCOVERY_DB_PATH = Path(os.getenv("DISCOVERY_DB_PATH", "discovery_learning.db"))

DISCOVERY_INTENSITY = os.getenv("DISCOVERY_INTENSITY", "medium").strip().lower()
MAX_WORKERS = max(4, min(24, int(os.getenv("DISCOVERY_WORKERS", "14"))))
HTTP_TIMEOUT = max(3.0, min(20.0, float(os.getenv("DISCOVERY_TIMEOUT", "8.0"))))
MAX_DISCOVERY_SEEDS = max(
    10,
    min(
        500,
        int(
            os.getenv(
                "MAX_DISCOVERY_SEEDS",
                "260" if DISCOVERY_INTENSITY == "high" else ("180" if DISCOVERY_INTENSITY == "medium" else "70"),
            )
        ),
    ),
)
MAX_SUBPAGES_PER_DOMAIN = max(1, min(12, int(os.getenv("MAX_SUBPAGES_PER_DOMAIN", "6"))))
MAX_HIDDEN_PATH_PROBES_PER_HOST = max(0, min(12, int(os.getenv("MAX_HIDDEN_PATH_PROBES_PER_HOST", "6"))))
MAX_RECURSION_DEPTH = max(
    1,
    min(
        4,
        int(
            os.getenv(
                "MAX_RECURSION_DEPTH",
                "3" if DISCOVERY_INTENSITY == "high" else ("2" if DISCOVERY_INTENSITY == "medium" else "1"),
            )
        ),
    ),
)
MAX_RECURSIVE_NODES_PER_WAVE = max(
    10,
    min(
        200,
        int(
            os.getenv(
                "MAX_RECURSIVE_NODES_PER_WAVE",
                "90" if DISCOVERY_INTENSITY == "high" else ("45" if DISCOVERY_INTENSITY == "medium" else "15"),
            )
        ),
    ),
)
GH_TOKEN = os.getenv("GITHUB_TOKEN", "").strip()

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

DEFAULT_DOMAIN_HEADER_PROFILES: Dict[str, Dict[str, str]] = {
    "aynaott.com": {"Referer": "https://aynaott.com/", "Origin": "https://aynaott.com"},
    "jagobd.com": {"Referer": "https://www.jagobd.com/", "Origin": "https://www.jagobd.com"},
    "toffeelive.com": {"Referer": "https://toffeelive.com/", "Origin": "https://toffeelive.com"},
    "bioscopelive.com": {"Referer": "https://www.bioscopelive.com/", "Origin": "https://www.bioscopelive.com"},
    "bongobd.com": {"Referer": "https://bongobd.com/", "Origin": "https://bongobd.com"},
    "tsports.com": {"Referer": "https://www.tsports.com/", "Origin": "https://www.tsports.com"},
    "rabbitholebd.com": {"Referer": "https://www.rabbitholebd.com/", "Origin": "https://www.rabbitholebd.com"},
}

DEFAULT_SEED_DOMAINS_AND_FEEDS: List[str] = [
    "https://aynaott.com",
    "https://www.aynaott.com",
    "https://jagobd.com",
    "https://www.jagobd.com",
    "https://toffeelive.com",
    "https://www.bioscopelive.com",
    "https://bongobd.com",
    "https://www.tsports.com",
    "https://www.rabbitholebd.com",
    "https://iptv-org.github.io/iptv/index.m3u",
    "https://iptv-org.github.io/iptv/countries/bd.m3u",
    "https://iptv-org.github.io/iptv/countries/in.m3u",
    "https://iptv-org.github.io/iptv/languages/ben.m3u",
    "https://iptv-org.github.io/iptv/languages/hin.m3u",
    "https://iptv-org.github.io/iptv/languages/eng.m3u",
    "https://iptv-org.github.io/iptv/categories/news.m3u",
    "https://iptv-org.github.io/iptv/categories/sports.m3u",
    "https://iptv-org.github.io/iptv/categories/movies.m3u",
    "https://iptv-org.github.io/iptv/categories/kids.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/bd.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/in.m3u",
    "https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8",
    "https://iptv-org.github.io/api/streams.json",
    "https://iptv-org.github.io/api/channels.json",
]

GITHUB_SCRAPER_QUERIES: List[str] = [
    "bangla iptv m3u8 scraper",
    "bd live tv m3u8 python",
    "jagobd aynaott toffee m3u8",
    "bangladesh live tv playlist m3u",
    "bengali tv m3u8",
    "kolkata bangla live m3u",
    "free iptv sports m3u8",
]

SEARCH_ENGINE_QUERIES: List[str] = [
    "bangla iptv m3u8 playlist github",
    "bd live tv m3u8 stream link",
    "kolkata bangla tv m3u playlist",
    "free iptv m3u json playlist index",
    "bdix live tv m3u8 playlist",
]

GITHUB_REPO_FILES: Tuple[str, ...] = (
    "playlist.m3u",
    "playlist.m3u8",
    "index.m3u",
    "index.m3u8",
    "tv.m3u",
    "tv.m3u8",
    "bd.m3u",
    "bd.m3u8",
    "bangla.m3u",
    "bangla.m3u8",
    "kolkata.m3u",
    "sports.m3u",
    "sports.m3u8",
    "news.m3u",
    "live.m3u",
    "channels.m3u",
    "channels.json",
    "streams.json",
    "sources.txt",
    "playlists.txt",
    "scraper.py",
    "update.py",
    "main.py",
    "iptv.py",
    "ott.py",
    "app.py",
)

COMMON_HIDDEN_PROBE_PATHS: Tuple[str, ...] = (
    "/live",
    "/tv",
    "/channels",
    "/api/channels",
    "/api/live",
    "/api/streams",
    "/api/v1/channels",
    "/api/v2/channels",
    "/playlist.m3u8",
    "/playlist.m3u",
    "/index.m3u8",
    "/index.m3u",
    "/master.m3u8",
    "/channels.json",
    "/streams.json",
)

STREAM_PATH_HINTS = (
    ".m3u8",
    ".m3u",
    ".mpd",
    ".ts",
    ".txt",
    "/live/",
    "/hls/",
    "/stream",
    "/api/",
    "/v1/",
    "/v2/",
    "/v3/",
    "playlist.m3u8",
    "playlist.m3u",
    "index.m3u8",
    "index.m3u",
    "master.m3u8",
    "chunklist",
    "channels.json",
    "streams.json",
)

DOMAIN_IPTV_KEYWORDS = (
    "iptv",
    "m3u",
    "m3u8",
    "hls",
    "ott",
    "live",
    "stream",
    "tv",
    "bdix",
    "bangla",
    "jagobd",
    "ayna",
    "toffee",
    "bongo",
    "bioscope",
    "tsports",
)

OTT_SUBPAGE_HINTS = (
    "/live",
    "/tv",
    "/channel",
    "/channels",
    "/watch",
    "/sports",
    "/news",
    "/bangla",
    "/player",
)

URL_RE = re.compile(r"https?://[^\s'\"<>()\]]+", re.I)
ESCAPED_URL_RE = re.compile(r"https?:(?:\\/|%2[fF])[^\s'\"<>()\]]+", re.I)
HREF_SRC_RE = re.compile(
    r"""(?:href|src|data-src|data-url|data-stream|data-hls|data-mpd|file|url|endpoint|api|streamUrl|playUrl|m3u8)\s*[:=]\s*['"]([^'"]+)['"]""",
    re.I,
)
API_PATH_RE = re.compile(
    r"""['"](/(?:api|v[1-3]|live|stream|channel|channels|tv|ott|hls|dash)[a-zA-Z0-9_./-]*)['"]""",
    re.I,
)
B64_BLOB_RE = re.compile(r"\b[A-Za-z0-9+/]{36,}={0,2}\b")

EXCLUDED_DOMAINS = (
    "example.com",
    "localhost",
    "127.0.0.1",
    "w3.org",
    "schema.org",
    "epgshare.online",
    "xmltv",
    "facebook.com",
    "twitter.com",
    "x.com",
    "instagram.com",
    "youtube.com",
    "youtu.be",
    "google.com",
    "gstatic.com",
    "cloudflare.com",
    "jsdelivr.net",
    "unpkg.com",
    "duckduckgo.com",
)


def log(msg: str) -> None:
    print(f"[DiscoveryV10.0] {msg}", flush=True)


def _has_control_or_binary_chars(s: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in s)


def normalize_ipv6_url(raw_url: str) -> str:
    """
    Repairs malformed IPv6 URLs before urllib.parse touches them:
    - Wraps bare IPv6 hosts in `[...]`
    - Fixes missing closing `]`
    - Removes stray `[` or `]` around non-IPv6 hostnames/IPv4 addresses
    """
    u = (raw_url or "").strip()
    if not u or _has_control_or_binary_chars(u):
        return ""
    m = re.match(r"^(https?://)([^/?#]+)(.*)$", u, re.I)
    if not m:
        return u
    scheme, authority, rest = m.group(1), m.group(2), m.group(3)

    userinfo = ""
    hostport = authority
    if "@" in authority:
        userinfo, hostport = authority.rsplit("@", 1)
        userinfo += "@"

    if "[" in hostport or "]" in hostport:
        inner = hostport.lstrip("[")
        port_part = ""
        if "]" in inner:
            addr_cand, after_bracket = inner.split("]", 1)
            if after_bracket.startswith(":") and after_bracket[1:].isdigit():
                port_part = after_bracket
        else:
            if ":" in inner:
                head, tail = inner.rsplit(":", 1)
                if tail.isdigit():
                    try:
                        ipaddress.IPv6Address(head.split("%")[0])
                        addr_cand = head
                        port_part = ":" + tail
                    except ValueError:
                        addr_cand = inner
                else:
                    addr_cand = inner
            else:
                addr_cand = inner

        zone_stripped = addr_cand.split("%")[0]
        try:
            ipaddress.IPv6Address(zone_stripped)
            return f"{scheme}{userinfo}[{addr_cand}]{port_part}{rest}"
        except ValueError:
            cleaned_hp = hostport.replace("[", "").replace("]", "")
            return f"{scheme}{userinfo}{cleaned_hp}{rest}"

    if hostport.count(":") >= 2:
        head, tail = hostport.rsplit(":", 1)
        if tail.isdigit():
            try:
                ipaddress.IPv6Address(head.split("%")[0])
                return f"{scheme}{userinfo}[{head}]:{tail}{rest}"
            except ValueError:
                pass
        try:
            ipaddress.IPv6Address(hostport.split("%")[0])
            return f"{scheme}{userinfo}[{hostport}]{rest}"
        except ValueError:
            return ""

    return f"{scheme}{userinfo}{hostport}{rest}"


def safe_urlparse(url: str) -> Optional[urllib.parse.ParseResult]:
    normalized = normalize_ipv6_url(url)
    if not normalized or _has_control_or_binary_chars(normalized):
        return None
    try:
        parsed = urllib.parse.urlparse(normalized)
        host = parsed.hostname
        _ = parsed.port
        if not host:
            return None
        return parsed
    except Exception:
        return None


def parse_json_lenient(raw_text: str) -> Optional[Any]:
    """
    Parses JSON payloads, repairing truncated strings, unclosed brackets/braces,
    and trailing commas rather than failing with 'Unterminated string'.
    """
    if not raw_text or not isinstance(raw_text, str):
        return None
    txt = raw_text.lstrip("\ufeff \t\r\n")
    if not txt:
        return None

    try:
        return json.loads(txt)
    except json.JSONDecodeError:
        pass

    in_string = False
    escape_next = False
    stack: List[str] = []
    last_safe_idx = 0

    for idx, ch in enumerate(txt):
        if in_string:
            if escape_next:
                escape_next = False
            elif ch == "\\":
                escape_next = True
            elif ch == '"':
                in_string = False
                if not stack:
                    last_safe_idx = idx + 1
        else:
            if ch == '"':
                in_string = True
            elif ch == "{":
                stack.append("}")
            elif ch == "[":
                stack.append("]")
            elif ch in ("}", "]"):
                if stack and stack[-1] == ch:
                    stack.pop()
                    if not stack:
                        last_safe_idx = idx + 1

    if last_safe_idx > 0:
        try:
            return json.loads(txt[:last_safe_idx])
        except json.JSONDecodeError:
            pass

    repaired = txt
    if escape_next:
        repaired = repaired[:-1]
    if in_string:
        repaired += '"'

    repaired = re.sub(r',\s*"[^"]*"\s*:\s*$', "", repaired)
    repaired = re.sub(r',\s*"[^"]*"\s*$', "", repaired)
    repaired = re.sub(r",\s*$", "", repaired)

    if stack:
        repaired += "".join(reversed(stack))

    try:
        return json.loads(repaired)
    except json.JSONDecodeError:
        return None


def load_json_dict(path: Path) -> Dict[str, Any]:
    try:
        if path.exists():
            data = parse_json_lenient(path.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(data, dict):
                return data
    except Exception as exc:
        log(f"Failed to read {path}: {exc}")
    return {}


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, path)


def atomic_write_json(path: Path, payload: Dict[str, Any], compact: bool = False) -> None:
    indent = None if compact else 2
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=indent, separators=(',', ':') if compact else None))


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
    if not DOMAIN_HEADERS_JSON.exists():
        try:
            atomic_write_json(DOMAIN_HEADERS_JSON, profiles, compact=False)
        except Exception:
            pass
    return profiles


DOMAIN_HEADERS = load_domain_header_profiles()


def get_headers_for_url(url: str, extra_headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    headers: Dict[str, str] = {
        "User-Agent": UA,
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
    if extra_headers:
        headers.update(extra_headers)
    return headers


def clean_url(raw_u: str, base_url: str = "") -> str:
    if not raw_u or not isinstance(raw_u, str):
        return ""
    if _has_control_or_binary_chars(raw_u):
        return ""
    u = html.unescape(raw_u)
    u = (
        u.replace("\\/", "/")
        .replace("\\u002f", "/")
        .replace("\\u002F", "/")
        .replace("%2f", "/")
        .replace("%2F", "/")
        .strip()
        .rstrip(".,;'\"])}> ")
    )
    if not u or _has_control_or_binary_chars(u) or u.startswith(("#", "javascript:", "data:", "mailto:")):
        return ""
    if u.startswith(("http://", "https://")):
        resolved = normalize_ipv6_url(u)
    elif base_url:
        norm_base = normalize_ipv6_url(base_url)
        if not norm_base or not safe_urlparse(norm_base):
            return ""
        try:
            resolved = normalize_ipv6_url(urllib.parse.urljoin(norm_base, u))
        except Exception:
            return ""
    else:
        return ""

    parsed = safe_urlparse(resolved)
    if not parsed or parsed.scheme not in ("http", "https") or not parsed.netloc:
        return ""
    return parsed.geturl()


def is_excluded_url(url: str) -> bool:
    parsed = safe_urlparse(url)
    if not parsed:
        return True
    low = parsed.geturl().lower()
    if any(dom in low for dom in EXCLUDED_DOMAINS):
        return True
    if parsed.path.lower().endswith(
        (".css", ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico", ".woff", ".woff2", ".ttf", ".eot", ".pdf")
    ):
        return True
    return False


def http_get_sample(
    url: str,
    max_bytes: int = 786432,
    timeout: float = HTTP_TIMEOUT,
    extra_headers: Optional[Dict[str, str]] = None,
) -> Tuple[int, Dict[str, str], bytes, str]:
    parsed = safe_urlparse(url)
    if not parsed:
        return 0, {}, b"", ""
    target_url = parsed.geturl()
    headers = get_headers_for_url(target_url, extra_headers=extra_headers)
    try:
        req = urllib.request.Request(target_url, headers=headers, method="GET")
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            final_url = clean_url(resp.geturl() or target_url) or target_url
            hdrs = {str(k).lower(): str(v) for k, v in (resp.headers.items() if resp.headers else [])}
            data = resp.read(max_bytes) if max_bytes > 0 else resp.read()
            return status, hdrs, data or b"", final_url
    except urllib.error.HTTPError as exc:
        hdrs = {str(k).lower(): str(v) for k, v in (exc.headers.items() if exc.headers else [])}
        err_url = clean_url(exc.geturl() or target_url) or target_url
        return int(exc.code), hdrs, b"", err_url
    except Exception:
        return 0, {}, b"", target_url


# =====================================================================
# SQLITE SELF-LEARNING & RECURSIVE DISCOVERY STORE
# =====================================================================
class DiscoveryLearningStore:
    def __init__(self, db_path: Path = DISCOVERY_DB_PATH) -> None:
        self.db_path = db_path
        self.conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS discovered_sources (
                url_hash TEXT PRIMARY KEY,
                url TEXT UNIQUE NOT NULL,
                kind TEXT NOT NULL,
                domain TEXT NOT NULL,
                parent_url TEXT DEFAULT '',
                depth INTEGER DEFAULT 0,
                discovery_method TEXT DEFAULT 'seed',
                hits INTEGER DEFAULT 1,
                success_hits INTEGER DEFAULT 0,
                fail_hits INTEGER DEFAULT 0,
                yield_count INTEGER DEFAULT 0,
                trust_score REAL DEFAULT 50.0,
                last_seen INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS discovered_domains (
                domain TEXT PRIMARY KEY,
                root_url TEXT NOT NULL,
                parent_domain TEXT DEFAULT '',
                seen_count INTEGER DEFAULT 1,
                playlist_yield INTEGER DEFAULT 0,
                trust_score REAL DEFAULT 50.0,
                last_seen INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS search_query_history (
                query_text TEXT PRIMARY KEY,
                engine TEXT NOT NULL,
                last_run INTEGER DEFAULT 0,
                results_found INTEGER DEFAULT 0
            );
            """
        )
        self.conn.commit()

    def record_source(
        self,
        url: str,
        kind: str = "candidate",
        parent_url: str = "",
        depth: int = 0,
        method: str = "crawler",
        yield_delta: int = 0,
        success: Optional[bool] = None,
    ) -> None:
        u = clean_url(url)
        if not u:
            return
        parsed = safe_urlparse(u)
        if not parsed or not parsed.hostname:
            return
        domain = parsed.hostname.lower()
        uhash = hashlib.sha256(u.encode("utf-8")).hexdigest()[:24]
        now_ts = int(time.time())
        succ_inc = 1 if success is True else 0
        fail_inc = 1 if success is False else 0
        score_delta = (4.0 if success is True else (-5.0 if success is False else 0.0)) + min(10.0, yield_delta * 0.5)

        self.conn.execute(
            """
            INSERT INTO discovered_sources (
                url_hash, url, kind, domain, parent_url, depth, discovery_method,
                hits, success_hits, fail_hits, yield_count, trust_score, last_seen
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                kind = CASE WHEN excluded.kind != 'candidate' THEN excluded.kind ELSE discovered_sources.kind END,
                hits = discovered_sources.hits + 1,
                success_hits = discovered_sources.success_hits + excluded.success_hits,
                fail_hits = discovered_sources.fail_hits + excluded.fail_hits,
                yield_count = discovered_sources.yield_count + excluded.yield_count,
                trust_score = MAX(5.0, MIN(100.0, discovered_sources.trust_score + ?)),
                last_seen = excluded.last_seen
            """,
            (
                uhash,
                u,
                kind,
                domain,
                parent_url[:400],
                int(depth),
                method,
                succ_inc,
                fail_inc,
                int(yield_delta),
                max(5.0, min(100.0, 50.0 + score_delta)),
                now_ts,
                score_delta,
            ),
        )

    def record_domain(
        self,
        root_url: str,
        parent_domain: str = "",
        playlist_yield: int = 0,
    ) -> None:
        u = clean_url(root_url)
        parsed = safe_urlparse(u)
        if not parsed or not parsed.hostname:
            return
        dom = parsed.hostname.lower()
        root = f"{parsed.scheme}://{parsed.netloc}"
        now_ts = int(time.time())
        boost = min(8.0, playlist_yield * 1.5)
        self.conn.execute(
            """
            INSERT INTO discovered_domains (
                domain, root_url, parent_domain, seen_count, playlist_yield, trust_score, last_seen
            )
            VALUES (?, ?, ?, 1, ?, ?, ?)
            ON CONFLICT(domain) DO UPDATE SET
                seen_count = discovered_domains.seen_count + 1,
                playlist_yield = discovered_domains.playlist_yield + excluded.playlist_yield,
                trust_score = MAX(10.0, MIN(100.0, discovered_domains.trust_score + ?)),
                last_seen = excluded.last_seen
            """,
            (dom, root, parent_domain.lower(), int(playlist_yield), 50.0 + boost, now_ts, boost),
        )

    def log_search_query(self, query_text: str, engine: str, results_found: int) -> None:
        self.conn.execute(
            """
            INSERT INTO search_query_history (query_text, engine, last_run, results_found)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(query_text) DO UPDATE SET
                engine = excluded.engine,
                last_run = excluded.last_run,
                results_found = excluded.results_found
            """,
            (query_text, engine, int(time.time()), int(results_found)),
        )

    def get_top_learned_urls(self, limit: int = 80) -> List[str]:
        rows = self.conn.execute(
            """
            SELECT url FROM discovered_sources
            WHERE trust_score >= 45.0
            ORDER BY trust_score DESC, yield_count DESC, last_seen DESC
            LIMIT ?
            """,
            (int(limit),),
        ).fetchall()
        return [str(r[0]) for r in rows if r and r[0]]

    def get_top_learned_domains(self, limit: int = 50) -> List[str]:
        rows = self.conn.execute(
            """
            SELECT root_url FROM discovered_domains
            WHERE trust_score >= 45.0
            ORDER BY trust_score DESC, playlist_yield DESC, seen_count DESC
            LIMIT ?
            """,
            (int(limit),),
        ).fetchall()
        return [str(r[0]) for r in rows if r and r[0]]

    def get_url_score_map(self) -> Dict[str, float]:
        rows = self.conn.execute("SELECT url, trust_score FROM discovered_sources").fetchall()
        return {str(r[0]): float(r[1]) for r in rows if r and r[0]}

    def stats(self) -> Dict[str, int]:
        src_cnt = self.conn.execute("SELECT COUNT(*) FROM discovered_sources").fetchone()[0]
        dom_cnt = self.conn.execute("SELECT COUNT(*) FROM discovered_domains").fetchone()[0]
        high_trust = self.conn.execute("SELECT COUNT(*) FROM discovered_sources WHERE trust_score >= 60.0").fetchone()[0]
        return {
            "learned_sources": int(src_cnt),
            "learned_domains": int(dom_cnt),
            "high_trust_sources": int(high_trust),
        }

    def close(self) -> None:
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            self.conn.commit()
            self.conn.close()
        except Exception:
            pass


def _decode_hidden_base64_urls(txt: str, base_url: str) -> List[str]:
    decoded_urls: List[str] = []
    for m in B64_BLOB_RE.findall(txt or ""):
        try:
            padded = m + ("=" * ((4 - len(m) % 4) % 4))
            raw_dec = base64.b64decode(padded, validate=False).decode("utf-8", errors="ignore")
            if _has_control_or_binary_chars(raw_dec):
                continue
            if "http" in raw_dec or "/" in raw_dec:
                for sub_m in URL_RE.findall(raw_dec):
                    cu = clean_url(sub_m, base_url)
                    if cu:
                        decoded_urls.append(cu)
                for p_m in API_PATH_RE.findall(raw_dec):
                    cu = clean_url(p_m, base_url)
                    if cu:
                        decoded_urls.append(cu)
        except Exception:
            continue
    return decoded_urls


def is_iptv_related_domain(host: str) -> bool:
    h = (host or "").lower().strip()
    if not h:
        return False
    return any(kw in h for kw in DOMAIN_IPTV_KEYWORDS)


def is_playlist_index_url(url: str) -> bool:
    parsed = safe_urlparse(url)
    if not parsed:
        return False
    low_path = (parsed.path or "").lower()
    if low_path.endswith((".m3u", ".m3u8", ".json", ".txt")):
        return True
    if any(k in low_path for k in ("/api/", "/playlist", "/channels", "/streams")):
        return True
    return False


# =====================================================================
# SEARCH ENGINE DISCOVERY (PUBLIC INDEX / DUCKDUCKGO HTML)
# =====================================================================
def discover_via_search_engines(store: Optional[DiscoveryLearningStore] = None) -> Tuple[List[str], List[str]]:
    """
    Queries public search endpoints (DuckDuckGo HTML lightweight endpoint)
    to discover new IPTV/M3U repositories, playlist indexes, and OTT domains.
    """
    if DISCOVERY_INTENSITY == "low":
        log("Low intensity mode: skipping Search Engine Discovery.")
        return [], []

    queries = SEARCH_ENGINE_QUERIES[:2] if DISCOVERY_INTENSITY == "medium" else SEARCH_ENGINE_QUERIES
    found_urls: List[str] = []
    found_domains: List[str] = []
    seen_u: Set[str] = set()
    seen_d: Set[str] = set()

    for q in queries:
        ddg_url = f"https://html.duckduckgo.com/html/?q={urllib.parse.quote_plus(q)}"
        st, _, data, _ = http_get_sample(
            ddg_url,
            max_bytes=524288,
            timeout=min(HTTP_TIMEOUT, 7.0),
            extra_headers={"Referer": "https://html.duckduckgo.com/"},
        )
        q_hits = 0
        if st == 200 and data:
            page = data.decode("utf-8", errors="ignore")
            # Extract direct URLs and DuckDuckGo uddg redirect parameters
            for raw_href in HREF_SRC_RE.findall(page):
                target = raw_href
                if "uddg=" in raw_href:
                    parsed_href = safe_urlparse(clean_url(raw_href, "https://html.duckduckgo.com/"))
                    if parsed_href:
                        qs = urllib.parse.parse_qs(parsed_href.query)
                        if qs.get("uddg"):
                            target = urllib.parse.unquote(qs["uddg"][0])
                cu = clean_url(target)
                if not cu or is_excluded_url(cu):
                    continue
                parsed_c = safe_urlparse(cu)
                if not parsed_c or not parsed_c.hostname:
                    continue
                host = parsed_c.hostname.lower()
                if is_playlist_index_url(cu) or "github.com" in host or "githubusercontent.com" in host or is_iptv_related_domain(host):
                    if cu not in seen_u:
                        seen_u.add(cu)
                        found_urls.append(cu)
                        q_hits += 1
                    root_dom = f"{parsed_c.scheme}://{parsed_c.netloc}"
                    if is_iptv_related_domain(host) and root_dom not in seen_d:
                        seen_d.add(root_dom)
                        found_domains.append(root_dom)
                        if store:
                            store.record_domain(root_dom, parent_domain="search_engine")

        if store:
            store.log_search_query(q, "duckduckgo_html", q_hits)

    log(f"Search Engine Discovery found {len(found_urls)} candidate links & {len(found_domains)} domains.")
    return found_urls, found_domains


def collect_seed_targets(
    existing_data: Optional[Dict[str, Any]] = None,
    mined_patterns: Optional[Dict[str, Any]] = None,
    history_data: Optional[Dict[str, Any]] = None,
    store: Optional[DiscoveryLearningStore] = None,
) -> List[str]:
    candidates: List[str] = []
    seen: Set[str] = set()

    def add_cand(raw: Any) -> None:
        u = clean_url(str(raw or ""))
        if u and not is_excluded_url(u) and u not in seen:
            seen.add(u)
            candidates.append(u)

    env_seeds = os.getenv("DISCOVERY_EXTRA_SEEDS", "")
    for part in re.split(r"[,\n;]+", env_seeds):
        add_cand(part)

    for s in DEFAULT_SEED_DOMAINS_AND_FEEDS:
        add_cand(s)

    if store is not None:
        for learned_u in store.get_top_learned_urls(limit=80):
            add_cand(learned_u)
        for learned_dom in store.get_top_learned_domains(limit=40):
            add_cand(learned_dom)

    if isinstance(mined_patterns, dict):
        for dom in (mined_patterns.get("discovered_domains") or []):
            add_cand(dom)
        for ep in (mined_patterns.get("discovered_endpoints") or []):
            add_cand(ep)

    if isinstance(existing_data, dict):
        for key in (
            "playlists",
            "direct_streams",
            "json_api_streams",
            "discovered_api_routes",
            "all_bot_playlists",
            "all_upstream_sources",
        ):
            items = existing_data.get(key)
            if isinstance(items, list):
                for x in items[:50]:
                    add_cand(x.get("url") if isinstance(x, dict) else x)

    hist_sources = (history_data or {}).get("sources") if isinstance(history_data, dict) else {}
    if not isinstance(hist_sources, dict):
        hist_sources = {}
    db_scores = store.get_url_score_map() if store is not None else {}

    def seed_priority_key(u: str) -> Tuple[int, float]:
        is_default = 1 if u in DEFAULT_SEED_DOMAINS_AND_FEEDS else 0
        rec = hist_sources.get(u) if isinstance(hist_sources.get(u), dict) else {}
        hist_score = float(rec.get("trust_score", 50.0))
        db_score = float(db_scores.get(u, 50.0))
        return (is_default, max(hist_score, db_score))

    ranked = sorted(candidates, key=seed_priority_key, reverse=True)
    return ranked[:MAX_DISCOVERY_SEEDS]


def _extract_candidates_from_text(
    txt: str,
    base_url: str,
    seed_host: str,
) -> Tuple[List[str], List[str], List[str]]:
    """
    Extracts:
      - stream_candidates: playlists (.m3u/.m3u8/.json/.txt), streams, API endpoints
      - subpages: same-host OTT/live subpages
      - external_domains: newly discovered IPTV-related domains for recursive expansion
    """
    stream_candidates: List[str] = []
    subpages: List[str] = []
    external_domains: List[str] = []
    seen_c: Set[str] = set()
    seen_s: Set[str] = set()
    seen_d: Set[str] = set()

    def register_external_domain(u: str) -> None:
        pu = safe_urlparse(u)
        if not pu or not pu.hostname:
            return
        h = pu.hostname.lower()
        if h != seed_host and is_iptv_related_domain(h):
            root = f"{pu.scheme}://{pu.netloc}"
            if root not in seen_d:
                seen_d.add(root)
                external_domains.append(root)

    def add_c(u: str) -> None:
        cleaned = clean_url(u, base_url)
        if cleaned and not is_excluded_url(cleaned) and cleaned not in seen_c:
            seen_c.add(cleaned)
            stream_candidates.append(cleaned)
            register_external_domain(cleaned)

    def add_s(u: str) -> None:
        cleaned = clean_url(u, base_url)
        if not cleaned or is_excluded_url(cleaned) or cleaned in seen_s:
            return
        parsed_u = safe_urlparse(cleaned)
        u_host = (parsed_u.hostname or "").lower() if parsed_u else ""
        if seed_host and u_host == seed_host:
            seen_s.add(cleaned)
            subpages.append(cleaned)
        else:
            register_external_domain(cleaned)

    # Playlist Index Scanner: plain-text lists (.txt / .m3u / .m3u8 / .json)
    for line in txt.splitlines():
        s = line.strip()
        if s and not s.startswith("#") and not _has_control_or_binary_chars(s):
            u = clean_url(s, base_url)
            if u and (any(hint in u.lower() for hint in STREAM_PATH_HINTS) or is_playlist_index_url(u)):
                add_c(u)

    for match in URL_RE.findall(txt):
        u = clean_url(match, base_url)
        if not u:
            continue
        low_u = u.lower()
        parsed_u = safe_urlparse(u)
        u_host = (parsed_u.hostname or "").lower() if parsed_u else ""
        if any(hint in low_u for hint in STREAM_PATH_HINTS) or is_playlist_index_url(u):
            add_c(u)
        elif seed_host and u_host == seed_host and any(h in low_u for h in OTT_SUBPAGE_HINTS):
            add_s(u)
        else:
            register_external_domain(u)

    for esc_match in ESCAPED_URL_RE.findall(txt):
        u = clean_url(esc_match, base_url)
        if u and (any(hint in u.lower() for hint in STREAM_PATH_HINTS) or is_playlist_index_url(u)):
            add_c(u)

    for attr_match in HREF_SRC_RE.findall(txt):
        u = clean_url(attr_match, base_url)
        if not u:
            continue
        low_u = u.lower()
        if any(hint in low_u for hint in STREAM_PATH_HINTS) or is_playlist_index_url(u):
            add_c(u)
        elif any(h in low_u for h in OTT_SUBPAGE_HINTS):
            add_s(u)

    for rel_api in API_PATH_RE.findall(txt):
        u = clean_url(rel_api, base_url)
        if u:
            add_c(u)

    for b64_u in _decode_hidden_base64_urls(txt, base_url):
        if any(hint in b64_u.lower() for hint in STREAM_PATH_HINTS) or is_playlist_index_url(b64_u):
            add_c(b64_u)

    return stream_candidates, subpages, external_domains


def scrape_ott_portal_or_feed(seed_url: str) -> Tuple[List[str], List[str], List[str], bool]:
    """
    Crawls an OTT portal, playlist index (.m3u/.m3u8/.json/.txt), or GitHub raw file.
    Returns (found_urls, api_routes, external_domains, fetch_ok).
    """
    found: List[str] = []
    api_routes: List[str] = []
    ext_domains: List[str] = []
    seen: Set[str] = set()
    seen_doms: Set[str] = set()

    def add_found(u: str) -> None:
        cleaned = clean_url(u, seed_url)
        if cleaned and not is_excluded_url(cleaned) and cleaned not in seen:
            seen.add(cleaned)
            found.append(cleaned)
            if any(k in cleaned.lower() for k in ("/api/", ".json", "/v1/", "/v2/", "/v3/")):
                api_routes.append(cleaned)

    def add_doms(doms: Iterable[str]) -> None:
        for d in doms:
            cd = clean_url(d)
            if cd and not is_excluded_url(cd) and cd not in seen_doms:
                seen_doms.add(cd)
                ext_domains.append(cd)

    add_found(seed_url)

    st, hdrs, data, final_url = http_get_sample(seed_url, max_bytes=900_000, timeout=HTTP_TIMEOUT)
    if st not in (200, 206) or not data:
        return found, api_routes, ext_domains, False

    base = clean_url(final_url or seed_url) or seed_url
    add_found(base)
    ctype = hdrs.get("content-type", "").lower()
    txt = data.decode("utf-8", errors="ignore")
    parsed_base = safe_urlparse(base)
    seed_host = (parsed_base.hostname or "").lower() if parsed_base else ""

    cands, subpages, doms1 = _extract_candidates_from_text(txt, base, seed_host)
    for c in cands:
        add_found(c)
    add_doms(doms1)

    if parsed_base and ("html" in ctype or "<html" in txt[:1024].lower()):
        for sub in subpages[:MAX_SUBPAGES_PER_DOMAIN]:
            st2, _, data2, final2 = http_get_sample(
                sub,
                max_bytes=655360,
                timeout=min(HTTP_TIMEOUT, 6.0),
                extra_headers={"Referer": base},
            )
            if st2 in (200, 206) and data2:
                txt2 = data2.decode("utf-8", errors="ignore")
                cands2, _, doms2 = _extract_candidates_from_text(txt2, final2 or sub, seed_host)
                for c2 in cands2:
                    add_found(c2)
                add_doms(doms2)

        if parsed_base.scheme in ("http", "https") and parsed_base.netloc and parsed_base.path in ("", "/"):
            root = f"{parsed_base.scheme}://{parsed_base.netloc}"
            for hp in COMMON_HIDDEN_PROBE_PATHS[:MAX_HIDDEN_PATH_PROBES_PER_HOST]:
                probe_u = f"{root}{hp}"
                st3, _, data3, final3 = http_get_sample(
                    probe_u,
                    max_bytes=524288,
                    timeout=min(HTTP_TIMEOUT, 5.0),
                    extra_headers={"Referer": base},
                )
                if st3 in (200, 206) and data3:
                    add_found(final3 or probe_u)
                    txt3 = data3.decode("utf-8", errors="ignore")
                    cands3, _, doms3 = _extract_candidates_from_text(txt3, final3 or probe_u, seed_host)
                    for c3 in cands3:
                        add_found(c3)
                    add_doms(doms3)

    return found, api_routes, ext_domains, True


def is_low_quota_mode() -> bool:
    if DISCOVERY_INTENSITY == "low":
        return True
    val = str(os.getenv("GH_API_LOW_QUOTA", "") or "").strip().lower()
    return val in ("1", "true", "yes", "on")


def mine_open_source_scraper_patterns(
    existing_patterns: Optional[Dict[str, Any]] = None,
    store: Optional[DiscoveryLearningStore] = None,
) -> Dict[str, Any]:
    prev = existing_patterns if isinstance(existing_patterns, dict) else {}
    domains: Set[str] = set(prev.get("discovered_domains") or [])
    endpoints: Set[str] = set(prev.get("discovered_endpoints") or [])
    repo_sources: Set[str] = set(prev.get("mined_repos") or [])

    low_quota = is_low_quota_mode()
    if low_quota:
        log("Low-quota / low-intensity mode active: throttling GitHub Search queries and repo file probes.")

    queries = GITHUB_SCRAPER_QUERIES[:2] if low_quota else (
        GITHUB_SCRAPER_QUERIES[:4] if DISCOVERY_INTENSITY == "medium" else GITHUB_SCRAPER_QUERIES
    )
    per_page = 5 if low_quota else 10
    repo_limit = 3 if low_quota else (6 if DISCOVERY_INTENSITY == "medium" else 10)
    file_limit = 6 if low_quota else len(GITHUB_REPO_FILES)

    gh_headers = {"Accept": "application/vnd.github+json"}
    if GH_TOKEN:
        gh_headers["Authorization"] = f"Bearer {GH_TOKEN}"

    for q in queries:
        api_u = (
            "https://api.github.com/search/repositories"
            f"?q={urllib.parse.quote(q)}&sort=updated&order=desc&per_page={per_page}"
        )
        st, _, data, _ = http_get_sample(api_u, max_bytes=0, timeout=8.0, extra_headers=gh_headers)
        if st != 200 or not data:
            continue

        res = parse_json_lenient(data.decode("utf-8", errors="ignore"))
        if not isinstance(res, dict):
            continue

        for repo in (res.get("items") or [])[:repo_limit]:
            if not isinstance(repo, dict):
                continue
            full_name = str(repo.get("full_name") or "").strip()
            default_branch = str(repo.get("default_branch") or "main").strip()
            if not full_name:
                continue
            repo_sources.add(full_name)

            # Also inspect GitHub repository git tree API when quota allows
            tree_files: List[str] = list(GITHUB_REPO_FILES[:file_limit])
            if not low_quota:
                tree_u = f"https://api.github.com/repos/{full_name}/git/trees/{urllib.parse.quote(default_branch)}?recursive=1"
                st_t, _, data_t, _ = http_get_sample(tree_u, max_bytes=524288, timeout=6.0, extra_headers=gh_headers)
                if st_t == 200 and data_t:
                    tree_obj = parse_json_lenient(data_t.decode("utf-8", errors="ignore"))
                    if isinstance(tree_obj, dict):
                        for node in (tree_obj.get("tree") or [])[:120]:
                            if isinstance(node, dict) and node.get("type") == "blob":
                                p_str = str(node.get("path") or "").strip()
                                if p_str.lower().endswith((".m3u", ".m3u8", ".json", ".txt", ".py")) and p_str not in tree_files:
                                    tree_files.append(p_str)
                                    if len(tree_files) >= file_limit + 12:
                                        break

            for rel_file in tree_files:
                raw_u = f"https://raw.githubusercontent.com/{full_name}/{default_branch}/{rel_file}"
                st_f, _, data_f, _ = http_get_sample(raw_u, max_bytes=262144, timeout=5.0)
                if st_f == 200 and data_f:
                    txt_f = data_f.decode("utf-8", errors="ignore")
                    if rel_file.endswith((".m3u", ".m3u8")) and "#extm3u" in txt_f.lower():
                        endpoints.add(raw_u)
                        if store:
                            store.record_source(raw_u, kind="playlist", method="github_repo_scanner", success=True)
                    elif rel_file.endswith((".json", ".txt")):
                        endpoints.add(raw_u)
                        if store:
                            store.record_source(raw_u, kind="index", method="github_repo_scanner", success=True)

                    for m_u in URL_RE.findall(txt_f):
                        cleaned = clean_url(m_u)
                        if cleaned and not is_excluded_url(cleaned):
                            parsed = safe_urlparse(cleaned)
                            if parsed and parsed.scheme in ("http", "https") and parsed.netloc:
                                if any(h in cleaned.lower() for h in STREAM_PATH_HINTS):
                                    endpoints.add(cleaned)
                                elif is_iptv_related_domain(parsed.hostname or ""):
                                    dom_root = f"{parsed.scheme}://{parsed.netloc}"
                                    domains.add(dom_root)
                                    if store:
                                        store.record_domain(dom_root, parent_domain=full_name)
                    for esc_u in ESCAPED_URL_RE.findall(txt_f):
                        cleaned_e = clean_url(esc_u)
                        if cleaned_e and not is_excluded_url(cleaned_e) and any(h in cleaned_e.lower() for h in STREAM_PATH_HINTS):
                            endpoints.add(cleaned_e)

    mined = {
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "mined_repos": sorted(repo_sources)[:250],
        "discovered_domains": sorted(domains)[:300],
        "discovered_endpoints": sorted(endpoints)[:600],
    }
    atomic_write_json(MINED_PATTERNS_JSON, mined, compact=True)
    return mined


def classify_discovery_url(url: str, sample_bytes: bytes = b"", headers: Optional[Dict[str, str]] = None) -> str:
    cleaned = (url or "").strip()
    parsed = safe_urlparse(cleaned)
    path_low = parsed.path.lower() if parsed else ""
    ctype = (headers or {}).get("content-type", "").lower()
    txt = sample_bytes.decode("utf-8", errors="ignore") if sample_bytes else ""
    low_txt = txt.lstrip().lower()

    if (
        path_low.endswith((".json", ".api"))
        or "/api/" in path_low
        or "application/json" in ctype
        or low_txt.startswith(("{", "["))
    ):
        if low_txt.startswith(("{", "[")) and parse_json_lenient(txt) is not None:
            return "json_api_streams"
        if path_low.endswith((".json", ".api")) or "/api/" in path_low or "application/json" in ctype:
            return "json_api_streams"

    has_extinf = "#extinf" in low_txt
    has_extm3u = "#extm3u" in low_txt
    has_ext_x_stream = "#ext-x-stream-inf" in low_txt
    has_ext_x_target = "#ext-x-targetduration" in low_txt

    if path_low.endswith((".m3u", ".m3u8")):
        if has_extinf or (has_extm3u and not has_ext_x_stream and not has_ext_x_target and txt.count("http") > 2):
            return "playlists"
        if has_extm3u:
            return "direct_streams"
        return "playlists"

    if path_low.endswith(".txt") and ("#extm3u" in low_txt or "#extinf" in low_txt or txt.count("http") >= 2):
        return "playlists"

    if path_low.endswith((".ts", ".mpd", ".m4s", ".aac", ".mp3")) or (
        sample_bytes
        and (
            sample_bytes[0] == 0x47
            or (len(sample_bytes) >= 8 and sample_bytes[4:8] in (b"ftyp", b"moof", b"mdat"))
            or "<mpd" in low_txt
            or has_extm3u
        )
    ):
        return "direct_streams"

    return "playlists"


def build_typed_discovery_buckets(
    candidate_urls: Iterable[str],
    existing_buckets: Optional[Dict[str, List[str]]] = None,
    probe_samples: bool = True,
    store: Optional[DiscoveryLearningStore] = None,
) -> Dict[str, List[str]]:
    buckets: Dict[str, List[str]] = {
        "playlists": [],
        "direct_streams": [],
        "json_api_streams": [],
    }
    bucket_seen: Dict[str, Set[str]] = {k: set() for k in buckets}

    if isinstance(existing_buckets, dict):
        for k in ("playlists", "direct_streams", "json_api_streams"):
            for raw_old in (existing_buckets.get(k) or []):
                u_old = clean_url(str(raw_old or ""))
                if u_old and not is_excluded_url(u_old) and u_old not in bucket_seen[k]:
                    bucket_seen[k].add(u_old)
                    buckets[k].append(u_old)

    unique_urls: List[str] = []
    seen: Set[str] = set()
    for raw in (candidate_urls or []):
        u = clean_url(str(raw or ""))
        if not u or is_excluded_url(u):
            continue
        if u not in seen:
            seen.add(u)
            unique_urls.append(u)

    samples: Dict[str, Tuple[bytes, Dict[str, str], str]] = {}
    if probe_samples and unique_urls:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            fmap = {pool.submit(http_get_sample, u, 131072, HTTP_TIMEOUT): u for u in unique_urls[:350]}
            for fut in as_completed(fmap):
                u = fmap[fut]
                try:
                    st, hdrs, data, final_u = fut.result()
                    if st in (200, 206):
                        samples[u] = (data, hdrs, final_u)
                    elif store is not None and st >= 400:
                        store.record_source(u, kind="candidate", method="bucket_probe", success=False)
                except Exception:
                    pass

    for u in unique_urls:
        data, hdrs, final_u = samples.get(u, (b"", {}, u))
        kind = classify_discovery_url(final_u or u, sample_bytes=data, headers=hdrs)
        target_u = clean_url(final_u or u)
        if target_u and target_u not in bucket_seen[kind]:
            bucket_seen[kind].add(target_u)
            buckets[kind].append(target_u)
            if store is not None and u in samples:
                store.record_source(target_u, kind=kind, method="bucket_probe", success=True)

    return buckets


GENERIC_STREAM_TOKENS = {
    "index", "playlist", "master", "live", "stream", "chunklist",
    "output", "video", "audio", "hls", "dash", "manifest", "channel", "channels",
}


def _infer_channel_name_from_url(url: str, fallback_prefix: str = "Channel") -> str:
    parsed = safe_urlparse(url)
    if parsed and parsed.query:
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)
        for qk in ("channel", "ch", "name", "title", "stream", "id", "slug"):
            vals = qs.get(qk)
            if vals and vals[0]:
                q_clean = re.sub(r"[_-]+", " ", str(vals[0])).strip()
                if q_clean and q_clean.lower() not in GENERIC_STREAM_TOKENS and not q_clean.isdigit() and len(q_clean) <= 50:
                    return q_clean.title()
    parts = [p for p in (parsed.path or "").split("/") if p] if parsed else []
    for seg in reversed(parts):
        stem = Path(seg).stem
        cleaned = re.sub(r"[_-]+", " ", stem).strip()
        cleaned = re.sub(r"^(?:mono|low|med|mid|high|hd|fhd|sd|1080p|720p|480p|360p|240p)\b", "", cleaned, flags=re.I).strip()
        if cleaned and cleaned.lower() not in GENERIC_STREAM_TOKENS and not cleaned.isdigit():
            return cleaned.title()
    host_parts = ((parsed.hostname or fallback_prefix) if parsed else fallback_prefix).split(".")
    host_label = host_parts[0] if host_parts else fallback_prefix
    return f"{fallback_prefix} ({host_label})"


def _extract_name_from_extinf(extinf_line: str, stream_url: str) -> str:
    fallback = _infer_channel_name_from_url(stream_url, "Playlist")
    if not extinf_line:
        return fallback
    comma_name = ""
    if "," in extinf_line:
        comma_name = html.unescape(extinf_line.rsplit(",", 1)[1]).strip()
    m_tvg = re.search(r'tvg-name=(?:"([^"]*)"|\'([^\']*)\')', extinf_line, re.I)
    tvg_name = ""
    if m_tvg:
        tvg_name = html.unescape((m_tvg.group(1) if m_tvg.group(1) is not None else m_tvg.group(2) or "")).strip()
    if comma_name and comma_name.lower() not in GENERIC_STREAM_TOKENS:
        return comma_name
    if tvg_name and tvg_name.lower() not in GENERIC_STREAM_TOKENS:
        return tvg_name
    return comma_name or tvg_name or fallback


def parse_playlist_feed_to_entries(feed_url: str, default_group: str = "Bangla") -> List[Dict[str, str]]:
    status, _, data, final_url = http_get_sample(feed_url, max_bytes=2_000_000, timeout=HTTP_TIMEOUT)
    if status not in (200, 206) or not data:
        return []
    txt = data.decode("utf-8", errors="ignore")
    entries: List[Dict[str, str]] = []
    pending_extinf = ""
    pending_group = default_group
    for raw_line in txt.splitlines():
        line = raw_line.strip()
        if not line or line.upper().startswith("#EXTM3U"):
            continue
        if line.upper().startswith("#EXTINF"):
            pending_extinf = line
            pending_group = default_group
            m_grp = re.search(r'group-title=(?:"([^"]*)"|\'([^\']*)\')', line, re.I)
            if m_grp:
                g_val = html.unescape((m_grp.group(1) if m_grp.group(1) is not None else m_grp.group(2) or "")).strip()
                if g_val:
                    pending_group = g_val
            continue
        if line.startswith("#"):
            continue
        stream_u = clean_url(line, final_url or feed_url)
        if stream_u:
            name = _extract_name_from_extinf(pending_extinf, stream_u)
            entries.append({
                "name": name,
                "group": pending_group or default_group,
                "url": stream_u,
                "source_type": "playlist",
                "source_url": feed_url,
            })
            pending_extinf = ""
            pending_group = default_group
    return entries


def convert_direct_stream_to_entry(stream_url: str, default_group: str = "Direct TS") -> Dict[str, str]:
    cleaned = clean_url(stream_url)
    name = _infer_channel_name_from_url(cleaned, "Direct Stream")
    return {
        "name": name,
        "group": default_group,
        "url": cleaned,
        "source_type": "direct_stream",
        "source_url": cleaned,
    }


def _extract_streams_from_json_obj(
    obj: Any,
    base_url: str,
    out: List[Tuple[str, str, str]],
    inherited_group: str = "JSON API",
) -> None:
    if isinstance(obj, list):
        for item in obj:
            _extract_streams_from_json_obj(item, base_url, out, inherited_group=inherited_group)
    elif isinstance(obj, dict):
        own_name = str(
            obj.get("name")
            or obj.get("title")
            or obj.get("tvg_name")
            or obj.get("channel_name")
            or ""
        ).strip()
        own_group = str(
            obj.get("group")
            or obj.get("category")
            or obj.get("group_title")
            or inherited_group
            or "JSON API"
        ).strip()
        stream_keys = ("url", "stream_url", "m3u8", "hls", "mpd", "ts", "link", "play_url", "hls_url", "manifest")
        for key in stream_keys:
            val = obj.get(key)
            if isinstance(val, str):
                u = clean_url(val, base_url)
                if u:
                    ch_name = own_name or _infer_channel_name_from_url(u, "API Stream")
                    out.append((ch_name, own_group, u))
        for key, val in obj.items():
            if key in stream_keys:
                continue
            if isinstance(val, (dict, list)):
                _extract_streams_from_json_obj(val, base_url, out, inherited_group=own_group)


def parse_json_api_to_entries(api_url: str, default_group: str = "JSON API") -> List[Dict[str, str]]:
    status, _, data, final_url = http_get_sample(api_url, max_bytes=2_000_000, timeout=HTTP_TIMEOUT)
    if status not in (200, 206) or not data:
        return []
    txt = data.decode("utf-8", errors="ignore")
    extracted: List[Tuple[str, str, str]] = []
    parsed = parse_json_lenient(txt)
    if parsed is not None:
        _extract_streams_from_json_obj(parsed, final_url or api_url, extracted)
    else:
        for m in URL_RE.findall(txt):
            u = clean_url(m, final_url or api_url)
            if u and any(ext in u.lower() for ext in (".m3u8", ".mpd", ".ts")):
                extracted.append((_infer_channel_name_from_url(u, "API Stream"), default_group, u))

    entries: List[Dict[str, str]] = []
    seen: Set[str] = set()
    for name, grp, u in extracted:
        if u not in seen:
            seen.add(u)
            entries.append({
                "name": name,
                "group": grp or default_group,
                "url": u,
                "source_type": "json_api_stream",
                "source_url": api_url,
            })
    return entries


def render_imported_m3u(entries: Iterable[Dict[str, str]]) -> str:
    lines: List[str] = ['#EXTM3U url-tvg="" x-tvg-url=""']
    seen: Set[str] = set()
    for item in (entries or []):
        if not isinstance(item, dict):
            continue
        u = str(item.get("url") or "").strip()
        if not u or u in seen:
            continue
        seen.add(u)
        name = str(item.get("name") or "Live TV").strip()
        grp = str(item.get("group") or "General").strip()
        lines.append(f'#EXTINF:-1 group-title="{grp}",{name}')
        lines.append(u)
    return "\n".join(lines) + "\n"


def import_typed_discovery_into_main(
    discovery_payload: Dict[str, Any],
    out_m3u_path: Path = IMPORTED_PLAYLIST_M3U,
    store: Optional[DiscoveryLearningStore] = None,
) -> Dict[str, Any]:
    playlists = [str(u).strip() for u in (discovery_payload.get("playlists") or []) if str(u).strip()]
    direct_streams = [str(u).strip() for u in (discovery_payload.get("direct_streams") or []) if str(u).strip()]
    json_api_streams = [str(u).strip() for u in (discovery_payload.get("json_api_streams") or []) if str(u).strip()]

    imported_entries: List[Dict[str, str]] = []
    from_playlists_cnt = 0
    from_direct_cnt = 0
    from_json_cnt = 0

    for p_url in playlists[:85]:
        p_entries = parse_playlist_feed_to_entries(p_url, default_group="Playlist")
        imported_entries.extend(p_entries)
        from_playlists_cnt += len(p_entries)
        if store is not None:
            store.record_source(
                p_url,
                kind="playlists",
                method="playlist_importer",
                yield_delta=len(p_entries),
                success=len(p_entries) > 0,
            )

    for d_url in direct_streams:
        d_entry = convert_direct_stream_to_entry(d_url, default_group="Direct TS")
        imported_entries.append(d_entry)
        from_direct_cnt += 1

    for j_url in json_api_streams[:85]:
        j_entries = parse_json_api_to_entries(j_url, default_group="JSON API")
        imported_entries.extend(j_entries)
        from_json_cnt += len(j_entries)
        if store is not None:
            store.record_source(
                j_url,
                kind="json_api_streams",
                method="json_importer",
                yield_delta=len(j_entries),
                success=len(j_entries) > 0,
            )

    m3u_text = render_imported_m3u(imported_entries)
    atomic_write_text(out_m3u_path, m3u_text)

    summary = {
        "updated_at": int(time.time()),
        "out_m3u": str(out_m3u_path),
        "total_entries": len(imported_entries),
        "from_playlists": from_playlists_cnt,
        "from_direct_streams": from_direct_cnt,
        "from_json_api_streams": from_json_cnt,
        "entries": imported_entries,
    }
    log(
        f"[TypedImporter] Total M3U entries: {len(imported_entries)} "
        f"(playlists={from_playlists_cnt}, direct_streams={from_direct_cnt}, json_api_streams={from_json_cnt})"
    )
    return summary


README_STATS_START = "<!-- DISCOVERY_STATS_START -->"
README_STATS_END = "<!-- DISCOVERY_STATS_END -->"


def _count_m3u_entries(m3u_path: Path) -> int:
    try:
        if not m3u_path.exists():
            return 0
        lines = m3u_path.read_text(encoding="utf-8", errors="ignore").splitlines()
        return sum(1 for line in lines if line.strip().upper().startswith("#EXTINF"))
    except Exception:
        return 0


def update_readme_stats(
    readme_path: Path = Path("README.md"),
    discovered_json_path: Path = DISCOVERED_SOURCES_JSON,
    imported_m3u_path: Path = IMPORTED_PLAYLIST_M3U,
) -> bool:
    data = load_json_dict(discovered_json_path)
    updated_at = str(data.get("updated_at") or "Unknown").strip()
    seeds_scraped = int(data.get("seeds_scraped") or 0)
    candidates_found = int(data.get("candidates_found") or 0)
    playlists_cnt = len(data.get("playlists") or [])
    direct_cnt = len(data.get("direct_streams") or [])
    json_api_cnt = len(data.get("json_api_streams") or [])
    api_routes_cnt = len(data.get("discovered_api_routes") or [])
    domains_cnt = len(data.get("discovered_domains") or [])
    m3u_entries_cnt = _count_m3u_entries(imported_m3u_path)

    nl = chr(10)
    block_lines = [
        README_STATS_START,
        "### Discovery Status & Channel Summary",
        f"- **Last Updated (UTC):** {updated_at}",
        f"- **Discovery Intensity:** {DISCOVERY_INTENSITY} (Max Recursion Depth: {MAX_RECURSION_DEPTH})",
        f"- **Seeds & Recursive Nodes Scraped:** {seeds_scraped}",
        f"- **Candidates Found:** {candidates_found}",
        f"- **Discovered IPTV Domains:** {domains_cnt}",
        f"- **Playlists Discovered:** {playlists_cnt}",
        f"- **Direct Streams:** {direct_cnt}",
        f"- **JSON API Streams:** {json_api_cnt}",
        f"- **API Routes:** {api_routes_cnt}",
        f"- **Imported M3U Entries (`discovered_imported.m3u`):** {m3u_entries_cnt}",
        README_STATS_END,
    ]
    stats_block = nl.join(block_lines)

    if readme_path.exists():
        existing_text = readme_path.read_text(encoding="utf-8", errors="ignore")
    else:
        existing_text = "# IPTV Discovery & Playlist Automation" + nl + nl

    pattern = re.compile(rf"{re.escape(README_STATS_START)}.*?{re.escape(README_STATS_END)}", re.DOTALL)
    if pattern.search(existing_text):
        new_text = pattern.sub(stats_block, existing_text, count=1)
    else:
        sep = (nl + nl) if existing_text and not existing_text.endswith(nl) else (nl if existing_text else "")
        new_text = f"{existing_text}{sep}{stats_block}" + nl

    if new_text == existing_text and readme_path.exists():
        return False

    atomic_write_text(readme_path, new_text)
    return True


def run_discovery() -> Dict[str, Any]:
    store = DiscoveryLearningStore(DISCOVERY_DB_PATH)
    try:
        existing = load_json_dict(DISCOVERED_SOURCES_JSON)
        prev_mined = load_json_dict(MINED_PATTERNS_JSON)
        history_data = load_json_dict(SOURCE_HISTORY_JSON)

        # 1. GitHub Repository Scanner
        mined = mine_open_source_scraper_patterns(prev_mined, store=store)

        # 2. Search Engine Discovery
        search_urls, search_domains = discover_via_search_engines(store=store)

        # 3. Collect & prioritize seeds from defaults, mined patterns, history, and SQLite learning DB
        seeds = collect_seed_targets(existing, mined, history_data, store=store)
        seed_set = set(seeds)
        for su in search_urls + search_domains:
            cu = clean_url(su)
            if cu and not is_excluded_url(cu) and cu not in seed_set:
                seed_set.add(cu)
                seeds.append(cu)

        if is_low_quota_mode():
            seeds = seeds[: min(len(seeds), 65)]

        log(
            f"Starting Recursive Discovery (intensity={DISCOVERY_INTENSITY}, max_depth={MAX_RECURSION_DEPTH}, "
            f"initial_seeds={len(seeds)})..."
        )

        discovered_pool: List[str] = []
        discovered_api_routes: List[str] = [
            u for u in (existing.get("discovered_api_routes") or []) if isinstance(u, str) and safe_urlparse(u)
        ]
        discovered_domains: Set[str] = set(mined.get("discovered_domains") or [])
        for d_old in (existing.get("discovered_domains") or []):
            cd = clean_url(str(d_old or ""))
            if cd:
                discovered_domains.add(cd)

        seen_pool: Set[str] = set()
        seen_apis: Set[str] = set(discovered_api_routes)
        crawled_nodes: Set[str] = set()

        def add_pool(u: str, parent_u: str = "", depth: int = 0, method: str = "recursive_crawler") -> None:
            cleaned = clean_url(u)
            if cleaned and not is_excluded_url(cleaned) and cleaned not in seen_pool:
                seen_pool.add(cleaned)
                discovered_pool.append(cleaned)
                store.record_source(cleaned, kind="candidate", parent_url=parent_u, depth=depth, method=method)

        for s in seeds:
            add_pool(s, parent_u="seed_root", depth=0, method="seed")

        # 4. Multi-Wave Recursive Deep Source Crawler & Source Expansion
        frontier: List[str] = list(seeds)
        total_nodes_crawled = 0

        for depth in range(MAX_RECURSION_DEPTH):
            batch = [u for u in frontier if u not in crawled_nodes]
            if depth > 0:
                batch = batch[:MAX_RECURSIVE_NODES_PER_WAVE]
            if not batch:
                break

            log(f"Recursion Wave {depth + 1}/{MAX_RECURSION_DEPTH}: crawling {len(batch)} nodes...")
            next_frontier: List[str] = []
            seen_next: Set[str] = set()

            with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
                fmap = {pool.submit(scrape_ott_portal_or_feed, node_u): node_u for node_u in batch}
                for fut in as_completed(fmap):
                    node_u = fmap[fut]
                    crawled_nodes.add(node_u)
                    total_nodes_crawled += 1
                    node_parsed = safe_urlparse(node_u)
                    node_dom = (node_parsed.hostname or "").lower() if node_parsed else ""

                    try:
                        cands, apis, ext_doms, fetch_ok = fut.result()
                        store.record_source(
                            node_u,
                            kind="crawled_node",
                            depth=depth,
                            method="recursive_crawler",
                            yield_delta=len(cands),
                            success=fetch_ok,
                        )
                        if node_dom and fetch_ok:
                            store.record_domain(node_u, playlist_yield=len(cands))

                        for cand in cands:
                            is_new = cand not in seen_pool
                            add_pool(cand, parent_u=node_u, depth=depth + 1, method="source_expansion")
                            # Expand newly discovered playlist indexes or IPTV pages in the next wave
                            if is_new and cand not in crawled_nodes and cand not in seen_next:
                                if is_playlist_index_url(cand) or any(h in cand.lower() for h in OTT_SUBPAGE_HINTS):
                                    seen_next.add(cand)
                                    next_frontier.append(cand)

                        for ap in apis:
                            cleaned_ap = clean_url(ap)
                            if cleaned_ap and cleaned_ap not in seen_apis:
                                seen_apis.add(cleaned_ap)
                                discovered_api_routes.append(cleaned_ap)

                        # Domain Discovery & Source Expansion to newly found IPTV domains
                        for dom_root in ext_doms:
                            c_dom = clean_url(dom_root)
                            if c_dom and not is_excluded_url(c_dom):
                                discovered_domains.add(c_dom)
                                store.record_domain(c_dom, parent_domain=node_dom)
                                if c_dom not in crawled_nodes and c_dom not in seen_next:
                                    seen_next.add(c_dom)
                                    next_frontier.append(c_dom)
                    except Exception as exc:
                        log(f"Wave {depth + 1} crawl error ({node_u}): {exc}")

            frontier = next_frontier

        # 5. Classify & Probe Discovered Pool into Typed Buckets
        buckets = build_typed_discovery_buckets(
            discovered_pool,
            existing_buckets=existing,
            probe_samples=True,
            store=store,
        )

        db_summary = store.stats()
        payload = {
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
            "discovery_intensity": DISCOVERY_INTENSITY,
            "recursion_depth": MAX_RECURSION_DEPTH,
            "seeds_scraped": total_nodes_crawled,
            "candidates_found": len(discovered_pool),
            "discovered_domains": sorted(discovered_domains)[:350],
            "discovered_api_routes": discovered_api_routes[:400],
            "playlists": buckets["playlists"],
            "direct_streams": buckets["direct_streams"],
            "json_api_streams": buckets["json_api_streams"],
            "all_bot_playlists": buckets["playlists"],
            "all_upstream_sources": buckets["direct_streams"] + buckets["json_api_streams"],
            "learning_db_stats": db_summary,
        }
        atomic_write_json(DISCOVERED_SOURCES_JSON, payload, compact=True)
        import_typed_discovery_into_main(payload, IMPORTED_PLAYLIST_M3U, store=store)
        try:
            update_readme_stats()
        except Exception as exc:
            log(f"README stats update error: {exc}")

        # Prune large JSON files to prevent bloat
        try:
            from auto_update import prune_large_json_files
            removed = prune_large_json_files()
            for fname, count in removed.items():
                log(f"Pruned {fname}: removed {count} entries")
        except Exception as exc:
            log(f"Pruning error: {exc}")

        log(
            f"Discovered -> playlists={len(buckets['playlists'])}, "
            f"direct_streams={len(buckets['direct_streams'])}, "
            f"json_api_streams={len(buckets['json_api_streams'])}, "
            f"domains={len(discovered_domains)}, "
            f"api_routes={len(discovered_api_routes)}, "
            f"db_stats={db_summary}"
        )
        return payload
    finally:
        store.close()


def main() -> int:
    run_discovery()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
