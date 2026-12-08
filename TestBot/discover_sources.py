"""
Zero-Rate-Limit Deep Multi-Platform IPTV Source & Intelligent Endpoint Discovery Engine
Features:
- PAT Authentication + ETag / If-None-Match Conditional Caching (stores lightweight ETag strings only)
- Header-Aware Sequential Request Queue with Secondary Rate-Limit Cool-Down on 403/429
- Deep Tree & Raw File Harvesting (zero rate limit on raw.githubusercontent.com)
- Crawls Priority Repos, Forks, Maintainer Sibling Repos, GitLab, Codeberg, Gists, Public APIs, Public Playlists & FAST TV Sources
- Intelligent Stream Endpoint Discovery: extracts .m3u8/.mpd endpoints across public sources, verifies live manifest & segment health, and maintains Discovery Database (discovered_channels.json + discovered_playlist.m3u)
- Preserves URL Query Parameters intact & queues unverified sources to validation_queue.json
"""
import json
import os
import random
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

socket.setdefaulttimeout(6)

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "").strip()
OUT_JSON = Path("discovered_sources.json")
VALIDATION_QUEUE_JSON = Path("validation_queue.json")
OUT_REPORT = Path("bot_report.txt")
HEALTH_JSON = Path("source_health.json")
SLEEPING_JSON = Path("sleeping_sources.json")
ETAG_CACHE_JSON = Path("etag_cache.json")

# Intelligent Channel Discovery Database & Output Files
DISCOVERY_DB_JSON = Path("discovered_channels.json")
DISCOVERED_M3U_FILE = Path("discovered_playlist.m3u")
DISCOVERY_SEED_TXT = Path("discovery_seed_sources.txt")

CANARY_BATCH_SIZE = 1200

# Intelligent Discovery Verification Settings
DISC_WORKERS = 55
DISC_FETCH_TIMEOUT = 8.0
DISC_VERIFY_TIMEOUT = 3.5
DISC_MAX_LATENCY_MS = 4000
DISC_MIN_KBPS = 15.0
DISC_MAX_FAIL_COUNT = 5
DISC_MAX_NEW_CHECKS = 600

BD_PRIORITY_REPOS = [
    "saeidrahmanbd/BDIX-IPTV",
    "abusaeeidx/Mrgify-BDIX-IPTV",
    "time2shine/Rokon-IPTV",
    "dhrubonai/Free-BD-IPTV",
    "Zaman-Topu/Ip-tv-Collection",
    "Shadmanislam/bdiptv",
    "sm-monirulislam/SM-IPTV",
    "bugsfreeweb/LiveTVCollector",
    "iptv-org/iptv",
    "Free-TV/IPTV",
    "amazeyourself/adaptive-streams",
]

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
GH_HEADERS = {
    "User-Agent": UA,
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2026-03-10",
}
if GITHUB_TOKEN:
    GH_HEADERS["Authorization"] = f"Bearer {GITHUB_TOKEN}"

BOT_SEARCH_QUERIES = [
    "iptv pushed:>2026-01-01",
    "m3u8 playlist pushed:>2026-01-01",
    "bdix tv",
    "bdix iptv",
    "bangla tv m3u8",
    "bangladesh iptv",
    "indian tv m3u8",
    "hindi tv m3u8",
    "kolkata tv m3u8",
    "english tv m3u8",
    "fancode m3u8",
    "sports iptv m3u8",
    "cartoon m3u8",
    "kids tv m3u8",
    "anime m3u8",
    "documentary m3u8",
    "samsungtvplus m3u8",
    "plutotv m3u8",
    "topic:iptv",
    "topic:m3u8",
    "topic:bangla-tv",
    "topic:indian-tv",
    "topic:cartoon",
    "topic:anime",
    "star jalsha m3u8",
    "zee bangla m3u8",
    "colors bangla m3u8",
    "sony aath m3u8",
    "bdix playlist m3u",
    "bangladesh live tv m3u8",
    "ekattor tv m3u8",
    "somoy tv m3u8",
    "jamuna tv m3u8",
    "deepto tv m3u8",
    "duronto tv m3u8",
    "b4u movies m3u8",
    "star gold m3u8",
    "iptv bangladesh",
    "mrgify bdix",
    "rokon iptv",
    "jagobd m3u8",
    "aynaott m3u8",
    "gpcdn m3u8",
    "bengali tv m3u8",
    "zee 24 ghanta m3u8",
    "news18 bangla m3u8",
    "sony sab m3u8",
    "star plus m3u8",
]

CODE_SIGNATURE_QUERIES = [
    '"cron:" "m3u" path:.github/workflows',
    '"schedule:" "m3u8" path:.github/workflows',
    '"EXTM3U" "requests" extension:py',
    '"EXTM3U" "urllib" extension:py',
    '"#EXTINF" "Somoy" extension:m3u',
    '"#EXTINF" "Jamuna" extension:m3u8',
    '"#EXTINF" "Star Jalsha" extension:m3u',
    '"#EXTINF" "Zee Bangla" extension:m3u8',
    '"#EXTINF" "Aaj Tak" extension:m3u',
    '"#EXTINF" "Cartoon Network" extension:m3u',
    '"#EXTINF" "Discovery" extension:m3u',
    '"aynaott" extension:py',
    '"jagobd" extension:py',
    '"gpcdn.net" extension:m3u',
    '"app24.jagobd.com.bd" extension:m3u',
    '"ncare.live" extension:m3u',
    '"tangotv.in" extension:m3u',
]

ALT_GIT_KEYWORDS = [
    "iptv", "m3u8", "m3u", "bdix", "bangla-tv", "bangladesh-tv", "live-tv",
    "star-jalsha", "somoy-tv", "indian-tv", "hindi-tv", "sports-tv", "fast-tv",
    "cartoon", "kids-tv", "anime", "documentary", "playlist", "bdix-m3u", "bdix-iptv"
]

WEB_DORK_QUERIES = [
    'site:pastebin.com "#EXTINF" "Somoy"',
    'site:pastebin.com "#EXTINF" "Jamuna"',
    'site:pastebin.com "#EXTINF" "Star Jalsha"',
    'site:pastebin.com "#EXTINF" "Zee Bangla"',
    'site:pastebin.com "#EXTINF" "Hindi"',
    'site:pastebin.com "#EXTINF" "Cartoon Network"',
    'site:pastebin.com "#EXTINF" "Discovery"',
    'site:pastebin.com "#EXTINF" "m3u8"',
    'site:rentry.co "#EXTINF" "m3u8"',
    'site:telegra.ph "#EXTINF" "m3u8"',
    'site:dpaste.org "#EXTINF" "m3u8"',
    'site:paste.ee "#EXTINF" "m3u8"',
    'site:bitbucket.org "#EXTINF" "m3u8"',
    'site:huggingface.co/datasets "m3u8" "iptv"',
    'site:gist.github.com "#EXTINF" "Bangla"',
    'site:gist.github.com "#EXTINF" "Hindi"',
    'site:gist.github.com "#EXTINF" "Cartoon"',
    'site:gist.github.com "#EXTINF" "m3u8"',
    '"#EXTINF:-1" "gpcdn.net"',
    '"#EXTINF:-1" "app24.jagobd.com.bd"',
    '"#EXTINF:-1" "workers.dev" "m3u8"',
    'intitle:"index of" "playlist.m3u"',
    'intitle:"index of" "tv.m3u8"',
    'site:pastebin.com "#EXTINF" "Jalsha"',
    'site:pastebin.com "#EXTINF" "BDIX"',
    'site:rentry.co "#EXTINF" "Bangla"',
    'site:gist.github.com "#EXTINF" "Jalsha"',
]

BUILTIN_DIRECT_FEEDS = [
    "https://i.mjh.nz/SamsungTVPlus/all.m3u8",
    "https://i.mjh.nz/PlutoTV/all.m3u8",
    "https://i.mjh.nz/Plex/all.m3u8",
    "https://i.mjh.nz/Roku/all.m3u8",
    "https://i.mjh.nz/Stirr/all.m3u8",
    "https://www.apsattv.com/lg.m3u",
    "https://www.apsattv.com/vizio.m3u",
    "https://www.apsattv.com/xumo.m3u",
    "https://www.apsattv.com/distrotv.m3u",
    "https://www.apsattv.com/localnow.m3u",
    "https://www.apsattv.com/tubi.m3u",
    "https://www.apsattv.com/redbox.m3u",
    "https://iptv-org.github.io/iptv/countries/bd.m3u",
    "https://iptv-org.github.io/iptv/countries/in.m3u",
    "https://iptv-org.github.io/iptv/countries/us.m3u",
    "https://iptv-org.github.io/iptv/countries/uk.m3u",
    "https://iptv-org.github.io/iptv/countries/ca.m3u",
    "https://iptv-org.github.io/iptv/countries/au.m3u",
    "https://iptv-org.github.io/iptv/countries/nz.m3u",
    "https://iptv-org.github.io/iptv/countries/sg.m3u",
    "https://iptv-org.github.io/iptv/categories/kids.m3u",
    "https://iptv-org.github.io/iptv/categories/animation.m3u",
    "https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8",
    "https://raw.githubusercontent.com/saeidrahmanbd/BDIX-IPTV/main/IPTV-Playlist.m3u",
    "https://raw.githubusercontent.com/saeidrahmanbd/BDIX-IPTV/main/International-Playlist.m3u",
    "https://raw.githubusercontent.com/abusaeeidx/Mrgify-BDIX-IPTV/main/playlist.m3u",
    "https://raw.githubusercontent.com/time2shine/Rokon-IPTV/main/playlist.m3u",
]

# Tagged Seed Sources for Intelligent Stream Endpoint Discovery (Public API, Public Playlist, FAST TV)
INTELLIGENT_ENDPOINT_SEEDS = [
    ("Public API", "https://iptv-org.github.io/api/streams.json"),
    ("Public Playlist", "https://iptv-org.github.io/iptv/countries/bd.m3u"),
    ("Public Playlist", "https://iptv-org.github.io/iptv/countries/in.m3u"),
    ("Public Playlist", "https://iptv-org.github.io/iptv/languages/ben.m3u"),
    ("Public Playlist", "https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8"),
    ("FAST TV", "https://i.mjh.nz/SamsungTVPlus/all.m3u8"),
    ("FAST TV", "https://i.mjh.nz/PlutoTV/all.m3u8"),
    ("FAST TV", "https://i.mjh.nz/Plex/all.m3u8"),
    ("FAST TV", "https://i.mjh.nz/Roku/all.m3u8"),
    ("FAST TV", "https://i.mjh.nz/Stirr/all.m3u8"),
    ("FAST TV", "https://www.apsattv.com/lg.m3u"),
    ("FAST TV", "https://www.apsattv.com/vizio.m3u"),
    ("FAST TV", "https://www.apsattv.com/xumo.m3u"),
    ("FAST TV", "https://www.apsattv.com/distrotv.m3u"),
    ("FAST TV", "https://www.apsattv.com/localnow.m3u"),
    ("FAST TV", "https://www.apsattv.com/tubi.m3u"),
    ("FAST TV", "https://www.apsattv.com/redbox.m3u"),
]

URL_RE = re.compile(r"https?://[a-zA-Z0-9.-]+(?:/[a-zA-Z0-9._~:/?#\[\]@!$&'()*+,;=-]*)?")
STREAM_ENDPOINT_RE = re.compile(
    r"https?://[^\s\"'<>\]\)\},;]+?\.(?:m3u8|mpd)(?:\?[^\s\"'<>\]\)\},;]*)?",
    re.I,
)
VOD_EXT_RE = re.compile(r"\.(mp4|mkv|avi|mov|wmv|flv|webm|m4v|mpg|mpeg|3gp|vob)(\?|$)", re.I)
AUDIO_EXT_RE = re.compile(r"\.(mp3|aac|ogg|oga|wav|flac|m4a|wma|opus|pls|asx)(\?|$)", re.I)

DISC_DEAD_HOSTS = set()
DISC_HOST_LOCK = threading.Lock()
DISC_HOST_FAILS = {}

IGNORE_DOMAINS = (
    "github.com", "gitlab.com", "codeberg.org", "duckduckgo.com",
    "shields.io", "google.com", "w3.org", "schemas.xmlsoap.org",
    "json-schema.org", "opensource.org", "creativecommons.org",
    "example.com", "localhost", "127.0.0.1", "api.github.com",
    "twitter.com", "x.com", "facebook.com", "youtube.com", "youtu.be",
    "t.me", "telegram.me", "discord.gg", "discord.com", "linkedin.com",
    "wikipedia.org", "stackoverflow.com", "reddit.com", "medium.com"
)

IGNORE_EXTENSIONS = (
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico", ".bmp", ".tiff",
    ".css", ".scss", ".less", ".woff", ".woff2", ".ttf", ".eot",
    ".mp4", ".mkv", ".avi", ".mp3", ".wav", ".ogg",
    ".zip", ".tar", ".gz", ".rar", ".7z", ".pdf", ".md", ".exe", ".apk"
)

CAPTURE_URL_HINTS = (
    "/api/", "api.", "/live", "live.", "/stream", "stream.", ".m3u", ".m3u8", ".mpd",
    "/cdn", "cdn.", "/portal", "portal.", "/play", "play.", "iptv",
    "mjh.nz", "apsattv.com", "gist.githubusercontent", "pastebin.com/raw",
    "rentry.co", "telegra.ph", "dpaste.org", "paste.ee", "huggingface.co",
    "bitbucket.org", "bdix", "bangla", "jagobd", "aynaott", "workers.dev",
    "pages.dev", "onrender.com", "vercel.app", "gpcdn.net", "ncare.live",
    "tangotv.in", "ottlive.co.in", "livebox.co.in", "sonarbanglatv.com",
    "amagi.tv", "akamaized.net", "cloudfront.net", "wurl.com", "pluto.tv", "samsungtv.plus"
)


def log(msg):
    print(msg, flush=True)


def load_json_safe(path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json_atomic(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(path)


def clean_discovered_url(raw_url):
    """Strip accidental trailing punctuation while strictly preserving query parameters (?...)."""
    if not raw_url:
        return ""
    return raw_url.strip().rstrip(".,;')]>")


def is_syntactically_valid_url(url, self_repo_prefix=""):
    if not url or not url.startswith(("http://", "https://")):
        return False
    if "@" in url.split("//", 1)[-1].split("/", 1)[0]:
        return False
    path_only = url.lower().split("?")[0].split("#")[0]
    if path_only.endswith(IGNORE_EXTENSIONS):
        return False
    if self_repo_prefix and self_repo_prefix in path_only:
        return False
    if any(d in path_only for d in IGNORE_DOMAINS):
        return False
    if url in BUILTIN_DIRECT_FEEDS:
        return True
    low_full = url.lower()
    if any(k in low_full for k in CAPTURE_URL_HINTS):
        return True
    return False


class GitHubAPIClient:
    """Sequential, ETag-cached, header-aware GitHub API client with secondary-limit protection."""

    def __init__(self, headers, etag_path):
        self.headers = dict(headers)
        self.etag_path = etag_path
        raw_cache = load_json_safe(etag_path, {})
        self.cache = {}
        if isinstance(raw_cache, dict):
            for k, v in raw_cache.items():
                if isinstance(v, str):
                    self.cache[k] = v
                elif isinstance(v, dict) and v.get("etag"):
                    self.cache[k] = v["etag"]
        self.search_paused_until = 0.0
        self.code_search_paused_until = 0.0
        self.core_paused_until = 0.0
        self.consecutive_core_403 = 0
        self.stats = {"304_hits": 0, "200_hits": 0, "rate_waits": 0}

    def save_cache(self):
        if len(self.cache) > 5000:
            keys = list(self.cache.keys())[-5000:]
            self.cache = {k: self.cache[k] for k in keys}
        tmp_path = self.etag_path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(self.cache, separators=(",", ":")), encoding="utf-8")
        tmp_path.replace(self.etag_path)

    def get(self, url, min_delay=0.8, retries=2, category="core"):
        now = time.time()
        if category == "search" and now < self.search_paused_until:
            time.sleep(self.search_paused_until - now)
        elif category == "code_search" and now < self.code_search_paused_until:
            time.sleep(self.code_search_paused_until - now)
        elif category == "core" and now < self.core_paused_until:
            time.sleep(min(self.core_paused_until - now, 30))

        req_headers = dict(self.headers)
        cached_etag = self.cache.get(url)
        if cached_etag:
            req_headers["If-None-Match"] = cached_etag

        for attempt in range(retries + 1):
            time.sleep(min_delay)
            try:
                req = urllib.request.Request(url, headers=req_headers)
                with urllib.request.urlopen(req, timeout=20, context=SSL_CTX) as r:
                    self._respect_rate_headers(r.headers, category)
                    if category == "core":
                        self.consecutive_core_403 = 0
                    etag = r.headers.get("ETag")
                    data = json.loads(r.read().decode("utf-8", errors="ignore"))
                    if etag:
                        self.cache[url] = etag
                    self.stats["200_hits"] += 1
                    return data
            except urllib.error.HTTPError as e:
                if e.code == 304:
                    self._respect_rate_headers(e.headers, category)
                    if category == "core":
                        self.consecutive_core_403 = 0
                    self.stats["304_hits"] += 1
                    return {}
                if e.code in (403, 429):
                    self.stats["rate_waits"] += 1
                    if category == "core":
                        self.consecutive_core_403 += 1
                        if self.consecutive_core_403 >= 4:
                            self.core_paused_until = time.time() + 75
                            self.consecutive_core_403 = 0
                            log("[Queue Backoff 403] core secondary limit -> 75s cool-down...")
                            time.sleep(75)
                            return {}
                    ra = int(e.headers.get("Retry-After", 0) or 0)
                    rem = e.headers.get("X-RateLimit-Remaining")
                    rst = int(e.headers.get("X-RateLimit-Reset", 0) or 0)
                    if rem == "0" and rst > time.time():
                        wait_sec = min(int(rst - time.time()) + 3, 90)
                    elif ra > 0:
                        wait_sec = min(ra + 2, 90)
                    else:
                        wait_sec = min(18 * (2 ** attempt) + random.uniform(1, 4), 60)
                    if attempt < retries:
                        log(f"[Queue Backoff {e.code}] {category} limit -> {int(wait_sec)}s wait...")
                        time.sleep(wait_sec)
                        continue
                    return {}
                return {}
            except Exception:
                if attempt < retries:
                    time.sleep(2 * (attempt + 1))
                    continue
                return {}
        return {}

    def _respect_rate_headers(self, hdrs, category):
        try:
            rem = int(hdrs.get("X-RateLimit-Remaining", 999))
            rst = int(hdrs.get("X-RateLimit-Reset", 0))
            if rem <= 2 and rst > time.time():
                pause = min(rst - time.time() + 2, 90)
                if category == "search":
                    self.search_paused_until = time.time() + pause
                elif category == "code_search":
                    self.code_search_paused_until = time.time() + pause
                elif category == "core":
                    self.core_paused_until = time.time() + pause
        except Exception:
            pass


def fetch_json_external(url, headers=None, retries=1):
    hdrs = headers or {"User-Agent": UA, "Accept": "application/json"}
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=hdrs)
            with urllib.request.urlopen(req, timeout=18, context=SSL_CTX) as r:
                return json.loads(r.read().decode("utf-8", errors="ignore"))
        except Exception:
            if attempt < retries:
                time.sleep(2)
    return {}


def fetch_text(url, timeout=10, post_data=None, max_bytes=1_500_000):
    try:
        hdrs = {
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }
        if post_data is not None:
            hdrs["Content-Type"] = "application/x-www-form-urlencoded"
            hdrs["Referer"] = "https://lite.duckduckgo.com/"
        req = urllib.request.Request(url, data=post_data, headers=hdrs)
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as r:
            return r.read(max_bytes).decode("utf-8", errors="ignore")
    except Exception:
        return ""


def canary_probe_url(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=4, context=SSL_CTX) as r:
            if r.status not in (200, 206):
                return False
            sample = r.read(4096).decode("utf-8", errors="ignore")
            low_s = sample.lower()
            return "#extinf" in low_s or "#extm3u" in low_s or ".m3u8" in low_s or "<mpd" in low_s
    except Exception:
        return False


def revive_sleeping_sources(sleeping_set, health_data):
    if not sleeping_set:
        return set()
    candidates = list(sleeping_set)
    batch = random.sample(candidates, min(CANARY_BATCH_SIZE, len(candidates)))
    revived = set()
    with ThreadPoolExecutor(max_workers=80) as ex:
        fut_map = {ex.submit(canary_probe_url, u): u for u in batch}
        for f in as_completed(fut_map):
            u = fut_map[f]
            if f.result():
                revived.add(u)
                health_data[u] = {"fails": 0, "last_hits": 1, "revived_at": time.strftime("%Y-%m-%d")}
    if revived:
        log(f"[CanaryRevival] Sleeping pool theke {len(revived)}/{len(batch)} ti source abar active hoyeche!")
    return revived


def load_existing_data():
    old = load_json_safe(OUT_JSON, {})
    old_bots = {}
    for b in old.get("bots", []):
        if "repo" in b:
            prefix = f"raw.githubusercontent.com/{b['repo'].lower()}/"
            b["upstream_sources"] = [u for u in b.get("upstream_sources", []) if is_syntactically_valid_url(u, prefix)]
            old_bots[b["repo"]] = b
    old_upstream = {u for u in old.get("all_upstream_sources", []) if is_syntactically_valid_url(u)}
    old_upstream.update(BUILTIN_DIRECT_FEEDS)
    old_playlists = set(old.get("all_bot_playlists", []))
    log(f"Ager {len(old_bots)} ti repo o {len(old_upstream)} ti active upstream source load holo.")
    return old_bots, old_upstream, old_playlists


def add_repo_item(found, item, is_auto_bot=False):
    fn = item.get("full_name")
    if not fn or fn in found:
        return
    found[fn] = {
        "repo": fn,
        "platform": "github",
        "branch": item.get("default_branch", "main"),
        "updated": (item.get("pushed_at") or "")[:10],
        "stars": item.get("stargazers_count", 0),
        "is_auto_bot": is_auto_bot,
        "playlists": [],
        "upstream_sources": [],
    }


def crawl_forks_and_owners(gh, found, seed_repos):
    owners_seen = set()
    for fn in seed_repos:
        if fn.lower() in ("iptv-org/iptv", "free-tv/iptv"):
            continue
        owner = fn.split("/")[0]
        owners_seen.add(owner)
        forks = gh.get(f"https://api.github.com/repos/{fn}/forks?sort=newest&per_page=100", min_delay=0.7, retries=1, category="core")
        if isinstance(forks, list):
            for fk in forks:
                if (fk.get("pushed_at") or "") >= "2025-06-01":
                    add_repo_item(found, fk, is_auto_bot=True)
                    owners_seen.add(fk["full_name"].split("/")[0])

    for owner in list(owners_seen)[:180]:
        if owner.lower() in ("iptv-org", "free-tv"):
            continue
        urepos = gh.get(f"https://api.github.com/users/{owner}/repos?sort=pushed&per_page=100", min_delay=0.7, retries=1, category="core")
        if isinstance(urepos, list):
            for r in urepos:
                r_text = f"{r.get('name', '')} {r.get('description', '')}".lower()
                if any(k in r_text for k in ("iptv", "m3u", "tv", "bdix", "live", "stream", "playlist")):
                    add_repo_item(found, r, is_auto_bot=True)


def fetch_bd_priority_and_network(gh):
    found = {}
    for fn in BD_PRIORITY_REPOS:
        item = gh.get(f"https://api.github.com/repos/{fn}", min_delay=0.6, retries=1, category="core")
        if isinstance(item, dict) and item.get("full_name"):
            add_repo_item(found, item, is_auto_bot=True)

    crawl_forks_and_owners(gh, found, list(found.keys()))
    log(f"[Deep-Network] Priority repos + Forks + Maintainer repos milie {len(found)} ti repo load holo.")
    return found


def get_time_slot_slice(items, slots=6, min_keep=12):
    if not items or len(items) <= min_keep:
        return list(items)
    utc_hour = time.gmtime().tm_hour
    slot_idx = (utc_hour // max(1, 24 // slots)) % slots
    chunk_size = max(min_keep, (len(items) + slots - 1) // slots)
    start = (slot_idx * chunk_size) % len(items)
    sliced = []
    for i in range(min(chunk_size, len(items))):
        sliced.append(items[(start + i) % len(items)])
    return sliced


def search_github(gh):
    found = fetch_bd_priority_and_network(gh)

    slot_num = (time.gmtime().tm_hour // 4) % 6
    active_repo_queries = get_time_slot_slice(BOT_SEARCH_QUERIES, slots=6, min_keep=12)
    log(f"[Time-Slice Slot {slot_num + 1}/6] {len(active_repo_queries)} ti repo query (pages 1-2) check hocche...")

    for q in active_repo_queries:
        for page in (1, 2):
            url = f"https://api.github.com/search/repositories?q={urllib.parse.quote(q)}&sort=updated&per_page=100&page={page}"
            data = gh.get(url, min_delay=3.6, retries=2, category="search")
            items = data.get("items", []) if isinstance(data, dict) else []
            if not items:
                break
            for item in items:
                add_repo_item(found, item, is_auto_bot=False)
            if len(items) < 100:
                break

    if GITHUB_TOKEN:
        active_code_queries = get_time_slot_slice(CODE_SIGNATURE_QUERIES, slots=6, min_keep=5)
        log(f"[Time-Slice Code Slot {slot_num + 1}/6] {len(active_code_queries)} ti code signature query check hocche...")
        for cq in active_code_queries:
            c_url = f"https://api.github.com/search/code?q={urllib.parse.quote(cq)}&per_page=100&page=1"
            c_data = gh.get(c_url, min_delay=7.8, retries=2, category="code_search")
            c_items = c_data.get("items", []) if isinstance(c_data, dict) else []
            for item in c_items:
                repo_obj = item.get("repository", {})
                fn = repo_obj.get("full_name")
                if fn and fn not in found:
                    found[fn] = {
                        "repo": fn,
                        "platform": "github",
                        "branch": repo_obj.get("default_branch", "main"),
                        "updated": time.strftime("%Y-%m-%d"),
                        "stars": 0,
                        "is_auto_bot": True,
                        "playlists": [],
                        "upstream_sources": [],
                    }

    bd_in_seeds = [
        fn for fn in found
        if any(k in fn.lower() for k in ("bd", "bangla", "bdix", "india", "hindi", "kolkata", "jalsha", "zee", "sports", "ott"))
    ][:60]
    crawl_forks_and_owners(gh, found, bd_in_seeds)
    return found


def search_gitlab_and_codeberg():
    extra_playlists = set()
    extra_repos = {}

    for kw in get_time_slot_slice(ALT_GIT_KEYWORDS, slots=6, min_keep=6):
        for page in (1, 2, 3):
            gl_url = f"https://gitlab.com/api/v4/projects?search={urllib.parse.quote(kw)}&order_by=last_activity_at&per_page=100&page={page}"
            projects = fetch_json_external(gl_url, retries=0)
            if isinstance(projects, list) and projects:
                for p in projects:
                    path_ns = p.get("path_with_namespace")
                    branch = p.get("default_branch") or "main"
                    if path_ns:
                        repo_key = f"gitlab:{path_ns}"
                        extra_repos[repo_key] = {
                            "repo": repo_key,
                            "platform": "gitlab",
                            "branch": branch,
                            "updated": (p.get("last_activity_at") or "")[:10],
                            "stars": p.get("star_count", 0),
                            "is_auto_bot": True,
                            "playlists": [],
                            "upstream_sources": [],
                        }
                        for fname in ("playlist.m3u", "playlist.m3u8", "index.m3u", "index.m3u8", "iptv.m3u", "tv.m3u", "bangla.m3u", "india.m3u", "live.m3u", "kids.m3u", "cartoon.m3u", "all.m3u"):
                            extra_playlists.add(f"https://gitlab.com/{path_ns}/-/raw/{branch}/{fname}")
                if len(projects) < 100:
                    break
            else:
                break
            time.sleep(1.2)

    cb_headers = {
        "User-Agent": "IPTV-Playlist-Aggregator/1.0 (+https://github.com)",
        "Accept": "application/json"
    }
    for kw in ALT_GIT_KEYWORDS[:6]:
        time.sleep(2.5)
        cb_url = f"https://codeberg.org/api/v1/repos/search?q={urllib.parse.quote(kw)}&sort=updated&limit=50"
        res = fetch_json_external(cb_url, headers=cb_headers, retries=0)
        for item in res.get("data", []):
            fn = item.get("full_name")
            branch = item.get("default_branch") or "main"
            if fn:
                repo_key = f"codeberg:{fn}"
                extra_repos[repo_key] = {
                    "repo": repo_key,
                    "platform": "codeberg",
                    "branch": branch,
                    "updated": (item.get("updated_at") or "")[:10],
                    "stars": item.get("stars_count", 0),
                    "is_auto_bot": True,
                    "playlists": [],
                    "upstream_sources": [],
                }
                for fname in ("playlist.m3u", "playlist.m3u8", "index.m3u", "tv.m3u", "iptv.m3u", "live.m3u"):
                    extra_playlists.add(f"https://codeberg.org/{fn}/raw/branch/{branch}/{fname}")

    log(f"[GitLab & Codeberg] {len(extra_repos)} ti external repo o {len(extra_playlists)} ti candidate feed paoa gese.")
    return extra_repos, extra_playlists


def normalize_web_discovered_url(decoded):
    decoded = clean_discovered_url(decoded)
    if not decoded.startswith("http"):
        return None
    if "pastebin.com/" in decoded and "/raw/" not in decoded:
        paste_id = decoded.rstrip("/").split("/")[-1]
        if len(paste_id) >= 6 and paste_id.isalnum():
            return f"https://pastebin.com/raw/{paste_id}"
    elif "rentry.co/" in decoded and not decoded.endswith("/raw"):
        slug = decoded.rstrip("/").split("/")[-1]
        if slug:
            return f"https://rentry.co/{slug}/raw"
    elif "dpaste.org/" in decoded and "/raw" not in decoded:
        return decoded.rstrip("/") + "/raw"
    elif "paste.ee/p/" in decoded:
        return decoded.replace("/p/", "/r/")
    elif "huggingface.co/datasets/" in decoded and "/blob/" in decoded:
        return decoded.replace("/blob/", "/resolve/")
    elif "bitbucket.org/" in decoded and "/src/" in decoded:
        return decoded.replace("/src/", "/raw/")
    elif "gist.github.com/" in decoded and "gist.githubusercontent.com" not in decoded:
        parts = [p for p in urllib.parse.urlparse(decoded).path.split("/") if p]
        if len(parts) >= 2:
            return f"https://gist.githubusercontent.com/{parts[0]}/{parts[1]}/raw"
    elif any(h in decoded for h in ("telegra.ph/", "gist.githubusercontent.com/", ".m3u", ".m3u8", ".mpd")):
        return decoded
    return None


def search_web_pastes_and_gists(gh):
    discovered_urls = set()

    for page in range(1, 8):
        gists = gh.get(f"https://api.github.com/gists/public?per_page=100&page={page}", min_delay=0.8, retries=1, category="core")
        if isinstance(gists, list) and gists:
            for g in gists:
                desc = (g.get("description") or "").lower()
                files = g.get("files") or {}
                for fname, fmeta in files.items():
                    low_f = fname.lower()
                    if low_f.endswith((".m3u", ".m3u8")) or any(k in f"{desc} {low_f}" for k in ("iptv", "m3u", "bangla", "hindi", "bdix", "live tv", "cartoon", "kids", "sports")):
                        raw_u = fmeta.get("raw_url")
                        if raw_u:
                            discovered_urls.add(clean_discovered_url(raw_u))

    for dq in get_time_slot_slice(WEB_DORK_QUERIES, slots=6, min_keep=8):
        post_bytes = urllib.parse.urlencode({"q": dq}).encode("utf-8")
        html = fetch_text("https://lite.duckduckgo.com/lite/", timeout=12, post_data=post_bytes)
        if html:
            raw_links = re.findall(r"uddg=([^&\"']+)", html)
            if not raw_links:
                raw_links = re.findall(r'class=["\']result-link["\'][^>]*href=["\']([^"\']+)["\']', html, re.I)
            for raw_link in raw_links:
                decoded = urllib.parse.unquote(raw_link)
                norm_u = normalize_web_discovered_url(decoded)
                if norm_u:
                    discovered_urls.add(norm_u)
        time.sleep(3.0)

    log(f"[Web Pastes, Datasets & Gists] {len(discovered_urls)} ti global URL paoa gese.")
    return discovered_urls


# ==============================================================================
# Intelligent Channel & Stream Endpoint Discovery Engine
# ==============================================================================
def _disc_now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _infer_channel_name(url):
    parsed = urllib.parse.urlparse(url)
    parts = [p for p in parsed.path.split("/") if p]
    if not parts:
        return parsed.netloc or "Unknown Channel"
    stem = re.sub(r"\.(m3u8|mpd|m3u|ts)$", "", parts[-1], flags=re.I)
    if stem.lower() in ("index", "playlist", "master", "live", "stream", "manifest", "chunklist") and len(parts) >= 2:
        stem = parts[-2]
    clean = re.sub(r"[_\-\.]+", " ", stem).strip()
    return clean.title() if clean else parsed.netloc


def _classify_source_type(origin_url):
    low = (origin_url or "").lower()
    if "gitlab.com" in low:
        return "GitLab"
    if "codeberg.org" in low:
        return "Codeberg"
    if any(k in low for k in ("mjh.nz", "apsattv.com", "pluto.tv", "samsungtv", "xumo", "distrotv", "tubi", "plex")):
        return "FAST TV"
    if "/api/" in low or low.endswith(".json"):
        return "Public API"
    if "github.com" in low or "githubusercontent.com" in low:
        return "GitHub"
    return "Public Playlist"


def _extract_stream_endpoints_from_text(text, source_type, source_origin):
    extracted = []
    seen = set()
    cur_name = ""
    cur_group = source_type

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line == "#EXTM3U":
            continue
        if line.startswith("#EXTINF"):
            m_grp = re.search(r'group-title="([^"]*)"', line, re.I)
            cur_group = m_grp.group(1).strip() if m_grp and m_grp.group(1).strip() else source_type
            cur_name = line.rsplit(",", 1)[-1].strip() if "," in line else ""
        elif not line.startswith("#") and line.lower().startswith(("http://", "https://")):
            clean_u = clean_discovered_url(line)
            if clean_u and not VOD_EXT_RE.search(clean_u) and not AUDIO_EXT_RE.search(clean_u) and clean_u not in seen:
                seen.add(clean_u)
                extracted.append({
                    "channel_name": cur_name or _infer_channel_name(clean_u),
                    "stream_url": clean_u,
                    "group": cur_group,
                    "source_type": source_type,
                    "source_origin": source_origin,
                })
            cur_name = ""
            cur_group = source_type

    for m in STREAM_ENDPOINT_RE.finditer(text):
        u = clean_discovered_url(m.group(0))
        if u and u not in seen and not VOD_EXT_RE.search(u) and not AUDIO_EXT_RE.search(u):
            seen.add(u)
            extracted.append({
                "channel_name": _infer_channel_name(u),
                "stream_url": u,
                "group": source_type,
                "source_type": source_type,
                "source_origin": source_origin,
            })
    return extracted


def _verify_live_stream_endpoint(url):
    if not url:
        return False, 9999, 0.0, "empty"

    host = urllib.parse.urlparse(url).netloc.lower()
    with DISC_HOST_LOCK:
        if host in DISC_DEAD_HOSTS:
            return False, 9999, 0.0, "dead host"

    hdrs = {
        "User-Agent": UA,
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers=hdrs)
        with urllib.request.urlopen(req, timeout=DISC_VERIFY_TIMEOUT, context=SSL_CTX) as r:
            final_url = r.geturl() or url
            if VOD_EXT_RE.search(final_url) or AUDIO_EXT_RE.search(final_url):
                return False, 9999, 0.0, "non-live"
            raw = r.read(8192)
            lat_ms = int((time.time() - t0) * 1000)
            if lat_ms > DISC_MAX_LATENCY_MS or r.status not in (200, 206):
                return False, lat_ms, 0.0, f"HTTP/slow ({r.status})"

            text_body = raw.decode("utf-8", errors="ignore")
            low = text_body.strip().lower()

            # DASH (.mpd) check
            if ".mpd" in final_url.lower() or "<mpd" in low:
                if 'type="dynamic"' in low or "<segmenttemplate" in low or "<segmenttimeline" in low:
                    return True, lat_ms, 100.0, "ok (MPD)"
                return False, lat_ms, 0.0, "static MPD"

            # HLS (.m3u8) check
            if "#ext-x-endlist" in low or "#extm3u" not in low:
                return False, lat_ms, 0.0, "invalid/VOD"
            if any(drm in low for drm in ("sample-aes", "widevine", "playready", "skd://")):
                return False, lat_ms, 0.0, "DRM"

            lines = [ln.strip() for ln in text_body.splitlines() if ln.strip() and not ln.strip().startswith("#")]
            if not lines:
                return False, lat_ms, 0.0, "empty manifest"

            seg_url = urllib.parse.urljoin(final_url, lines[0])
            t_seg = time.time()
            req2 = urllib.request.Request(seg_url, headers=hdrs)
            with urllib.request.urlopen(req2, timeout=DISC_VERIFY_TIMEOUT, context=SSL_CTX) as r2:
                chunk = r2.read(16384)
                dt = max(time.time() - t_seg, 0.01)
                if r2.status in (200, 206) and len(chunk) >= 1024:
                    kbps = round((len(chunk) / 1024.0) / dt, 1)
                    if "#extm3u" in chunk[:64].decode("utf-8", errors="ignore").lower() or kbps >= DISC_MIN_KBPS:
                        return True, lat_ms, kbps, "ok"
            return False, lat_ms, 0.0, "dead segment"
    except urllib.error.HTTPError as e:
        return False, 9999, 0.0, f"HTTP {e.code}"
    except urllib.error.URLError as e:
        msg = str(getattr(e, "reason", "")).lower()
        if "name or service not known" in msg or "errno -2" in msg or "errno 111" in msg:
            with DISC_HOST_LOCK:
                DISC_HOST_FAILS[host] = DISC_HOST_FAILS.get(host, 0) + 1
                if DISC_HOST_FAILS[host] >= 2:
                    DISC_DEAD_HOSTS.add(host)
        return False, 9999, 0.0, "connect error"
    except Exception as e:
        return False, 9999, 0.0, type(e).__name__




# ==============================================================================
# Automatic Source Learning & Reliability Scoring Engine
# ==============================================================================
SOURCE_LEARNING_JSON = Path("source_learning_stats.json")
LEARN_DEMOTE_THRESHOLD = 20.0
LEARN_DEMOTE_MIN_CHECKS = 5


def _load_source_learning_stats():
    data = load_json_safe(SOURCE_LEARNING_JSON, {})
    return data if isinstance(data, dict) else {}


def _save_source_learning_stats(stats_map):
    save_json_atomic(SOURCE_LEARNING_JSON, stats_map)


def compute_source_reliability(rec):
    checks = int(rec.get("total_checks", 0))
    active_hits = int(rec.get("active_hits", 0))
    if checks <= 0:
        return 50.0
    raw_rate = (active_hits / checks) * 100.0
    # Smooth reliability with prior weight so a single lucky hit or single failure doesn't swing wildly
    smoothed = ((active_hits + 1.0) / (checks + 2.0)) * 100.0
    return round((0.75 * raw_rate) + (0.25 * smoothed), 2)


def update_source_learning_stats(origin_url, source_type, checked_count, active_count):
    if not origin_url or checked_count <= 0:
        return
    stats_map = _load_source_learning_stats()
    rec = stats_map.get(origin_url, {
        "source": origin_url,
        "source_type": source_type or _classify_source_type(origin_url),
        "active": 0,
        "active_hits": 0,
        "total_checks": 0,
        "reliability": 50.0,
        "priority_weight": 1.0,
        "consecutive_low": 0,
        "status": "Active",
        "last_updated": "",
    })

    rec["source_type"] = source_type or rec.get("source_type") or _classify_source_type(origin_url)
    rec["active"] = int(active_count)
    rec["active_hits"] = int(rec.get("active_hits", 0)) + int(active_count)
    rec["total_checks"] = int(rec.get("total_checks", 0)) + int(checked_count)
    rel = compute_source_reliability(rec)
    rec["reliability"] = rel

    # Weight multiplier: high reliability sources get boosted up to 3.0x, low reliability gets reduced
    if rel >= 80.0 and rec["active"] >= 20:
        rec["priority_weight"] = 3.0
    elif rel >= 65.0 and rec["active"] >= 5:
        rec["priority_weight"] = 2.0
    elif rel >= 40.0:
        rec["priority_weight"] = 1.25
    else:
        rec["priority_weight"] = 0.35

    if rec["total_checks"] >= LEARN_DEMOTE_MIN_CHECKS and rel < LEARN_DEMOTE_THRESHOLD:
        rec["consecutive_low"] = int(rec.get("consecutive_low", 0)) + 1
        if rec["consecutive_low"] >= 2:
            rec["status"] = "Deprioritized"
    else:
        rec["consecutive_low"] = 0
        rec["status"] = "Active"

    rec["last_updated"] = _disc_now_str()
    stats_map[origin_url] = rec
    _save_source_learning_stats(stats_map)


def rank_feeds_by_learning(feeds_list):
    stats_map = _load_source_learning_stats()
    if not stats_map:
        return list(feeds_list)

    def _score(feed_tuple):
        stype, furl = feed_tuple
        rec = stats_map.get(furl)
        if not rec:
            # Unseen/new feeds get neutral baseline priority so new sources still get tested
            return (1.0, 50.0, 0)
        weight = float(rec.get("priority_weight", 1.0))
        rel = float(rec.get("reliability", 50.0))
        active_cnt = int(rec.get("active", 0))
        if rec.get("status") == "Deprioritized":
            weight *= 0.25
        return (weight, rel, active_cnt)

    ranked = sorted(feeds_list, key=_score, reverse=True)
    top_learned = [
        (u, r) for u, r in stats_map.items()
        if r.get("total_checks", 0) > 0
    ]
    top_learned.sort(key=lambda kv: (kv[1].get("reliability", 0), kv[1].get("active", 0)), reverse=True)
    if top_learned:
        log("[Auto-Source-Learning] Top effective sources:")
        for u, r in top_learned[:5]:
            log(
                f"  - {u} | Active: {r.get('active', 0)} | "
                f"Reliability: {r.get('reliability', 0)}% | Weight: {r.get('priority_weight', 1.0)}x"
            )
    return ranked


def run_intelligent_channel_discovery(raw_candidate_urls, harvested_endpoints):
    """
    Fetches candidate feeds across Public APIs, Public Playlists, FAST TV, GitHub, GitLab & Codeberg,
    extracts direct stream endpoints (.m3u8/.mpd), verifies live stream playback health,
    and saves active channels to discovered_channels.json & discovered_playlist.m3u.
    """
    t0 = time.time()
    log("[Intelligent-Discovery] Stream endpoint discovery & live verification shuru hocche...")

    db = load_json_safe(DISCOVERY_DB_JSON, {})
    if not isinstance(db, dict):
        db = {}

    # Combine built-in tagged seeds + optional custom seed file + newly found platform feeds
    tagged_feeds = list(INTELLIGENT_ENDPOINT_SEEDS)
    if DISCOVERY_SEED_TXT.exists():
        for raw in DISCOVERY_SEED_TXT.read_text(encoding="utf-8", errors="ignore").splitlines():
            ln = raw.strip()
            if not ln or ln.startswith("#"):
                continue
            if "|" in ln:
                st, su = [x.strip() for x in ln.split("|", 1)]
                tagged_feeds.append((st or "Custom Seed", su))
            else:
                tagged_feeds.append((_classify_source_type(ln), ln))

    seen_feed_urls = {u for _, u in tagged_feeds}
    sample_extra_feeds = list(raw_candidate_urls)
    random.shuffle(sample_extra_feeds)
    for u in sample_extra_feeds[:140]:
        if u not in seen_feed_urls:
            seen_feed_urls.add(u)
            tagged_feeds.append((_classify_source_type(u), u))

    all_endpoints = {}
    for ep in harvested_endpoints:
        u = ep.get("stream_url", "").strip()
        if u and u not in all_endpoints:
            all_endpoints[u] = ep

    def _fetch_and_extract_feed(feed_tuple):
        stype, furl = feed_tuple
        body = fetch_text(furl, timeout=DISC_FETCH_TIMEOUT, max_bytes=2_500_000)
        if not body:
            return []
        if furl.lower().endswith(".json") and "streams.json" in furl.lower():
            out = []
            try:
                for it in json.loads(body):
                    s_url = clean_discovered_url(it.get("url") or "")
                    if s_url and not VOD_EXT_RE.search(s_url) and not AUDIO_EXT_RE.search(s_url):
                        out.append({
                            "channel_name": it.get("channel") or _infer_channel_name(s_url),
                            "stream_url": s_url,
                            "group": stype,
                            "source_type": stype,
                            "source_origin": furl,
                        })
            except Exception:
                pass
            return out
        return _extract_stream_endpoints_from_text(body, stype, furl)

    tagged_feeds = rank_feeds_by_learning(tagged_feeds)
    feed_origin_counts = {}

    with ThreadPoolExecutor(max_workers=32) as ex:
        for res_list in ex.map(_fetch_and_extract_feed, tagged_feeds):
            for ep in res_list:
                u = ep["stream_url"]
                orig = ep.get("source_origin") or "Unknown"
                stype = ep.get("source_type") or _classify_source_type(orig)
                feed_origin_counts[orig] = {
                    "source_type": stype,
                    "extracted": feed_origin_counts.get(orig, {}).get("extracted", 0) + 1,
                }
                if u not in all_endpoints:
                    all_endpoints[u] = ep

    new_urls = [u for u in all_endpoints if u not in db][:DISC_MAX_NEW_CHECKS]
    recheck_urls = [u for u, r in db.items() if r.get("fail_count", 0) < DISC_MAX_FAIL_COUNT][:150]

    to_verify = [all_endpoints[u] for u in new_urls]
    seen_verify = {x["stream_url"] for x in to_verify}
    for u in recheck_urls:
        if u not in seen_verify:
            rec = db[u]
            to_verify.append({
                "channel_name": rec.get("channel_name", "Unknown"),
                "stream_url": u,
                "group": rec.get("group", "Discovered"),
                "source_type": rec.get("source_type", "Unknown"),
                "source_origin": rec.get("source_origin", "Unknown"),
            })

    log(f"[Intelligent-Discovery] Mot {len(to_verify)} ti stream endpoint verify kora hocche (New: {len(new_urls)})...")

    ts = _disc_now_str()
    added_count = 0
    verified_active = 0

    with ThreadPoolExecutor(max_workers=min(DISC_WORKERS, max(1, len(to_verify)))) as ex:
        fut_map = {ex.submit(_verify_live_stream_endpoint, it["stream_url"]): it for it in to_verify}
        for f in as_completed(fut_map):
            it = fut_map[f]
            u = it["stream_url"]
            ok, lat_ms, kbps, reason = f.result()
            if ok:
                verified_active += 1
                if u not in db:
                    added_count += 1
                    db[u] = {
                        "channel_name": it["channel_name"],
                        "stream_url": u,
                        "group": it.get("group", it["source_type"]),
                        "source_type": it["source_type"],
                        "source_origin": it["source_origin"],
                        "stream_format": "DASH (.mpd)" if ".mpd" in u.lower() else "HLS (.m3u8)",
                        "status": "Active",
                        "latency_ms": lat_ms,
                        "kbps": kbps,
                        "first_discovered": ts,
                        "last_verified": ts,
                        "fail_count": 0,
                    }
                else:
                    db[u]["status"] = "Active"
                    db[u]["latency_ms"] = lat_ms
                    db[u]["kbps"] = kbps
                    db[u]["last_verified"] = ts
                    db[u]["fail_count"] = 0
            elif u in db:
                db[u]["status"] = "Dead"
                db[u]["last_failure_reason"] = reason
                db[u]["fail_count"] = db[u].get("fail_count", 0) + 1

    db = {u: r for u, r in db.items() if r.get("fail_count", 0) < DISC_MAX_FAIL_COUNT}
    save_json_atomic(DISCOVERY_DB_JSON, db)

    # Update Automatic Source Learning metrics based on verified active vs total endpoints per origin
    origin_checked = {}
    origin_active = {}
    origin_types = {}
    for it in to_verify:
        orig = it.get("source_origin") or "Unknown"
        stype = it.get("source_type") or _classify_source_type(orig)
        u = it["stream_url"]
        origin_types[orig] = stype
        origin_checked[orig] = origin_checked.get(orig, 0) + 1
        if u in db and db[u].get("status") == "Active":
            origin_active[orig] = origin_active.get(orig, 0) + 1

    # Also count all currently active channels in DB per source origin
    db_active_by_origin = {}
    for rec in db.values():
        if rec.get("status") == "Active":
            orig = rec.get("source_origin") or "Unknown"
            db_active_by_origin[orig] = db_active_by_origin.get(orig, 0) + 1

    for orig, chk_cnt in origin_checked.items():
        act_cnt = db_active_by_origin.get(orig, origin_active.get(orig, 0))
        update_source_learning_stats(orig, origin_types.get(orig, "Unknown"), chk_cnt, act_cnt)

    active_records = [r for r in db.values() if r.get("status") == "Active"]
    active_records.sort(key=lambda x: (x.get("channel_name", ""), x.get("latency_ms", 9999)))
    m3u_lines = ["#EXTM3U"]
    for r in active_records:
        m3u_lines.append(
            f'#EXTINF:-1 group-title="{r.get("group", "Discovered")}" source-repo="{r.get("source_origin", "")}",'
            f'{r.get("channel_name", "Discovered Channel")}'
        )
        m3u_lines.append(r["stream_url"])
    DISCOVERED_M3U_FILE.write_text("\n".join(m3u_lines) + "\n", encoding="utf-8")

    elapsed = int(time.time() - t0)
    log(
        f"[Intelligent-Discovery] Done in {elapsed}s! "
        f"New Endpoints Added: {added_count} | Verified Active: {verified_active} | "
        f"Total Active DB Channels: {len(active_records)}"
    )
    return len(active_records), added_count


def discover():
    if not GITHUB_TOKEN:
        log("[Warning] GITHUB_TOKEN set kora nai! Rate limit hote pare.")

    gh = GitHubAPIClient(GH_HEADERS, ETAG_CACHE_JSON)
    health_data = load_json_safe(HEALTH_JSON, {})
    sleeping_data = load_json_safe(SLEEPING_JSON, {})
    sleeping_set = set(sleeping_data.get("sleeping_urls", []))

    merged_bots, merged_upstream, merged_playlists = load_existing_data()

    gh_found = search_github(gh)
    alt_repos, alt_playlists = search_gitlab_and_codeberg()
    web_paste_urls = search_web_pastes_and_gists(gh)

    repo_updated_revivals = 0
    for repo_key, new_info in {**gh_found, **alt_repos}.items():
        old_info = merged_bots.get(repo_key)
        if old_info and new_info.get("updated") and new_info["updated"] > old_info.get("updated", ""):
            for u in old_info.get("playlists", []) + old_info.get("upstream_sources", []):
                if u in sleeping_set:
                    sleeping_set.remove(u)
                    health_data[u] = {"fails": 0, "last_hits": 1, "revived_by": "repo_push"}
                    repo_updated_revivals += 1
    if repo_updated_revivals:
        log(f"[EventRevival] Repo update dekhe {repo_updated_revivals} ti sleeping source sathe sathe active kora holo!")

    revived_by_probe = revive_sleeping_sources(sleeping_set, health_data)
    sleeping_set -= revived_by_probe

    newly_discovered_candidates = set()
    newly_discovered_candidates.update(alt_playlists)
    newly_discovered_candidates.update(web_paste_urls)
    merged_bots.update(alt_repos)

    log(f"GitHub er {len(gh_found)} ti repo sequential ETag queue te deeply analyze kora hocche...")

    repo_trees = {}
    scanned_trees = 0
    for repo_info in gh_found.values():
        repo = repo_info["repo"]
        branch = repo_info["branch"]
        old_b = merged_bots.get(repo, {})
        if old_b.get("updated") and repo_info.get("updated") == old_b.get("updated") and (old_b.get("playlists") or old_b.get("upstream_sources")):
            repo_info["playlists"] = old_b.get("playlists", [])
            repo_info["upstream_sources"] = old_b.get("upstream_sources", [])
            repo_info["is_auto_bot"] = old_b.get("is_auto_bot", repo_info["is_auto_bot"])
            continue
        tree_url = f"https://api.github.com/repos/{repo}/git/trees/{branch}?recursive=1"
        tree_data = gh.get(tree_url, min_delay=0.75, retries=0, category="core")
        if isinstance(tree_data, dict) and tree_data.get("tree"):
            repo_trees[repo] = tree_data["tree"]
        scanned_trees += 1
        if scanned_trees % 150 == 0:
            log(f"[TreeScan] {scanned_trees} ti repo tree checked...")

    harvested_stream_endpoints = []
    endpoints_lock = threading.Lock()

    def harvest_raw_files(repo_info):
        repo = repo_info["repo"]
        branch = repo_info["branch"]
        tree = repo_trees.get(repo)
        if not tree:
            return repo_info

        is_priority = repo.lower() in {r.lower() for r in BD_PRIORITY_REPOS}
        script_paths = []
        max_pl = 350 if is_priority else 120
        max_scripts = 160 if is_priority else 75

        for f in tree:
            if f.get("type") != "blob":
                continue
            path = f.get("path", "")
            lpath = path.lower()
            if ".github/workflows/" in lpath:
                repo_info["is_auto_bot"] = True
                if f.get("size", 0) < 200000:
                    script_paths.append(path)
            elif lpath.endswith((".m3u", ".m3u8")) and f.get("size", 0) > 150:
                if len(repo_info["playlists"]) < max_pl:
                    raw_pl = f"https://raw.githubusercontent.com/{repo}/{branch}/{urllib.parse.quote(path)}"
                    repo_info["playlists"].append(raw_pl)
            elif lpath.endswith((".py", ".js", ".ts", ".sh", ".json", ".txt", ".yml", ".yaml", ".php", ".md")) and f.get("size", 0) < 450000:
                script_paths.append(path)

        upstream = set()
        local_endpoints = []
        self_repo_prefix = f"raw.githubusercontent.com/{repo.lower()}/"
        for sp in script_paths[:max_scripts]:
            raw_code_url = f"https://raw.githubusercontent.com/{repo}/{branch}/{urllib.parse.quote(sp)}"
            code_text = fetch_text(raw_code_url, timeout=8)
            if not code_text:
                continue
            for found_url in URL_RE.findall(code_text):
                clean_u = clean_discovered_url(found_url)
                if is_syntactically_valid_url(clean_u, self_repo_prefix):
                    upstream.add(clean_u)
            for ep in _extract_stream_endpoints_from_text(code_text, "GitHub", f"https://github.com/{repo}"):
                if self_repo_prefix not in ep["stream_url"].lower():
                    local_endpoints.append(ep)

        if local_endpoints:
            with endpoints_lock:
                harvested_stream_endpoints.extend(local_endpoints)

        repo_info["upstream_sources"] = sorted(upstream)
        return repo_info

    with ThreadPoolExecutor(max_workers=24) as executor:
        futures = {executor.submit(harvest_raw_files, r_info): repo for repo, r_info in gh_found.items()}
        for fut in as_completed(futures):
            try:
                updated_repo = fut.result()
                merged_bots[updated_repo["repo"]] = updated_repo
                for pl in updated_repo.get("playlists", []):
                    newly_discovered_candidates.add(pl)
                for up in updated_repo.get("upstream_sources", []):
                    newly_discovered_candidates.add(up)
            except Exception:
                pass

    # Run Intelligent Channel & Endpoint Discovery across GitHub, GitLab, Codeberg, Public API, Public Playlist & FAST TV
    active_db_channels, new_db_endpoints = run_intelligent_channel_discovery(
        newly_discovered_candidates,
        harvested_stream_endpoints,
    )
    if active_db_channels > 0 and DISCOVERED_M3U_FILE.exists():
        merged_playlists.add(DISCOVERED_M3U_FILE.as_posix())

    # Route newly discovered URLs to validation_queue.json instead of blindly trusting them
    existing_queue_doc = load_json_safe(VALIDATION_QUEUE_JSON, {"items": []})
    validation_queue = set(existing_queue_doc.get("items", [])) if isinstance(existing_queue_doc, dict) else set()
    known_verified = merged_upstream | merged_playlists

    new_queued_count = 0
    for cand_url in newly_discovered_candidates:
        if cand_url not in known_verified and cand_url not in sleeping_set:
            if cand_url not in validation_queue:
                validation_queue.add(cand_url)
                new_queued_count += 1

    # Keep active verified pools clean from sleeping URLs
    merged_upstream = (merged_upstream - sleeping_set) | set(BUILTIN_DIRECT_FEEDS)
    merged_playlists = merged_playlists - sleeping_set

    gh.save_cache()
    save_json_atomic(HEALTH_JSON, health_data)
    save_json_atomic(SLEEPING_JSON, {"updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "sleeping_urls": sorted(sleeping_set)})
    save_json_atomic(
        VALIDATION_QUEUE_JSON,
        {
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "pending_count": len(validation_queue),
            "newly_queued": new_queued_count,
            "items": sorted(validation_queue),
        },
    )

    out_payload = {
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "stats": {
            "total_repos": len(merged_bots),
            "verified_upstream_sources": len(merged_upstream),
            "verified_bot_playlists": len(merged_playlists),
            "intelligent_discovery_active_channels": active_db_channels,
            "intelligent_discovery_new_endpoints": new_db_endpoints,
            "pending_validation_queue": len(validation_queue),
            "sleeping_sources": len(sleeping_set),
            "github_api_stats": gh.stats,
        },
        "bots": sorted(merged_bots.values(), key=lambda x: (x.get("is_auto_bot", False), x.get("stars", 0)), reverse=True),
        "all_upstream_sources": sorted(merged_upstream),
        "all_bot_playlists": sorted(merged_playlists),
    }
    save_json_atomic(OUT_JSON, out_payload)

    report_lines = [
        f"IPTV Discovery Report ({out_payload['updated_at']})",
        f"- Total Tracked Repos: {len(merged_bots)}",
        f"- Verified Upstream Sources: {len(merged_upstream)}",
        f"- Verified Bot Playlists: {len(merged_playlists)}",
        f"- Intelligent Discovery DB Active Channels: {active_db_channels} (+{new_db_endpoints} new)",
        f"- Pending Validation Queue: {len(validation_queue)} (+{new_queued_count} new)",
        f"- Sleeping Pool: {len(sleeping_set)}",
        f"- GitHub API Stats: {gh.stats}",
    ]
    OUT_REPORT.write_text("\n".join(report_lines) + "\n", encoding="utf-8")
    log("\n".join(report_lines))


if __name__ == "__main__":
    discover()
