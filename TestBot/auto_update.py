"""
TestBot V4 (Full Phase 1–5 — Deep Discovery, Multi-Level Validation, Identity Registry & Safe Rollback)
Integrated Modules inside single file:
1. Deep Source Intelligence & Multi-Feed Harvester (AynaOTT, JagoBD, FAST/OTT, BDIX, IPTV-org, Discovered APIs/Feeds)
2. Multi-Time Stream Validator (24-hour rolling check history across 3-5 runs to prevent false offline drops)
3. EPG & Channel Intelligence (iptv-org channels.json + guides.json EPG matching, TVG-ID, language & name enrichment)
4. Smart Channel Ranking (Availability + Speed + 24h Stability + Source Reliability -> Primary + top 3 Backups)
5. Automatic Recovery System (Pre-run playlist snapshot backup, checkpoint pause/resume, automatic rollback on failure)
6. Complete Monitoring Dashboard (dashboard_summary.json + README.md live status table)
"""
import json, os, re, socket, ssl, sys, threading, time
from collections import Counter, defaultdict
import urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

socket.setdefaulttimeout(5)

# ------------------------------------------------------------------ settings
OUTPUT = Path("playlist.m3u")
DEAD_LINKS_BACKUP = Path("dead_links_backup.m3u")
SOURCE_REPORT = Path("source_report.txt")
DISCOVERED_FILE = Path("discovered_sources.json")
HEALTH_FILE = Path("source_health.json")
SLEEPING_FILE = Path("sleeping_sources.json")
CHECKPOINT_FILE = Path("check_checkpoint.json")
MISSING_CUSTOM_FILE = Path("missing_custom.txt")
CUSTOM_CHANNELS_FILE = Path("custom_channels.txt")
DEAD_CHANNELS_BACKUP = Path("Dead_channels_backup.m3u")
CUSTOM_PLAYLIST_FILE = Path("custom_playlist.m3u")
SYNTH_PLAYLIST_FILE = Path("synthesized_channels.m3u")
STREAM_HISTORY_FILE = Path("stream_history.json")
DISCOVERY_STATE_FILE = Path("discovery_engine_state.json")
DASHBOARD_JSON_FILE = Path("dashboard_summary.json")
README_FILE = Path("README.md")
PLAYLIST_BACKUP_SNAPSHOT = Path(".playlist_last_good.m3u")

HISTORY_WINDOW_SECONDS = 86400  # 24-hour rolling availability window
MAX_BACKUPS_PER_CHANNEL = 50

MIN_WORKERS = 40
INITIAL_WORKERS = 85
MAX_WORKERS = 130
WORKERS = INITIAL_WORKERS
FEED_DISCOVERY_WORKERS = 65
JAGOBD_WORKERS = 12
PER_HOST_MAX_CONCURRENCY = 4
CHECK_TIMEOUT = 5.0
MAX_MANIFEST_LATENCY = 2.8
MIN_CHUNK_KBPS = 20.0
MAX_LINKS_PER_CHANNEL = None
MIN_KEEP_RATIO = 0.80

# Auto-pause cleanly before GitHub Actions workflow timeout (default 140 mins = 8400s)
MAX_RUNTIME_SECONDS = int(os.getenv("MAX_RUNTIME_SECONDS", "8400"))
CHECKPOINT_MAX_AGE_SECONDS = 86400  # 24 hours

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "").strip()
IPTV_BASE = "https://iptv-org.github.io/iptv"

COUNTRY_SOURCES = [
    ("Bangladesh",            f"{IPTV_BASE}/countries/bd.m3u"),
    ("India",                 f"{IPTV_BASE}/countries/in.m3u"),
    ("English Entertainment", f"{IPTV_BASE}/countries/us.m3u"),
    ("English Entertainment", f"{IPTV_BASE}/countries/uk.m3u"),
    ("English Entertainment", f"{IPTV_BASE}/countries/ca.m3u"),
    ("English Entertainment", f"{IPTV_BASE}/countries/au.m3u"),
    ("English Entertainment", f"{IPTV_BASE}/countries/nz.m3u"),
    ("English Entertainment", f"{IPTV_BASE}/countries/sg.m3u"),
]

DIRECT_GLOBAL_FEEDS = [
    ("FAST-TV", "https://i.mjh.nz/SamsungTVPlus/all.m3u8"),
    ("FAST-TV", "https://i.mjh.nz/PlutoTV/all.m3u8"),
    ("FAST-TV", "https://i.mjh.nz/Plex/all.m3u8"),
    ("FAST-TV", "https://i.mjh.nz/Roku/all.m3u8"),
    ("FAST-TV", "https://i.mjh.nz/Stirr/all.m3u8"),
    ("FAST-TV", "https://www.apsattv.com/lg.m3u"),
    ("FAST-TV", "https://www.apsattv.com/vizio.m3u"),
    ("FAST-TV", "https://www.apsattv.com/xumo.m3u"),
    ("FAST-TV", "https://www.apsattv.com/distrotv.m3u"),
    ("FAST-TV", "https://www.apsattv.com/localnow.m3u"),
    ("FAST-TV", "https://www.apsattv.com/tubi.m3u"),
    ("FAST-TV", "https://www.apsattv.com/redbox.m3u"),
    ("OpenDir", "https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8"),
    ("BDIX-IPTV", "https://raw.githubusercontent.com/saeidrahmanbd/BDIX-IPTV/main/IPTV-Playlist.m3u"),
    ("BDIX-IPTV", "https://raw.githubusercontent.com/saeidrahmanbd/BDIX-IPTV/main/International-Playlist.m3u"),
    ("GitHub", "https://raw.githubusercontent.com/abusaeeidx/Mrgify-BDIX-IPTV/main/playlist.m3u"),
    ("GitHub", "https://raw.githubusercontent.com/time2shine/Rokon-IPTV/main/playlist.m3u"),
]

COMBOS = [
    ("Kolkata Movies",        "movies",        "ben"),
    ("Hindi Movies",          "movies",        "hin"),
    ("English Movies",        "movies",        "eng"),
    ("English Entertainment", "entertainment", "eng"),
    ("English Entertainment", "series",        "eng"),
    ("Informative",           "documentary",   None),
    ("Informative",           "science",       None),
    ("Informative",           "education",     None),
    ("Kids & Animation",      "kids",          None),
    ("Kids & Animation",      "animation",     None),
    ("Hindi Music",           "music",         "hin"),
    ("English Music",         "music",         "eng"),
    ("Bangla Music",          "music",         "ben"),
    ("Sports",                "sports",        None),
]

ALLOWED_GROUPS = {
    "Bangladesh", "Bangla (India)", "Kolkata Movies", "Bangla Music",
    "Hindi Movies", "Hindi Music", "India",
    "Informative", "Kids & Animation",
    "English Movies", "English Entertainment", "English Music",
    "Sports"
}

GROUP_ORDER = [
    "Bangladesh", "Bangla (India)", "Kolkata Movies", "Bangla Music",
    "Hindi Movies", "Hindi Music", "India",
    "Informative", "Kids & Animation",
    "English Movies", "English Entertainment", "English Music",
    "Sports",
    "Unclassified"
]

BLOCK_URLS = [
    "amg13643-amg13643c1-amgplt0016",
    "amgplt",
    "bitcdn-kronehit.bitmovin.com",
]

NOT_BANGLA_HOSTS = ["amagi.tv"]

EXPIRED_TOKEN_URL_RE = re.compile(
    r"(\?|&)(token|hdnts|wmsAuthSign|signature|auth|expires|policy|key-pair-id)=",
    re.I
)

BLOCK_WORDS = ["xxx", "adult", "porn", "18+", "erotic", "sex"]
RADIO_RE = re.compile(
    r"\b(radio|fm|am\s*radio|podcast|audio\s*only|mirchi|foorti|shadhin|bhoot\s*fm|"
    r"dhaka\s*fm|abc\s*radio|peoples\s*radio|today\s*fm|jago\s*fm|air\s*vividh|akashvani|"
    r"red\s*fm|big\s*fm|radio\s*city|radio\s*one|fever\s*fm|my\s*fm|ishq\s*fm)\b",
    re.I
)
AUDIO_EXT_RE = re.compile(r"\.(mp3|aac|ogg|oga|wav|flac|m4a|wma|opus|pls|asx)(\?|$)", re.I)

VOD_EXT_RE = re.compile(r"\.(mp4|mkv|avi|mov|wmv|flv|webm|m4v|mpg|mpeg|3gp|vob)(\?|$)", re.I)
VOD_PATH_RE = re.compile(r"/(vod|movies?|films?|series|episodes?|season|natok|drama)/", re.I)
VOD_NAME_RE = re.compile(
    r"(\(\s*(19|20)\d{2}\s*\)|\[\s*(19|20)\d{2}\s*\]|\b(19|20)\d{2}\b.*\b(720p|1080p|480p|hdrip|web-?dl|bluray|dvdrip)\b|"
    r"\b(dual\s*audio|hindi\s*dubbed|bengali\s*dubbed|web-?dl|hdrip|bluray|brrip|dvdrip|camrip|hdts|uncut|"
    r"full\s*movie|full\s*natok|episode\s*\d+|s\d{1,2}\s*e\d{1,2}|season\s*\d+)\b)",
    re.I
)

KEY_URI_RE = re.compile(r'#EXT-X-KEY:[^\n]*URI="([^"]+)"', re.I)
M3U8_AUDIO_LANG_RE = re.compile(r'#EXT-X-MEDIA:[^\n]*TYPE=AUDIO[^\n]*LANGUAGE="([^"]+)"', re.I)
XTREAM_NUM_RE = re.compile(r"^(https?://[^/]+(?:/live)?/[^/]+/[^/]+/\d+)(?:\.ts)?$", re.I)

ISO_LANG_MAP = {
    "ben": "ben", "bn": "ben", "bengali": "ben", "bangla": "ben", "ban": "ben",
    "hin": "hin", "hi": "hin", "hindi": "hin",
    "eng": "eng", "en": "eng", "english": "eng",
    "tam": "tam", "ta": "tam", "tamil": "tam",
    "tel": "tel", "te": "tel", "telugu": "tel",
    "mal": "mal", "ml": "mal", "malayalam": "mal",
    "kan": "kan", "kn": "kan", "kannada": "kan",
    "mar": "mar", "mr": "mar", "marathi": "mar",
    "pan": "pan", "pa": "pan", "punjabi": "pan", "pun": "pan",
    "guj": "guj", "gu": "guj", "gujarati": "guj",
    "ori": "ori", "or": "ori", "odia": "ori", "oriya": "ori",
    "asm": "asm", "as": "asm", "assamese": "asm",
    "kok": "kok", "konkani": "kok",
    "urd": "urd", "ur": "urd", "urdu": "urd",
    "ara": "ara", "ar": "ara", "arabic": "ara",
    "bho": "bho", "bhojpuri": "bho",
    "nep": "nep", "ne": "nep", "nepali": "nep",
    "spa": "spa", "es": "spa", "spanish": "spa",
    "ces": "ces", "cs": "ces", "czech": "ces",
    "chi": "chi", "zh": "chi", "chinese": "chi",
    "heb": "heb", "he": "heb", "hebrew": "heb",
    "por": "por", "pt": "por", "portuguese": "por",
    "rus": "rus", "ru": "rus", "russian": "rus",
    "fra": "fra", "fr": "fra", "french": "fra",
    "deu": "deu", "de": "deu", "german": "deu",
    "tha": "tha", "th": "tha", "thai": "tha",
    "pol": "pol", "pl": "pol", "polish": "pol",
}

DROP_LANG_CODES = {
    "tam", "tel", "mal", "kan", "mar", "pan", "guj", "ori", "asm", "bho", "kok",
    "urd", "ara", "nep", "spa", "ces", "chi", "heb", "por", "rus", "fra", "deu",
    "tha", "pol"
}

DROP_SUBSTRING_KEYWORDS = (
    "tamil", "telugu", "telegu", "malayalam", "malyalam", "kannada", "kanda", "marathi",
    "punjabi", "punjab", "gujarati", "gujrati", "odia", "oriya", "assamese", "assam",
    "bhojpuri", "bhojopuri", "bhejpur", "haryanvi", "rajasthani", "konkani", "gurbani", "gurbaani",
    "asianet", "kalaignar", "puthiya", "thanthi", "polimer", "jaya", "rajtv", "rajmusix",
    "rajnews", "suriya", "sunmusic", "sunnews", "ktv", "adithya", "isaiaruvi", "murasu",
    "makkal", "vaanavil", "peppers", "vendhar", "thalaa", "puyugam", "puthuyugam",
    "sathiyam", "nambikkai", "aaseervatham", "arputhar", "madha", "meialai", "thendral",
    "vasanth", "win tv", "captain tv", "imayam", "megatv", "moon tv", "moontv",
    "madhimugam", "mathimugam", "velicham", "valicham", "subintv", "marutam", "vanitha",
    "starmaa", "maatv", "etvtelugu", "etvandhra", "etvtelangana", "etvplus", "etvcinema",
    "etvlife", "etvabhiruchi", "etvbharat", "gemini", "sakshi", "abnandhra", "v6news",
    "10tv", "hmtv", "tnews", "ntvtelugu", "tv5news", "cvrnews", "mahaa", "prime9",
    "studiov", "visssa", "vissatv", "bhagyam", "chhayachitram", "pmc", "mojtv", "mojotv",
    "nijamtv", "subhavaartha", "shubhavartha",
    "mazhavil", "manorama", "mathrubhumi", "kairali", "flowers", "amrita", "twentyfour",
    "reportertv", "janamtv", "kaumudy", "jeevan", "safari", "harvest", "powervision",
    "pulari", "realnews", "swantham", "victers", "kappa", "jaihind", "shalom", "goodness",
    "mediaone", "keralavision", "shekinah",
    "udaya", "suvarna", "kasthuri", "publictv", "siri", "ashwaveega", "namma", "ayush",
    "sadvidya", "sarala", "dheeran", "mnadu",
    "pravah", "lokmat", "abpmajha", "saam", "fakt", "pudhari", "jaimaharashtra",
    "zee24taas", "topnews", "sahyadri", "awaazindia",
    "ptc", "chardikla", "pitaara", "mh1", "mhone", "akaal", "sangat", "5aab", "baallee",
    "balle", "dukhnivaran", "nanaksar", "namdhari", "rozana", "dailypost", "apnapunjab",
    "sada tv", "sadatv", "sanja", "sanjha", "ragni", "saang", "gtc", "livingindia",
    "fatehtv", "primeasia",
    "sandesh", "abpasmita", "vtv", "gstv", "mantavya", "newscapital", "tv13", "zee24kalak",
    "tarang", "sarthak", "kirano", "otv", "kanak", "kalinga", "prameya", "alankar",
    "nandighosha", "argus", "prarthana", "mbctv", "baiscope", "onepaschima",
    "rengoni", "jonack", "prag", "dy365", "pratidin", "ramdhenu", "hornbill",
    "quran", "sunnah", "makkah", "makka", "madina", "medina", "arabic",
    "humtv", "hummasala", "humsitaray", "arydigital", "arynews", "geotv", "geonews",
    "discoverpakistan", "discoverpikstan", "dunyanews", "8xm", "mbcbollywood", "urdu",
    "antena", "prima", "ocko", "paprika", "telestar", "realitatea", "spektrum",
    "stara", "starkefrauen", "handystar", "abai", "republica", "utv.iq", "utvrussian",
    "film+", "passionbollywood", "bollywoodclassic", "nusantara",
    "espanol", "español", "espanhol", "curiosidade", "ultratumba", "caraibes", "caraïbes",
    "schwammkopf", "magisch", "classico", "clássico",
    "afarin", "amou yazid", "pronto socorro", "quebrando o tabu", "tv investigação",
    "naturaleza salvaje", "méxico travel", "thai pbs", "poland", "iran independent",
    "omroep zeeland"
)

HOST_TEMP_COOLDOWN = {}
HOST_ISSUE_COUNTS = Counter()
HOST_COOLDOWN_LOCK = threading.Lock()
HOST_COOLDOWN_SECONDS = 900  # 15 mins temporary cool-down on repeated 401/403/429/timeout

HOST_SEMAPHORES = {}
HOST_SEM_LOCK = threading.Lock()




def get_memory_pressure_ratio():
    """Returns system memory usage ratio (0.0 to 1.0) on Linux runners to prevent OOM/network stalls."""
    try:
        mem_total = 0
        mem_avail = 0
        with open("/proc/meminfo", "r", encoding="utf-8") as mf:
            for ln in mf:
                if ln.startswith("MemTotal:"):
                    mem_total = int(ln.split()[1])
                elif ln.startswith("MemAvailable:"):
                    mem_avail = int(ln.split()[1])
                if mem_total and mem_avail:
                    break
        if mem_total > 0:
            return 1.0 - (mem_avail / mem_total)
    except Exception:
        pass
    return 0.0

def get_host_semaphore(host):
    h = (host or "default").lower()
    with HOST_SEM_LOCK:
        sem = HOST_SEMAPHORES.get(h)
        if sem is None:
            sem = threading.Semaphore(PER_HOST_MAX_CONCURRENCY)
            HOST_SEMAPHORES[h] = sem
        return sem


def is_host_in_cooldown(host):
    if not host:
        return False
    if host in DEAD_HOSTS:
        return True
    until = HOST_TEMP_COOLDOWN.get(host, 0.0)
    if until and time.time() < until:
        return True
    return False


def record_host_issue(host, reason_str=""):
    if not host:
        return
    low_r = (reason_str or "").lower()
    if any(k in low_r for k in ("401", "403", "429", "timeout", "timed out")):
        with HOST_COOLDOWN_LOCK:
            HOST_ISSUE_COUNTS[host] += 1
            if HOST_ISSUE_COUNTS[host] >= 4:
                HOST_TEMP_COOLDOWN[host] = time.time() + HOST_COOLDOWN_SECONDS


DEAD_HOSTS = set()
DEAD_HOST_LOCK = threading.Lock()
HOST_FAIL_COUNTS = Counter()

# ------------------------------------------------------------------ http
STRICT_SSL = os.getenv("STRICT_SSL", "0").strip().lower() in ("1", "true", "yes")
SSL_CTX = ssl.create_default_context()
if STRICT_SSL:
    SSL_CTX.check_hostname = True
    SSL_CTX.verify_mode = ssl.CERT_REQUIRED
else:
    SSL_CTX.check_hostname = False
    SSL_CTX.verify_mode = ssl.CERT_NONE
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/131.0.0.0 Safari/537.36")
PAY_UAS = (
    UA,
    "Dalvik/2.1.0 (Linux; Android 11) ExoPlayerLib/2.18.7",
)
HEADERS = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"}


def log(msg):
    print(msg, flush=True)


def http_get(url, headers=None, timeout=6, max_bytes=1_500_000):
    req = urllib.request.Request(url, headers=headers or HEADERS)
    with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as r:
        return r.read(max_bytes).decode("utf-8", errors="ignore")


# ------------------------------------------------------------------ EPG & Channel Intelligence (Official DB)
def fetch_official_channel_names():
    id_to_name = {}
    name_to_id = {}
    epg_channel_ids = set()
    try:
        raw = http_get("https://iptv-org.github.io/api/channels.json", timeout=20, max_bytes=60_000_000)
        channels = json.loads(raw)
        for ch in channels:
            cid = (ch.get("id") or "").strip()
            cname = (ch.get("name") or "").strip()
            if not cid or not cname:
                continue
            id_to_name[cid.lower()] = cname
            id_to_name[cid.split("@")[0].lower()] = cname
            ck = re.sub(r"[^a-z0-9\u0980-\u09ff]+", "", cname.lower())
            if ck and ck not in name_to_id:
                name_to_id[ck] = cid
            for alt_n in (ch.get("alt_names") or []):
                ak = re.sub(r"[^a-z0-9\u0980-\u09ff]+", "", str(alt_n).lower())
                if ak and ak not in name_to_id:
                    name_to_id[ak] = cid
        log(f"[ChannelIntel] iptv-org channels.json theke {len(id_to_name)} ti official name o {len(name_to_id)} ti auto-match alias load hoyeche.")
    except Exception as e:
        log(f"[ChannelIntel] channels.json fetch info: {e}")

    try:
        g_raw = http_get("https://iptv-org.github.io/api/guides.json", timeout=25, max_bytes=100_000_000)
        guides = json.loads(g_raw)
        for g in guides:
            gcid = (g.get("channel") or "").strip().lower()
            if gcid:
                epg_channel_ids.add(gcid)
                epg_channel_ids.add(gcid.split("@")[0])
        log(f"[ChannelIntel] iptv-org guides.json theke {len(epg_channel_ids)} ti EPG-enabled channel ID load hoyeche.")
    except Exception as e:
        log(f"[ChannelIntel] guides.json fetch info: {e}")

    return id_to_name, name_to_id, epg_channel_ids

def looks_like_random_id(token_str):
    s = re.sub(r"\s+", "", token_str or "")
    if len(s) < 9:
        return False
    has_digit = any(c.isdigit() for c in s)
    has_upper = any(c.isupper() for c in s)
    has_lower = any(c.islower() for c in s)
    if has_digit and has_upper and has_lower and len(s) >= 9:
        return True
    orig_no_space = (token_str or "").strip()
    if " " not in orig_no_space and len(s) >= 10:
        vowels = sum(1 for c in s.lower() if c in "aeiou")
        if vowels <= 1:
            return True
    return False


def clean_display_name(raw_name):
    if not raw_name:
        return "Unknown"
    s = raw_name.strip()
    if "#extvlcopt" in s.lower() or "http-user-agent" in s.lower() or "http-referrer" in s.lower():
        return "Unknown"
    s = re.sub(r"^\d+\s*[.\-_|:]\s*", "", s)
    s = re.sub(r"^\d{1,3}\s+(?=[A-Za-z])", "", s)
    s = re.sub(r"^(?:[A-Z]{2,5}\s*\|\s*|【[^】]+】\s*|[A-Z]{2,3}★\s*)", "", s)
    s = re.sub(r"[_#]\d+$", "", s)
    s = re.sub(r"\s*[\(\[](?:\d{3,4}[pi]|geo-?blocked|not\s*24/7|india|bangladesh|jago\s*bd|samsungtvplus|adaptive|multi-?lang|backup\s*\d*|opc\.\d+|nacional|[^a-zA-Z0-9]+)[\)\]]", "", s, flags=re.I)
    s = re.sub(r"[\U0001F1E6-\U0001F1FFⓈⒼ✅]+", "", s)
    s = re.sub(r"\s+", " ", s).strip(" -_|:")
    if looks_like_random_id(s):
        return "Unknown"
    if s.isupper() and len(s) > 4:
        s = s.title()
        for acr in ("Tv", "Hd", "Bbc", "Cnn", "Atn", "Rtv", "Ntv", "Btv", "Gtv", "Dbc", "Satv", "Hbo", "Axn", "Tlc", "Mtv", "Ndtv", "Abp", "Zee", "Pbs", "Nasa", "Espn", "Nfl", "Ufc", "Wwe"):
            s = re.sub(rf"\b{acr}\b", acr.upper(), s)
    return s or "Unknown"


# ------------------------------------------------------------------ URL converter & m3u parse


def extract_url_and_headers(raw_url):
    """Splits raw M3U/VLC pipe URL into (clean_url_with_query, user_agent, referer)."""
    if not raw_url:
        return "", "", ""
    ua_val, ref_val = "", ""
    if "|" in raw_url:
        u_part, extra = raw_url.split("|", 1)
        u_clean = clean_stream_url(u_part.strip())
        for part in extra.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                kl = k.strip().lower()
                if kl == "user-agent":
                    ua_val = v.strip()
                elif kl == "referer":
                    ref_val = v.strip()
        return u_clean, ua_val, ref_val
    return clean_stream_url(raw_url.strip()), "", ""


def build_stream_identity_fingerprint(raw_url):
    """
    Creates an Exact + Header-aware Stream Identity Fingerprint:
    - Preserves query parameters (e.g., ?token=ABC vs ?token=XYZ remain distinct)
    - Incorporates User-Agent & Referer so the same URL with different headers is never dropped
    """
    u_clean, ua_val, ref_val = extract_url_and_headers(raw_url)
    if not u_clean:
        return ""
    try:
        parsed = urllib.parse.urlparse(u_clean)
        scheme = (parsed.scheme or "https").lower()
        host = (parsed.netloc or "").lower().removeprefix("www.")
        path = re.sub(r"/+", "/", parsed.path or "/")
        query = f"?{parsed.query}" if parsed.query else ""
        exact_u = f"{scheme}://{host}{path}{query}"
    except Exception:
        exact_u = u_clean
    hdr_sig = f"|ua={ua_val.lower()}|ref={ref_val.lower()}" if (ua_val or ref_val) else ""
    return f"{exact_u}{hdr_sig}"


def canonicalize_stream_url(raw_url):
    """Returns header-aware exact URL identity so distinct tokens/headers are preserved."""
    return build_stream_identity_fingerprint(raw_url)


def clean_stream_url(url):
    """Cleans escape artifacts while preserving original URL & query/token intact."""
    if not url:
        return ""
    url = url.replace("\\u0026", "&").replace("\\/", "/")
    url = url.split("#")[0].strip().rstrip("\\").strip()
    return url


def generate_xtream_alt_candidate(url):
    """Generates an optional .m3u8 normalized variant for Xtream .ts URLs without overwriting the original."""
    if not url:
        return ""
    base_u, ua_val, ref_val = extract_url_and_headers(url)
    alt_u = ""
    if "output=ts" in base_u.lower():
        alt_u = re.sub(r"output=ts", "output=m3u8", base_u, flags=re.I)
    elif "output=mpegts" in base_u.lower():
        alt_u = re.sub(r"output=mpegts", "output=m3u8", base_u, flags=re.I)
    else:
        base_part = base_u.split("?")[0]
        m = XTREAM_NUM_RE.match(base_part)
        if m and not base_part.lower().endswith(".m3u8"):
            qs = ("?" + base_u.split("?", 1)[1]) if "?" in base_u else ""
            alt_u = f"{m.group(1)}.m3u8{qs}"
    if not alt_u or alt_u == base_u:
        return ""
    if ua_val or ref_val:
        parts = []
        if ua_val:
            parts.append(f"User-Agent={ua_val}")
        if ref_val:
            parts.append(f"Referer={ref_val}")
        return f"{alt_u}|{'&'.join(parts)}"
    return alt_u


def clean_tvg_id(raw_id):
    tid = (raw_id or "").strip()
    if not tid or tid.isdigit() or len(tid) <= 2:
        return ""
    return tid


def normalize_lang_code(raw_lang):
    if not raw_lang:
        return ""
    for token in re.split(r"[,;/\s-]+", raw_lang.strip().lower()):
        if token in ISO_LANG_MAP:
            return ISO_LANG_MAP[token]
    return raw_lang.strip().lower()[:3]


def detect_source_label(url, default_src="Web/Git"):
    low = url.lower()
    if "mjh.nz" in low or "apsattv.com" in low:
        return "FAST-TV"
    if "gitlab.com" in low:
        return "GitLab"
    if "codeberg.org" in low:
        return "Codeberg"
    if "bitbucket.org" in low:
        return "Bitbucket"
    if "huggingface.co" in low:
        return "HuggingFace"
    if any(p in low for p in ("pastebin.com", "rentry.co", "telegra.ph", "dpaste.org", "paste.ee")):
        return "WebPaste"
    if "gist.githubusercontent.com" in low:
        return "GitHub-Gist"
    if "github" in low:
        return "GitHub"
    return default_src


def parse_m3u(text, source):
    out, meta = [], None
    vlc_ua, vlc_ref = "", ""
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("#EXTINF"):
            def attr(k):
                m = re.search(rf'{k}="([^"]*)"', line, re.I)
                return m.group(1).strip() if m else ""
            raw_title = line.rsplit(",", 1)[-1].strip() if "," in line else ""
            if raw_title.startswith("#EXT"):
                raw_title = ""
            name = raw_title or attr("tvg-name") or "Unknown"
            raw_lang = attr("tvg-language") or attr("language")
            meta = {
                "name": name,
                "tvg_id": clean_tvg_id(attr("tvg-id")),
                "group": attr("group-title") or "Others",
                "lang": normalize_lang_code(raw_lang),
                "source": source,
                "radio_tag": bool(re.search(r'radio="true"', line, re.I))
            }
            vlc_ua, vlc_ref = "", ""
        elif line.startswith("#EXTVLCOPT:"):
            opt = line.split(":", 1)[1].strip()
            if opt.lower().startswith("http-user-agent="):
                val = opt.split("=", 1)[1].strip()
                val = re.sub(r"^#EXTVLCOPT:http-user-agent=", "", val, flags=re.I)
                vlc_ua = val
            elif opt.lower().startswith("http-referrer="):
                val = opt.split("=", 1)[1].strip()
                val = re.sub(r"^#EXTVLCOPT:http-referrer=", "", val, flags=re.I)
                vlc_ref = val
        elif meta and not line.startswith("#"):
            if re.match(r"^https?://", line):
                if "|" in line:
                    u_part, h_part = line.split("|", 1)
                    line = f"{clean_stream_url(u_part)}|{h_part.split('#')[0].strip()}"
                else:
                    line = clean_stream_url(line)
                    if vlc_ua or vlc_ref:
                        parts = []
                        if vlc_ua:
                            parts.append(f"User-Agent={vlc_ua}")
                        if vlc_ref:
                            parts.append(f"Referer={vlc_ref}")
                        line = f"{line}|{'&'.join(parts)}"
                meta["url"] = line
                out.append(meta)
            meta = None
            vlc_ua, vlc_ref = "", ""
    return out




# ------------------------------------------------------------------ Advanced Channel Discovery Engine (Zero Paid API)
GITHUB_DISCOVERY_QUERIES = [
    "iptv bangladesh m3u8",
    "bdix iptv m3u",
    "bangla tv m3u8",
    "kolkata bangla iptv m3u",
    "hindi tv m3u8",
    "indian iptv m3u8",
    "sports live m3u8 iptv",
    "english movies live m3u8",
    "samsung tv plus m3u8",
    "pluto tv m3u8",
    "fast tv m3u8",
    "live tv playlist m3u8 2026",
]

REGIONAL_SEED_REPOS = [
    ("iptv-org", "iptv", "master"),
    ("Free-TV", "IPTV", "master"),
    ("saeidrahmanbd", "BDIX-IPTV", "main"),
    ("abusaeeidx", "Mrgify-BDIX-IPTV", "main"),
    ("time2shine", "Rokon-IPTV", "main"),
]


def load_discovery_state():
    default_state = {
        "known_repositories": [],
        "known_playlists": [],
        "known_endpoints": [],
        "known_sources": [],
        "known_domains": [],
        "known_channel_keys": [],
        "query_cursor": 0,
        "daily_history": {},
    }
    if not DISCOVERY_STATE_FILE.exists():
        return default_state
    try:
        data = json.loads(DISCOVERY_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            for k, v in default_state.items():
                data.setdefault(k, list(v) if isinstance(v, list) else (dict(v) if isinstance(v, dict) else v))
            return data
    except Exception:
        pass
    return default_state


def save_discovery_state(state):
    try:
        state["known_repositories"] = list(dict.fromkeys(state.get("known_repositories", [])))
        state["known_playlists"] = list(dict.fromkeys(state.get("known_playlists", [])))
        state["known_endpoints"] = list(dict.fromkeys(state.get("known_endpoints", [])))
        state["known_sources"] = list(dict.fromkeys(state.get("known_sources", [])))
        state["known_domains"] = list(dict.fromkeys(state.get("known_domains", [])))
        state["known_channel_keys"] = list(dict.fromkeys(state.get("known_channel_keys", [])))
        tmp_p = DISCOVERY_STATE_FILE.with_suffix(".tmp")
        tmp_p.write_text(json.dumps(state), encoding="utf-8")
        tmp_p.replace(DISCOVERY_STATE_FILE)
    except Exception as e:
        log(f"[DiscoveryState] Save warning: {e}")


def discover_github_public_playlists(known_sources_set, state):
    """
    GitHub Auto Scanner (Free GitHub REST API, rate-limit safe):
    Rotates 3 search queries per run to discover new public IPTV repositories & raw M3U/M3U8 playlists
    without exhausting GitHub Actions free limits.
    """
    discovered_urls = []
    h = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"

    cursor = int(state.get("query_cursor", 0) or 0)
    batch_queries = [
        GITHUB_DISCOVERY_QUERIES[(cursor + i) % len(GITHUB_DISCOVERY_QUERIES)]
        for i in range(3)
    ]
    state["query_cursor"] = (cursor + 3) % len(GITHUB_DISCOVERY_QUERIES)

    for q_str in batch_queries:
        try:
            q_enc = urllib.parse.quote(q_str)
            api_url = f"https://api.github.com/search/repositories?q={q_enc}&sort=updated&order=desc&per_page=12"
            resp = json.loads(http_get(api_url, headers=h, timeout=10, max_bytes=1_000_000))
            for repo_item in (resp.get("items") or [])[:10]:
                full_name = (repo_item.get("full_name") or "").strip()
                default_branch = (repo_item.get("default_branch") or "main").strip()
                if not full_name:
                    continue
                for fname in ("playlist.m3u", "playlist.m3u8", "index.m3u", "index.m3u8", "tv.m3u", "bd.m3u", "bangla.m3u", "in.m3u", "hindi.m3u", "sports.m3u"):
                    raw_cand = f"https://raw.githubusercontent.com/{full_name}/{default_branch}/{fname}"
                    if raw_cand not in known_sources_set:
                        discovered_urls.append(raw_cand)
        except Exception as e:
            log(f"[GitHubScanner] query '{q_str}' info: {type(e).__name__}")

    return list(dict.fromkeys(discovered_urls))[:120]


def expand_channels_from_discovered_domains(alive_candidates, known_domains_set):
    """
    Channel Expansion Engine & Domain Discovery:
    Identifies newly discovered active streaming domains/broadcasters and probes standard sibling
    playlist/index paths on those domains to uncover alternative streams & regional channels.
    """
    expanded = []
    new_domains = set()
    domain_sample_paths = defaultdict(list)

    for c in alive_candidates:
        u = c.get("url", "").split("|")[0].strip()
        if not u.startswith("http"):
            continue
        parsed = urllib.parse.urlparse(u)
        dom = parsed.netloc.lower()
        if not dom or dom in DEAD_HOSTS:
            continue
        if dom not in known_domains_set:
            new_domains.add(dom)
        domain_sample_paths[dom].append((c, parsed))

    # Probe up to 25 newly discovered domains for sibling playlists
    for dom in list(new_domains)[:25]:
        samples = domain_sample_paths.get(dom, [])
        if not samples:
            continue
        sample_ch, parsed = samples[0]
        base_root = f"{parsed.scheme}://{parsed.netloc}"
        for probe_path in ("/playlist.m3u8", "/index.m3u8", "/live/playlist.m3u8", "/channels.m3u"):
            probe_url = base_root + probe_path
            expanded.append({
                "name": sample_ch.get("name", dom),
                "url": probe_url,
                "tvg_id": "",
                "group": sample_ch.get("group", "Others"),
                "lang": sample_ch.get("lang", ""),
                "source": "DomainExpansion",
            })

    return expanded, new_domains



# ------------------------------------------------------------------ Regional Priority & Historical Discovery Comparison
REGIONAL_PRIORITY_KEYWORDS = (
    "bangladesh", "bdix", "bangla", "bengali", "kolkata", "calcutta",
    "jagobd", "aynaott", "hindi", "bollywood", "india", "indian",
    "sports", "cricket", "football", "kids", "cartoon", "animation",
    "movie", "movies", "music", "documentary", "news"
)


def regional_discovery_score(candidate):
    """Gives priority weight to Bangladesh, India/Bangla/Hindi, and core entertainment/sports/kids/informative feeds."""
    txt = f"{candidate.get('name', '')} {candidate.get('group', '')} {candidate.get('url', '')} {candidate.get('source', '')}".lower()
    score = 0
    for kw in ("bangladesh", "bdix", "jagobd", "aynaott", ".bd"):
        if kw in txt:
            score += 30
    for kw in ("bangla", "bengali", "kolkata", "calcutta", "hindi", "india", ".in"):
        if kw in txt:
            score += 20
    for kw in ("sports", "cricket", "football", "kids", "cartoon", "movie", "movies", "music", "documentary"):
        if kw in txt:
            score += 10
    return score


def compare_with_historical_discovery(alive_channels, discovery_state):
    """Compares currently active channels against historical discovery database to tag brand-new channels."""
    hist_keys = set(discovery_state.get("known_channel_keys", []))
    new_ch_items = []
    returning_ch_items = []
    for ch in alive_channels:
        ck = norm(ch.get("name", ""))
        if not ck:
            continue
        if ck not in hist_keys:
            ch["is_brand_new_channel"] = True
            new_ch_items.append(ch)
        else:
            ch["is_brand_new_channel"] = False
            returning_ch_items.append(ch)
    return new_ch_items, returning_ch_items



# ------------------------------------------------------------------ Phase 1 & Phase 2: Maximum Collection + Multi-Source Backup/Recovery
def build_two_phase_database_and_backups(items, alive_channels, discovery_state):
    """
    Phase 1 (Maximum Collection): Stores all discovered streams in `all_discovered_streams` without deleting offline URLs.
    Phase 2 (Intelligent Verification & Backup Registry): Builds `active_channels` and `backup_and_recovery`
    lists, plus per-channel source status (`ACTIVE` / `OFFLINE`, `total_sources`, `active_sources`).
    """
    now_str = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())

    # 1. All Discovered registry (persistent across runs; never wipes offline URLs)
    prev_discovered = discovery_state.get("all_discovered_streams") or {}
    if not isinstance(prev_discovered, dict):
        prev_discovered = {}

    alive_url_set = {
        clean_stream_url(c.get("url", "").split("|")[0].strip())
        for c in alive_channels
        if c.get("url")
    }

    for c in items:
        clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
        if not clean_u:
            continue
        is_act = clean_u in alive_url_set or bool(c.get("alive"))
        prev_rec = prev_discovered.get(clean_u) or {}
        prev_discovered[clean_u] = {
            "name": c.get("name") or prev_rec.get("name") or "Unknown",
            "group": c.get("group") or prev_rec.get("group") or "Others",
            "source": c.get("source") or prev_rec.get("source") or "Unknown",
            "status": "ACTIVE" if is_act else "OFFLINE",
            "last_seen": now_str if is_act else prev_rec.get("last_seen", now_str),
            "last_checked": now_str,
        }

    # Keep bounded so state stays fast (< 2 MB)
    if len(prev_discovered) > 15000:
        kept_keys = list(prev_discovered.keys())[-15000:]
        prev_discovered = {k: prev_discovered[k] for k in kept_keys}

    discovery_state["all_discovered_streams"] = prev_discovered

    # 2. Per-channel source map (Primary + Backups with ACTIVE / OFFLINE status)
    channel_sources_map = defaultdict(list)
    seen_ch_url = defaultdict(set)

    # First add alive (Primary + Backup) entries
    for c in alive_channels:
        base_nm = re.sub(r"\s*\(Backup\s*\d+\)$", "", c.get("name", ""), flags=re.I).strip()
        ck = norm(base_nm) or base_nm.lower()
        clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
        if not ck or not clean_u or clean_u in seen_ch_url[ck]:
            continue
        seen_ch_url[ck].add(clean_u)
        role = "Primary" if c.get("is_primary", True) else f"Backup {c.get('backup_index', 1)}"
        channel_sources_map[ck].append({
            "channel_name": base_nm,
            "role": role,
            "source": c.get("source", "Unknown"),
            "url": clean_u,
            "status": "ACTIVE",
            "quality_score": c.get("quality_score", 0.0),
        })

    # Also attach known offline/backup URLs for the same channel from items/all_discovered_streams
    for c in items:
        base_nm = re.sub(r"\s*\(Backup\s*\d+\)$", "", c.get("name", ""), flags=re.I).strip()
        ck = norm(base_nm) or base_nm.lower()
        clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
        if not ck or not clean_u or clean_u in seen_ch_url[ck]:
            continue
        seen_ch_url[ck].add(clean_u)
        b_idx = len([x for x in channel_sources_map[ck] if x["role"] != "Primary"]) + 1
        channel_sources_map[ck].append({
            "channel_name": base_nm,
            "role": f"Backup {b_idx}",
            "source": c.get("source", "Unknown"),
            "url": clean_u,
            "status": "ACTIVE" if c.get("alive") else "OFFLINE",
            "quality_score": 0.0,
        })

    channel_source_summary = {}
    backup_and_recovery_list = []

    for ck, src_list in channel_sources_map.items():
        # Ensure at most one Primary and ordered Backups
        prim = [s for s in src_list if s["role"] == "Primary"]
        bkps = [s for s in src_list if s["role"] != "Primary"]
        if not prim and bkps:
            bkps[0]["role"] = "Primary"
            prim = [bkps[0]]
            bkps = bkps[1:]
        ordered = (prim[:1] + bkps[:MAX_BACKUPS_PER_CHANNEL])
        for idx, item in enumerate(ordered):
            item["role"] = "Primary" if idx == 0 else f"Backup {idx}"
            if idx > 0 or item["status"] != "ACTIVE":
                backup_and_recovery_list.append(item)

        act_cnt = sum(1 for s in ordered if s["status"] == "ACTIVE")
        disp_name = ordered[0]["channel_name"] if ordered else ck
        channel_source_summary[disp_name] = {
            "total_sources": len(ordered),
            "active_sources": act_cnt,
            "sources": [
                {"slot": s["role"], "source": s["source"], "status": s["status"]}
                for s in ordered
            ],
        }

    discovery_state["backup_and_recovery"] = backup_and_recovery_list
    save_discovery_state(discovery_state)

    return {
        "all_discovered_count": len(prev_discovered),
        "active_channels_count": len(alive_channels),
        "backup_and_recovery_count": len(backup_and_recovery_list),
        "channel_source_summary": channel_source_summary,
    }

# ------------------------------------------------------------------ scrapers
def extract_ayna_stream_url(payload):
    if not isinstance(payload, dict):
        return ""
    rec = payload.get("record") if isinstance(payload.get("record"), dict) else payload
    if not isinstance(rec, dict):
        return ""
    for k in ("stream_url", "hls", "m3u8", "url", "play_url", "playback_url"):
        val = rec.get(k)
        if isinstance(val, str) and val.startswith("http"):
            return val
    streams = rec.get("streams")
    if isinstance(streams, list):
        for st in streams:
            if isinstance(st, dict):
                for k in ("url", "stream_url", "hls", "m3u8"):
                    val = st.get(k)
                    if isinstance(val, str) and val.startswith("http"):
                        return val
            elif isinstance(st, str) and st.startswith("http"):
                return st
    so = rec.get("stream")
    if isinstance(so, dict):
        for k in ("url", "stream_url", "hls", "m3u8"):
            val = so.get(k)
            if isinstance(val, str) and val.startswith("http"):
                return val
    elif isinstance(so, str) and so.startswith("http"):
        return so
    return ""



# ------------------------------------------------------------------ TESTBOT V4: Deep Discovery, Domain Intelligence, Identity & Multi-Level Validation
DISCOVERY_DB_FILE = Path("discovery_channels_db.json")
REGIONAL_DB_FILE = Path("regional_channels_db.json")
CHANNEL_IDENTITY_FILE = Path("channel_identity_registry.json")
VERSIONED_PLAYLISTS_DIR = Path("playlist_versions")
DEEP_REPO_SCAN_CAP = int(os.getenv("DEEP_REPO_SCAN_CAP", "25"))


def classify_multi_level_stream_status(raw_url, ok, reason, kbps, lat):
    """Maps validation results to clear multi-level stream status codes."""
    if ok:
        if kbps >= 60.0 and lat <= 2.2:
            return "PLAYABLE_STABLE"
        return "PLAYABLE_LOW_SPEED_OR_LATENCY"
    low_r = (reason or "").lower()
    if "401" in low_r or "403" in low_r or "auth" in low_r or "login" in low_r:
        return "AUTH_REQUIRED"
    if "drm" in low_r or "widevine" in low_r or "playready" in low_r or "sample-aes" in low_r:
        return "DRM_PROTECTED"
    if "geo" in low_r or "451" in low_r:
        return "GEO_RESTRICTED"
    if "timeout" in low_r or "429" in low_r or "cooling" in low_r or "connect:" in low_r:
        return "TEMPORARY_FAILURE"
    if "hls" in low_r or "m3u8" in low_r or "mpd" in low_r or "endlist" in low_r:
        return "MANIFEST_OR_SEGMENT_INVALID"
    return "HTTP_OR_STREAM_UNREACHABLE"


def deep_scan_github_repositories(state, gh_pause=None, max_repos=DEEP_REPO_SCAN_CAP):
    """
    Phase 2 Deep Repository Scanner:
    - Recursively scans repo git trees for .m3u, .m3u8, .json, .txt playlist files
    - Tracks scanned repos & branch/tree SHAs so unchanged repos aren't re-scanned blindly
    - Rotates queries based on GitHub API rate-limit/pause state
    """
    if gh_pause and time.time() < gh_pause.get("until", 0.0):
        return []
    if not GITHUB_TOKEN and os.getenv("ENABLE_GITHUB_DEEP_SCAN", "1").strip().lower() in ("0", "false", "no"):
        return []

    h = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"

    repo_meta = state.get("repo_scan_meta") or {}
    if not isinstance(repo_meta, dict):
        repo_meta = {}

    candidate_repos = []
    for owner, repo, br in REGIONAL_SEED_REPOS:
        candidate_repos.append((f"{owner}/{repo}", br))
    for r_full in (state.get("known_repositories") or [])[-120:]:
        if "/" in r_full:
            candidate_repos.append((r_full, "main"))

    cursor = int(state.get("deep_repo_cursor", 0) or 0)
    total_c = len(candidate_repos)
    selected = []
    if total_c > 0:
        for i in range(min(max_repos, total_c)):
            selected.append(candidate_repos[(cursor + i) % total_c])
        state["deep_repo_cursor"] = (cursor + max_repos) % total_c

    found_raw_urls = []
    playlist_ext_re = re.compile(r"(?:playlist|channels?|live|tv|iptv|bd|bangla|hindi|sports?|movies?|kids?).*\.(?:m3u8?|json|txt)$", re.I)

    for full_name, br in selected:
        if gh_pause and time.time() < gh_pause.get("until", 0.0):
            break
        try:
            tree_url = f"https://api.github.com/repos/{full_name}/git/trees/{urllib.parse.quote(br)}?recursive=1"
            raw_t = http_get(tree_url, headers=h, timeout=10, max_bytes=2_000_000)
            tree_data = json.loads(raw_t)
            tree_sha = str(tree_data.get("sha") or "")
            prev_m = repo_meta.get(full_name) or {}
            if tree_sha and prev_m.get("tree_sha") == tree_sha:
                continue

            matched_paths = 0
            for node in (tree_data.get("tree") or []):
                if node.get("type") != "blob":
                    continue
                p_str = (node.get("path") or "").strip()
                if not p_str:
                    continue
                low_p = p_str.lower()
                if low_p.endswith((".m3u", ".m3u8")) or playlist_ext_re.search(low_p):
                    q_path = urllib.parse.quote(p_str)
                    raw_u = f"https://raw.githubusercontent.com/{full_name}/{br}/{q_path}"
                    found_raw_urls.append(raw_u)
                    matched_paths += 1
                    if matched_paths >= 12:
                        break

            repo_meta[full_name] = {
                "branch": br,
                "tree_sha": tree_sha,
                "last_scanned_ts": int(time.time()),
                "matched_files": matched_paths,
            }
        except urllib.error.HTTPError as e:
            if e.code in (403, 429) and gh_pause is not None:
                gh_pause["until"] = time.time() + 45
                break
        except Exception:
            continue

    if len(repo_meta) > 500:
        keep_keys = list(repo_meta.keys())[-500:]
        repo_meta = {k: repo_meta[k] for k in keep_keys}
    state["repo_scan_meta"] = repo_meta
    return list(dict.fromkeys(found_raw_urls))


def discover_domain_intelligence_endpoints(alive_candidates, state):
    """
    Phase 2 Domain Intelligence Engine:
    - Probes common playlist/JSON catalog/sitemap/API paths on active domains
    - Reuses endpoint paths that previously yielded streams
    """
    learned_paths = list(dict.fromkeys(
        (state.get("learned_endpoint_paths") or []) + [
            "/playlist.m3u8", "/index.m3u8", "/live/playlist.m3u8", "/channels.m3u",
            "/channels.json", "/streams.json", "/live.json", "/sitemap.xml",
            "/api/channels", "/api/live", "/api/v1/channels",
        ]
    ))[:24]

    domains = []
    seen_d = set()
    for c in alive_candidates:
        u = (c.get("url") or "").split("|", 1)[0].strip()
        if not u.startswith("http"):
            continue
        parsed = urllib.parse.urlparse(u)
        dom = (parsed.netloc or "").lower()
        if dom and dom not in seen_d and not is_host_in_cooldown(dom):
            seen_d.add(dom)
            domains.append((f"{parsed.scheme or 'https'}://{dom}", dom))

    discovered_eps = []
    for base_root, dom in domains[:20]:
        for pth in learned_paths[:8]:
            discovered_eps.append((dom, f"{base_root}{pth}"))
    return discovered_eps


def save_v4_databases_and_identities(all_items, alive_channels, discovery_state):
    """
    Phase 4 Databases & Channel Identity Engine:
    - Discovery DB: stores all discovered channels (offline, active, unknown, blocked) without deletion
    - Regional DB: groups channels by inferred language/region
    - Channel Identity Registry: unifies same channel across aliases/URLs/headers
    """
    now_str = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
    alive_set = {build_stream_identity_fingerprint(c.get("url", "")) for c in alive_channels if c.get("url")}

    disc_db = {}
    if DISCOVERY_DB_FILE.exists():
        try:
            loaded = json.loads(DISCOVERY_DB_FILE.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                disc_db = loaded
        except Exception:
            disc_db = {}

    regional_db = defaultdict(list)
    identity_map = defaultdict(lambda: {"canonical_name": "", "aliases": set(), "streams": [], "groups": set()})

    for item in all_items:
        fp = build_stream_identity_fingerprint(item.get("url", ""))
        if not fp:
            continue
        is_act = fp in alive_set or bool(item.get("alive"))
        status_tag = classify_multi_level_stream_status(
            item.get("url", ""),
            is_act,
            item.get("reason", ""),
            float(item.get("kbps") or 0.0),
            float(item.get("latency") or 0.0),
        )
        grp = item.get("group") or "Unknown"
        nm = clean_display_name(item.get("name") or "Unknown")
        ck = norm(nm) or nm.lower()

        disc_db[fp] = {
            "name": nm,
            "canonical_key": ck,
            "group": grp,
            "source": item.get("source") or "Unknown",
            "status": "ACTIVE" if is_act else "OFFLINE",
            "validation_state": status_tag,
            "last_seen": now_str if is_act else (disc_db.get(fp, {}).get("last_seen") or now_str),
            "updated_at": now_str,
        }

        if len(regional_db[grp]) < 1500:
            regional_db[grp].append({
                "name": nm,
                "url": item.get("url", ""),
                "source": item.get("source") or "Unknown",
                "status": "ACTIVE" if is_act else "OFFLINE",
            })

        if ck:
            id_rec = identity_map[ck]
            if not id_rec["canonical_name"] or len(nm) > len(id_rec["canonical_name"]):
                id_rec["canonical_name"] = nm
            id_rec["aliases"].add(item.get("name") or nm)
            id_rec["groups"].add(grp)
            if len(id_rec["streams"]) < 30:
                id_rec["streams"].append({
                    "url": item.get("url", ""),
                    "source": item.get("source") or "Unknown",
                    "status": "ACTIVE" if is_act else "OFFLINE",
                })

    if len(disc_db) > 25000:
        kept = list(disc_db.keys())[-25000:]
        disc_db = {k: disc_db[k] for k in kept}

    tmp_d = DISCOVERY_DB_FILE.with_suffix(".tmp")
    tmp_d.write_text(json.dumps(disc_db, indent=2), encoding="utf-8")
    tmp_d.replace(DISCOVERY_DB_FILE)

    tmp_r = REGIONAL_DB_FILE.with_suffix(".tmp")
    tmp_r.write_text(json.dumps(dict(regional_db), indent=2), encoding="utf-8")
    tmp_r.replace(REGIONAL_DB_FILE)

    serialized_ids = {
        k: {
            "canonical_name": v["canonical_name"],
            "aliases": sorted(v["aliases"])[:15],
            "groups": sorted(v["groups"]),
            "streams_count": len(v["streams"]),
            "streams": v["streams"],
        }
        for k, v in list(identity_map.items())[:8000]
    }
    tmp_i = CHANNEL_IDENTITY_FILE.with_suffix(".tmp")
    tmp_i.write_text(json.dumps(serialized_ids, indent=2), encoding="utf-8")
    tmp_i.replace(CHANNEL_IDENTITY_FILE)


def archive_versioned_playlist_and_verify(alive_channels):
    """
    Phase 5 Versioned Backup & Sanity Verification:
    - Archives a timestamped playlist snapshot & keeps latest 7 versions
    - Runs sanity assertions on output playlist structure
    """
    if not OUTPUT.exists() or OUTPUT.stat().st_size < 50:
        return False
    txt = OUTPUT.read_text(encoding="utf-8", errors="ignore")
    if "#EXTM3U" not in txt or "#EXTINF" not in txt:
        return False
    try:
        VERSIONED_PLAYLISTS_DIR.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S", time.gmtime())
        snap_p = VERSIONED_PLAYLISTS_DIR / f"playlist_{stamp}.m3u"
        snap_p.write_text(txt, encoding="utf-8")
        old_snaps = sorted(VERSIONED_PLAYLISTS_DIR.glob("playlist_*.m3u"))
        for old_f in old_snaps[:-7]:
            old_f.unlink(missing_ok=True)
    except Exception:
        pass
    return True

def scrape_aynaott():
    base = "https://web.aynaott.com"
    header_variants = [
        {
            "User-Agent": UA,
            "Accept": "application/json, text/plain, */*",
            "Origin": base,
            "Referer": f"{base}/",
            "X-Tenant-Id": "019dd92f-107c-7056-9e79-e5233f6e51d9",
            "Cache-Control": "no-cache",
        },
        {
            "User-Agent": UA,
            "Accept": "application/json, text/plain, */*",
            "Origin": base,
            "Referer": f"{base}/",
            "Cache-Control": "no-cache",
        },
    ]

    catalog, seen = [], set()
    active_h = header_variants[0]

    for h in header_variants:
        temp_cat, temp_seen = [], set()
        ok_any = False
        for page in range(1, 25):
            try:
                raw_txt = http_get(f"{base}/api/v5/catalog/contents?type=live-tvs&per_page=100&page={page}",
                                   headers=h, timeout=10)
                data = json.loads(raw_txt)
            except Exception as e:
                log(f"[AynaOTT] catalog page {page} error: {type(e).__name__}: {e}")
                break
            recs = (
                data.get("records")
                or data.get("data")
                or data.get("items")
                or (data.get("result", {}).get("records") if isinstance(data.get("result"), dict) else [])
                or []
            )
            if not recs:
                if page == 1:
                    log(f"[AynaOTT] page 1 empty/unexpected keys: {list(data.keys()) if isinstance(data, dict) else type(data).__name__}")
                break
            ok_any = True
            for r in recs:
                if not isinstance(r, dict):
                    continue
                s = str(r.get("slug") or r.get("id") or r.get("content_id") or "").strip()
                if s and s not in temp_seen:
                    temp_seen.add(s)
                    temp_cat.append(r)
            if len(recs) < 100:
                break
        if temp_cat:
            catalog = temp_cat
            seen = temp_seen
            active_h = h
            break
        if ok_any:
            break

    log(f"[AynaOTT] catalog: {len(catalog)}")
    if not catalog:
        return []

    sample_err = []

    def one(item):
        slug = str(item.get("slug") or item.get("id") or item.get("content_id") or "").strip()
        title = (item.get("title") or item.get("name") or slug).strip()
        direct_url = extract_ayna_stream_url(item)
        if direct_url:
            return {
                "name": title,
                "url": clean_stream_url(direct_url),
                "tvg_id": f"aynaott-{slug}",
                "group": "Others",
                "lang": "",
                "source": "AynaOTT"
            }
        if not slug:
            return None
        for ep in (f"{base}/api/v5/browse/live-tvs/{slug}", f"{base}/api/v5/contents/{slug}"):
            try:
                d = json.loads(http_get(ep, headers=active_h, timeout=6))
                url = extract_ayna_stream_url(d)
                if url:
                    return {
                        "name": title,
                        "url": clean_stream_url(url),
                        "tvg_id": f"aynaott-{slug}",
                        "group": "Others",
                        "lang": "",
                        "source": "AynaOTT"
                    }
            except Exception as e:
                if len(sample_err) < 3:
                    sample_err.append(f"{slug}: {type(e).__name__}: {e}")
        return None

    res = []
    with ThreadPoolExecutor(max_workers=25) as ex:
        for f in as_completed([ex.submit(one, i) for i in catalog]):
            r = f.result()
            if r:
                res.append(r)
    log(f"[AynaOTT] stream URL: {len(res)}")
    if not res and sample_err:
        log(f"[AynaOTT] sample browse errors: {sample_err}")
    return res


def format_jagobd_url(raw):
    if not raw:
        return ""
    raw = urllib.parse.unquote(str(raw)).replace("\\/", "/").split("#")[0].strip().strip("\'\"`")
    if raw.startswith("//"):
        raw = "https:" + raw
    try:
        parsed = urllib.parse.urlparse(raw)
        qs = urllib.parse.parse_qs(parsed.query)
        for qk in ("url", "src", "stream", "file", "hls", "m3u8", "play"):
            if qk in qs and qs[qk]:
                cand_q = urllib.parse.unquote(qs[qk][0]).strip()
                if ".m3u8" in cand_q or ".stream" in cand_q or cand_q.startswith("http"):
                    raw = cand_q
                    break
    except Exception:
        pass
    try:
        parts = [p for p in urllib.parse.urlparse(raw).path.lstrip("/").split("/") if p]
        if len(parts) >= 2 and any(x in raw.lower() for x in (".m3u8", ".stream")):
            return f"https://app24.jagobd.com.bd/{parts[0]}/{'/'.join(parts[1:])}"
    except Exception:
        pass
    clean = raw.split("|")[0]
    parts = [p for p in clean.split("/") if p]
    for i, p in enumerate(parts):
        if ".m3u8" in p or ".stream" in p:
            if i >= 2:
                return f"https://app24.jagobd.com.bd/{parts[i-1]}/{'/'.join(parts[i:])}"
            break
    return clean


def _unpack_js_eval(text_blob):
    """Unpacks Dean Edwards style `eval(function(p,a,c,k,e,d){...}('...',a,c,'...'.split('|')))` if present."""
    unpacked_chunks = []
    for p_str, a_str, c_str, k_str in re.findall(
            r"eval\(function\(p,a,c,k,e,[dr]\)\{.*?\}\(\s*[\x27\"](.*?)[\x27\"]\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*[\x27\"](.*?)[\x27\"]\.split\(\s*[\x27\"]\|[\x27\"]\s*\)",
            text_blob, re.S | re.I):
        try:
            words = k_str.split("|")
            base = int(a_str)
            count = int(c_str)
            if base <= 1 or count > 5000:
                continue

            def _to_base(num, b):
                chars = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
                if num == 0:
                    return "0"
                out_s = ""
                while num > 0:
                    out_s = chars[num % b] + out_s
                    num //= b
                return out_s

            sym_map = {}
            for idx in range(count - 1, -1, -1):
                tok = _to_base(idx, base)
                sym_map[tok] = words[idx] if idx < len(words) and words[idx] else tok

            def _sub_tok(m):
                return sym_map.get(m.group(0), m.group(0))

            decoded = re.sub(r"\b[0-9a-zA-Z]+\b", _sub_tok, p_str)
            unpacked_chunks.append(decoded)
        except Exception:
            pass
    return "\n".join(unpacked_chunks)


def extract_jagobd_streams_from_text(text_blob):
    found = []
    if not text_blob:
        return found

    unpacked = _unpack_js_eval(text_blob)
    combined = f"{text_blob}\n{unpacked}"

    unescaped = (
        urllib.parse.unquote(combined)
        .replace("\\/", "/")
        .replace("\\u0026", "&")
        .replace("&amp;", "&")
    )

    for _fn, arr in re.findall(
            r"function\s+\w+\s*\([^)]*\)\s*\{[^\}]*?return\s*\(?\s*\[([^\]]+)\]\s*\.join\(\s*[\x27\"`][^\x27\"`]*[\x27\"`]\s*\)\s*\)?",
            unescaped, re.S | re.I):
        val = "".join(x.strip().strip('\'"`') for x in arr.split(",")).strip()
        if ".m3u8" in val or ".stream" in val:
            found.append(val)

    for _key, m_val in re.findall(
            r"""(?:file|source|src|stream(?:_?url)?|hls|m3u8|data-src|data-stream|data-url|data-hls)\s*[:=]\s*[\x27\"`]((?:https?:)?//[^\x27\"`\s]+?(?:\.m3u8|\.stream)(?:[^\x27\"`\s]*)?)[\x27\"`]""",
            unescaped, re.I):
        found.append(m_val.strip())

    for m_url in re.findall(
            r"(?:https?:)?//[^\s\x27\"<>\`\\)]+?(?:\.m3u8|\.stream)(?:\?[^\s\x27\"<>\`\\)]*)?",
            unescaped, re.I):
        found.append(m_url.strip())

    for b64 in re.findall(r"[A-Za-z0-9+/=]{24,}", unescaped):
        try:
            import base64
            dec = base64.b64decode(b64 + "===", validate=False).decode("utf-8", errors="ignore")
            for sub_u in re.findall(r"(?:https?:)?//[^\s\x27\"<>\`\\)]+?(?:\.m3u8|\.stream)(?:\?[^\s\x27\"<>\`\\)]*)?", dec, re.I):
                found.append(sub_u.strip())
        except Exception:
            pass

    return list(dict.fromkeys(found))


def scrape_jagobd():
    cands = []
    home_headers = {
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9,bn;q=0.8",
    }
    try:
        html = http_get("https://www.jagobd.com/", headers=home_headers, timeout=12, max_bytes=3_000_000)
        skip = [
            "/category", "/tag", "/contact", "/about", "/privacy", "/page", "/wp-", "/feed",
            "/disclaimer", "dmca", "terms", "advertise", "copyright", "author", "search"
        ]
        seen = set()
        for url, attrs, inner_html in re.findall(
                r"<a\s+[^>]*href=[\x27\"](https?://(?:www\.)?jagobd\.com/[^\x27\"#?]+)[\x27\"]([^>]*)>(.*?)</a>",
                html, re.S | re.I):
            content = f"{attrs} {inner_html}"
            url = url.rstrip("/")
            low_u = url.lower()
            if url in seen or any(x in low_u for x in skip):
                continue
            path_parts = [p for p in urllib.parse.urlparse(url).path.strip("/").split("/") if p]
            if not path_parts:
                continue
            seen.add(url)
            alt = re.search(r"alt=[\x27\"]([^\x27\"]+)[\x27\"]", content, re.I)
            ttl = re.search(r"title=[\x27\"]([^\x27\"]+)[\x27\"]", content, re.I)
            txt_only = re.sub(r"<[^>]+>", " ", content)
            txt_only = re.sub(r"\s+", " ", txt_only).strip()
            slug = path_parts[-1]
            raw = (
                (alt.group(1).strip() if alt and alt.group(1).strip() else "")
                or (ttl.group(1).strip() if ttl and ttl.group(1).strip() else "")
                or (txt_only if 2 <= len(txt_only) <= 45 else "")
                or slug
            ).strip()
            nm = re.sub(r"\s*(?:Live|Online|TV Live|Bangla TV|Live TV|Channel)\s*$", "", raw, flags=re.I).strip()
            nm = re.sub(r"[-_]+", " ", nm).strip().title()
            nm = re.sub(r"\bTv\b", "TV", nm)
            cands.append({
                "slug": slug,
                "url": url,
                "name": nm or slug.replace("-", " ").title(),
            })
    except Exception as e:
        log(f"[JagoBD] homepage error: {type(e).__name__}: {e}")
    log(f"[JagoBD] channel link: {len(cands)}")
    if not cands:
        return []

    sample_err = []

    def resolve(c):
        try:
            page = http_get(c["url"], headers=home_headers, timeout=8, max_bytes=2_000_000)
            streams = extract_jagobd_streams_from_text(page)

            iframes = re.findall(r"<(?:iframe|embed|source)[^>]*(?:src|data-src)=[\x27\"]([^\x27\"]+)[\x27\"]", page, re.I)
            for ifr in iframes:
                ifr_clean = ifr.replace("&amp;", "&").strip()
                if ifr_clean.startswith("//"):
                    ifr_clean = "https:" + ifr_clean
                elif ifr_clean.startswith("/"):
                    ifr_clean = urllib.parse.urljoin(c["url"], ifr_clean)
                if not ifr_clean.startswith("http"):
                    continue

                # Check if iframe URL itself carries stream URL in query or path
                streams.extend(extract_jagobd_streams_from_text(ifr_clean))
                if streams:
                    break

                try:
                    eh = http_get(
                        ifr_clean,
                        headers={
                            "User-Agent": UA,
                            "Referer": c["url"],
                            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        },
                        timeout=8,
                        max_bytes=2_000_000,
                    )
                    streams.extend(extract_jagobd_streams_from_text(eh))
                    if not streams:
                        for sub_ifr in re.findall(r"<(?:iframe|embed|source)[^>]*(?:src|data-src)=[\x27\"]([^\x27\"]+)[\x27\"]", eh, re.I)[:4]:
                            sub_u = sub_ifr.replace("&amp;", "&").strip()
                            if sub_u.startswith("//"):
                                sub_u = "https:" + sub_u
                            elif sub_u.startswith("/"):
                                sub_u = urllib.parse.urljoin(ifr_clean, sub_u)
                            if sub_u.startswith("http"):
                                streams.extend(extract_jagobd_streams_from_text(sub_u))
                                try:
                                    sub_eh = http_get(sub_u, headers={"User-Agent": UA, "Referer": ifr_clean}, timeout=6, max_bytes=1_000_000)
                                    streams.extend(extract_jagobd_streams_from_text(sub_eh))
                                except Exception:
                                    pass
                    if not streams:
                        for scr in re.findall(r"<script[^>]+src=[\x27\"]([^\x27\"]+)[\x27\"]", eh, re.I)[:10]:
                            scr_u = scr.replace("&amp;", "&").strip()
                            if scr_u.startswith("//"):
                                scr_u = "https:" + scr_u
                            elif scr_u.startswith("/"):
                                scr_u = urllib.parse.urljoin(ifr_clean, scr_u)
                            if scr_u.startswith("http"):
                                try:
                                    s_txt = http_get(scr_u, headers={"User-Agent": UA, "Referer": ifr_clean}, timeout=6, max_bytes=1_000_000)
                                    streams.extend(extract_jagobd_streams_from_text(s_txt))
                                except Exception:
                                    pass
                    if streams:
                        break
                except Exception as e:
                    if len(sample_err) < 4:
                        sample_err.append(f"{c['slug']}(iframe): {type(e).__name__}: {e}")

            streams = list(dict.fromkeys(streams))
            if streams:
                return {
                    "name": c["name"],
                    "url": format_jagobd_url(streams[0]),
                    "tvg_id": f"jagobd-{c['slug']}",
                    "group": "Others",
                    "lang": "",
                    "source": "JagoBD"
                }
        except Exception as e:
            if len(sample_err) < 4:
                sample_err.append(f"{c['slug']}: {type(e).__name__}: {e}")
        return None

    res = []
    with ThreadPoolExecutor(max_workers=JAGOBD_WORKERS) as ex:
        for f in as_completed([ex.submit(resolve, c) for c in cands]):
            r = f.result()
            if r:
                res.append(r)
    log(f"[JagoBD] stream URL: {len(res)}")
    if not res and sample_err:
        log(f"[JagoBD] sample resolve info: {sample_err}")
    return res

def scrape_discovered_and_global_feeds(checked_feed_urls, discovery_state=None, discovery_metrics=None):
    if discovery_state is None:
        discovery_state = load_discovery_state()
    if discovery_metrics is None:
        discovery_metrics = {}

    known_sources_set = set(discovery_state.get("known_sources", []))
    upstream_urls = [u for _, u in DIRECT_GLOBAL_FEEDS]
    bot_playlists = []

    if DISCOVERED_FILE.exists():
        try:
            data = json.loads(DISCOVERED_FILE.read_text(encoding="utf-8"))
            upstream_urls.extend(data.get("all_upstream_sources", []))
            bot_playlists.extend(data.get("all_bot_playlists", []))
        except Exception as e:
            log(f"[DiscoveredSources] JSON read error: {e}")

    # Continuous Discovery: include previously saved known_sources + newly discovered GitHub playlists
    upstream_urls.extend(discovery_state.get("known_sources", [])[-3000:])
    gh_new_feeds = discover_github_public_playlists(known_sources_set, discovery_state)
    deep_gh_feeds = deep_scan_github_repositories(discovery_state, gh_pause=None, max_repos=DEEP_REPO_SCAN_CAP)
    if deep_gh_feeds:
        log(f"[DeepRepoScanner] {len(deep_gh_feeds)} ti recursive repository playlist/catalog URL paoa gese.")
        gh_new_feeds = list(dict.fromkeys(gh_new_feeds + deep_gh_feeds))[:220]
    if gh_new_feeds:
        log(f"[GitHubScanner] {len(gh_new_feeds)} ti notun public GitHub playlist URL discover hoyeche.")
        upstream_urls.extend(gh_new_feeds)

    try:
        health_map = json.loads(HEALTH_FILE.read_text(encoding="utf-8")) if HEALTH_FILE.exists() else {}
    except Exception:
        health_map = {}

    # Automatic Source Ranking: sort feeds by highest historical `last_hits` and lowest `fails`
    def _feed_priority(u):
        info = health_map.get(u, {})
        return (-int(info.get("last_hits", 0) or 0), int(info.get("fails", 0) or 0))

    always_keep = {u for _, u in DIRECT_GLOBAL_FEEDS}
    now_ts_f = time.time()
    RETRY_STALE_SECONDS = 21600  # Re-test previously failed/sleeping sources every 6 hours

    def _is_source_eligible(src_u):
        if src_u in always_keep or src_u in gh_new_feeds:
            return True
        st_info = health_map.get(src_u, {})
        if int(st_info.get("last_hits", 0) or 0) > 0 or int(st_info.get("fails", 0) or 0) < 2:
            return True
        last_try = float(st_info.get("last_checked_ts", 0) or 0)
        return (now_ts_f - last_try) >= RETRY_STALE_SECONDS

    upstream_urls = sorted(
        [u for u in dict.fromkeys(upstream_urls) if _is_source_eligible(u)],
        key=_feed_priority,
    )
    bot_playlists = sorted(
        [p for p in dict.fromkeys(bot_playlists) if _is_source_eligible(p)],
        key=_feed_priority,
    )

    log(f"[InternetSources] {len(upstream_urls)} ti active upstream/FAST/GitHub source o {len(bot_playlists)} ti active repo feed check kora hocche...")

    res = []
    recursive_discovered_feeds = set()
    rec_lock = threading.Lock()

    def extract_name_from_url(url):
        try:
            path = urllib.parse.urlparse(url).path
            parts = [p for p in path.split("/") if p]
            skip_words = {
                "index.m3u8", "playlist.m3u8", "master.m3u8", "live.m3u8",
                "chunklist.m3u8", "800.m3u8", "720p.m3u8", "1080p.m3u8",
                "480p.m3u8", "hls", "live", "stream", "streams", "tv",
                "preview", "tracks-v1a1", "mono.m3u8"
            }
            for p in reversed(parts):
                low = p.lower()
                if low in skip_words or low.isdigit():
                    continue
                if looks_like_random_id(p):
                    continue
                clean = re.sub(r"\.m3u8?$", "", p, flags=re.I)
                clean = re.sub(r"([a-z])([A-Z])", r"\1 \2", clean)
                clean = re.sub(r"[-_]+", " ", clean).strip()
                if len(clean) >= 3 and not clean.isdigit() and not looks_like_random_id(clean):
                    return clean.title()
        except Exception:
            pass
        return None

    def fetch_any_feed(u, depth=0):
        out = []
        src_label = detect_source_label(u)
        host = urllib.parse.urlparse(u).netloc.lower()
        if host in DEAD_HOSTS:
            return []
        try:
            txt = http_get(u, timeout=4, max_bytes=2_000_000)
            if "#EXTINF" in txt:
                chs = parse_m3u(txt, src_label)
                if len(chs) <= 4500:
                    for ch in chs:
                        ch["feed_url"] = u
                        # Recursive Playlist Discovery: if an entry points to another .m3u/.m3u8 playlist index
                        sub_u = ch.get("url", "").split("|")[0].strip()
                        if depth < 2 and (sub_u.lower().endswith((".m3u", ".m3u8")) or "playlist" in sub_u.lower() or "gist" in u.lower() or any(p in u.lower() for p in ("pastebin", "rentry", "dpaste", "paste.ee"))) and sub_u != u:
                            with rec_lock:
                                if len(recursive_discovered_feeds) < 150:
                                    recursive_discovered_feeds.add(sub_u)
                    return chs
                return []
            links = re.findall(r'(https?://[^\s\' "<>]+?\.m3u8?(?:\?[^\s\' "<>]*)?)', txt, re.I)
            for lk in list(dict.fromkeys(links))[:40]:
                clean_lk = clean_stream_url(lk)
                if depth < 2 and (clean_lk.lower().endswith((".m3u", ".m3u8")) or "/raw/" in clean_lk.lower() or "gist" in u.lower() or any(p in u.lower() for p in ("pastebin", "rentry", "dpaste", "paste.ee"))):
                    with rec_lock:
                        if len(recursive_discovered_feeds) < 150:
                            recursive_discovered_feeds.add(clean_lk)
                    sub_chs = fetch_any_feed(clean_lk, depth=1)
                    if sub_chs:
                        out.extend(sub_chs)
                        continue
                ch_name = extract_name_from_url(clean_lk)
                if ch_name:
                    out.append({
                        "name": ch_name,
                        "url": clean_lk,
                        "tvg_id": "",
                        "group": "Others",
                        "lang": "",
                        "source": src_label,
                        "feed_url": u
                    })
        except urllib.error.URLError as e:
            msg = str(e.reason).lower()
            if "name or service not known" in msg or "errno -2" in msg or "errno 111" in msg:
                with DEAD_HOST_LOCK:
                    HOST_FAIL_COUNTS[host] += 1
                    if HOST_FAIL_COUNTS[host] >= 2:
                        DEAD_HOSTS.add(host)
        except Exception:
            pass
        return out

    all_urls = list(dict.fromkeys(upstream_urls + bot_playlists))
    checked_feed_urls.extend(all_urls)
    total_sources = len(all_urls)
    done_sources = 0
    with ThreadPoolExecutor(max_workers=FEED_DISCOVERY_WORKERS) as ex:
        futs = [ex.submit(fetch_any_feed, u) for u in all_urls]
        for f in as_completed(futs):
            res.extend(f.result())
            done_sources += 1
            if done_sources % 1000 == 0 or done_sources == total_sources:
                log(f"[InternetSources] progress: {done_sources}/{total_sources} source checked | {len(res)} channel paoa gese")

    # Follow newly discovered recursive playlists (depth=1)
    new_rec_urls = [ru for ru in recursive_discovered_feeds if ru not in set(all_urls)]
    if new_rec_urls:
        log(f"[RecursiveDiscovery] {len(new_rec_urls)} ti nested playlist link scan kora hocche...")
        checked_feed_urls.extend(new_rec_urls)
        with ThreadPoolExecutor(max_workers=min(FEED_DISCOVERY_WORKERS, 40)) as ex:
            for f in as_completed([ex.submit(fetch_any_feed, ru, 1) for ru in new_rec_urls]):
                res.extend(f.result())

    all_discovered_now = set(all_urls) | set(new_rec_urls)

    known_repos_set = set(discovery_state.get("known_repositories", []))
    known_playlists_set = set(discovery_state.get("known_playlists", []))
    known_endpoints_set = set(discovery_state.get("known_endpoints", []))

    for u_item in all_discovered_now:
        low_u = u_item.lower()
        m_gh = re.match(r"https?://raw\.githubusercontent\.com/([^/]+/[^/]+)/", low_u)
        if m_gh:
            known_repos_set.add(m_gh.group(1))
        if ".m3u" in low_u or "playlist" in low_u:
            known_playlists_set.add(u_item)
        else:
            known_endpoints_set.add(u_item)

    discovery_state["known_repositories"] = list(known_repos_set)
    discovery_state["known_playlists"] = list(known_playlists_set)
    discovery_state["known_endpoints"] = list(known_endpoints_set)
    new_sources_today = len(all_discovered_now - known_sources_set)
    updated_known_sources = list(known_sources_set | all_discovered_now)
    discovery_state["known_sources"] = updated_known_sources
    discovery_metrics["total_sources_discovered"] = len(updated_known_sources)
    discovery_metrics["total_repositories_tracked"] = len(known_repos_set)
    discovery_metrics["total_playlists_tracked"] = len(known_playlists_set)
    discovery_metrics["total_endpoints_tracked"] = len(known_endpoints_set)
    discovery_metrics["new_sources_today"] = new_sources_today
    discovery_metrics["github_sources_found"] = len(gh_new_feeds)
    discovery_metrics["recursive_playlists_found"] = len(new_rec_urls)

    log(f"[InternetSources] mot {len(res)} ti candidate channel paoa gese (New sources today: +{new_sources_today})")
    return res

def scrape_adaptive_repos():
    res = []
    adaptive_repos = [
        ("amazeyourself", "adaptive-streams", "main"),
    ]
    h = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
    if GITHUB_TOKEN:
        h["Authorization"] = f"Bearer {GITHUB_TOKEN}"

    for owner, repo, branch in adaptive_repos:
        try:
            tree_url = f"https://api.github.com/repos/{owner}/{repo}/git/trees/{branch}?recursive=1"
            data = json.loads(http_get(tree_url, headers=h, timeout=10))
            count = 0
            for item in data.get("tree", []):
                path = item.get("path", "")
                if item.get("type") == "blob" and path.endswith(".m3u8"):
                    fname = path.rsplit("/", 1)[-1].replace(".m3u8", "")
                    ch_name = re.sub(r"([a-z])([A-Z])", r"\1 \2", fname).replace("_", " ").replace("-", " ").strip()
                    raw_url = f"https://raw.githubusercontent.com/{owner}/{repo}/{branch}/{urllib.parse.quote(path)}"
                    res.append({
                        "name": ch_name,
                        "url": raw_url,
                        "tvg_id": f"{repo}-{fname.lower()}",
                        "group": "Others",
                        "lang": "",
                        "source": "GitHub"
                    })
                    count += 1
            log(f"[{owner}/{repo}] {count} ta adaptive stream file paoa gese")
        except Exception as e:
            log(f"[{owner}/{repo}] error: {e}")
    return res


def scrape_iptv_org_base():
    cache = {}

    def get(url):
        if url not in cache:
            try:
                cache[url] = parse_m3u(http_get(url, timeout=12, max_bytes=3_000_000), "IPTV-org")
            except Exception as e:
                log(f"[IPTV-org] fail {url}: {e}")
                cache[url] = []
        return cache[url]

    url_lang_map = {}
    for lg in ("ben", "hin", "eng", "tam", "tel", "mal", "kan", "mar", "pan", "guj", "ori", "asm", "tha", "pol"):
        for c in get(f"{IPTV_BASE}/languages/{lg}.m3u"):
            url_lang_map[c["url"].split("|")[0]] = lg

    res = []
    for group, cat, lang in COMBOS:
        langs = (lang,) if isinstance(lang, str) else (lang if lang else None)
        lang_urls = {c["url"].split("|")[0] for lg in langs for c in get(f"{IPTV_BASE}/languages/{lg}.m3u")} if langs else None
        for c in get(f"{IPTV_BASE}/categories/{cat}.m3u"):
            clean_u = c["url"].split("|")[0]
            if lang_urls is None or clean_u in lang_urls:
                detected_lg = url_lang_map.get(clean_u, c.get("lang", ""))
                res.append({**c, "group": group, "lang": detected_lg})

    for group, url in COUNTRY_SOURCES:
        for c in get(url):
            clean_u = c["url"].split("|")[0]
            default_lg = "ben" if group == "Bangladesh" else ("eng" if group == "English Entertainment" else c.get("lang", ""))
            detected_lg = url_lang_map.get(clean_u, default_lg)
            res.append({**c, "group": "Sports" if "sport" in c.get("group", "").lower() else group, "lang": detected_lg})

    try:
        streams_api = json.loads(http_get("https://iptv-org.github.io/api/streams.json", timeout=25, max_bytes=80_000_000))
        for st in streams_api:
            ch_id = st.get("channel") or ""
            st_url = st.get("url") or ""
            if st_url and any(ch_id.lower().endswith(ext) for ext in (".bd", ".in", ".us", ".uk", ".ca", ".au", ".nz", ".sg", ".ie")):
                res.append({
                    "name": ch_id.split(".")[0],
                    "url": clean_stream_url(st_url),
                    "tvg_id": clean_tvg_id(ch_id),
                    "group": "Bangladesh" if ch_id.lower().endswith(".bd") else ("India" if ch_id.lower().endswith(".in") else "English Entertainment"),
                    "lang": "ben" if ch_id.lower().endswith(".bd") else ("eng" if not ch_id.lower().endswith(".in") else ""),
                    "source": "IPTV-org"
                })
    except Exception as e:
        log(f"[IPTV-org JSON API] error: {e}")

    log(f"[IPTV-org] mot {len(res)} official channel load hoyeche")
    return res


# ------------------------------------------------------------------ stream check & speed/throughput verification
def detect_m3u8_audio_lang(m3u8_text):
    langs = M3U8_AUDIO_LANG_RE.findall(m3u8_text)
    if not langs:
        return ""
    normed = [normalize_lang_code(lg) for lg in langs if lg.strip()]
    for pref in ("ben", "hin", "eng"):
        if pref in normed:
            return pref
    return normed[0] if normed else ""


def check_hls_key(m3u8_text, base_url, headers, timeout=2.5):
    low = m3u8_text.lower()
    if "#ext-x-key" not in low or "method=none" in low:
        return True
    m = KEY_URI_RE.search(m3u8_text)
    if not m:
        return False
    key_url = urllib.parse.urljoin(base_url, m.group(1).strip())
    try:
        req = urllib.request.Request(key_url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as r:
            return r.status in (200, 206) and len(r.read(64)) == 16
    except Exception:
        return False


def is_valid_media_segment_bytes(data_bytes):
    if not data_bytes or len(data_bytes) < 6000:
        return False
    head = data_bytes[:32].lstrip()
    if head.startswith((b"<", b"{", b"[", b"#EXTM3U")):
        return False
    # 1) MPEG-TS sync byte (0x47 every 188 bytes)
    if data_bytes[0] == 0x47:
        if len(data_bytes) >= 377 and data_bytes[188] == 0x47 and data_bytes[376] == 0x47:
            return True
        if data_bytes[:2048].count(0x47) >= 8:
            return True
    # 2) ISO BMFF / fMP4 boxes (`ftyp`, `moof`, `styp`, `mdat`, `sidx`)
    if any(box in data_bytes[:512] for box in (b"ftyp", b"moof", b"styp", b"mdat", b"sidx")):
        return True
    # 3) Raw ADTS AAC audio/video segment sync word (0xFF 0xF0..0xF9) or ID3 tag before AAC/TS
    if data_bytes[:3] == b"ID3" or (data_bytes[0] == 0xFF and (data_bytes[1] & 0xF0) == 0xF0):
        return True
    return False


def _download_and_verify_segment(seg_url, headers, timeout=3.0):
    if not seg_url or VOD_EXT_RE.search(seg_url):
        return False, 0.0
    try:
        t0 = time.time()
        req = urllib.request.Request(seg_url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as r:
            if r.status not in (200, 206):
                return False, 0.0
            seg_data = r.read(32768)
            dt = max(time.time() - t0, 0.01)
            if not is_valid_media_segment_bytes(seg_data):
                return False, 0.0
            kbps = (len(seg_data) / 1024.0) / dt
            if kbps < MIN_CHUNK_KBPS:
                return False, 0.0
            return True, kbps
    except Exception:
        return False, 0.0


def verify_deep_hls_and_speed(m3u8_text, base_url, headers, timeout=3.0):
    """
    4-Stage HLS Playback Verification:
    Stage 1: Validate Master Playlist (#EXT-X-STREAM-INF) and resolve variant Media Playlist URL
    Stage 2: Validate Media Playlist (#EXTINF segments, live stream without ENDLIST, valid encryption key)
    Stage 3: Resolve actual TS/AAC/fMP4 media segment URL
    Stage 4: Download segment bytes and verify binary playback structure & throughput
    """
    if not check_hls_key(m3u8_text, base_url, headers, timeout=2.0):
        return False, 0.0

    low_master = m3u8_text.lower()
    if "#ext-x-endlist" in low_master:
        return False, 0.0

    # Stage 1: Master Playlist -> Variant Media Playlist
    if "#ext-x-stream-inf" in low_master:
        variant_urls = []
        raw_lines = [ln.strip() for ln in m3u8_text.splitlines() if ln.strip()]
        for i, ln in enumerate(raw_lines):
            if ln.lower().startswith("#ext-x-stream-inf") and i + 1 < len(raw_lines):
                nxt = raw_lines[i + 1]
                if not nxt.startswith("#"):
                    variant_urls.append(urllib.parse.urljoin(base_url, nxt))
        if not variant_urls:
            variant_urls = [
                urllib.parse.urljoin(base_url, ln)
                for ln in raw_lines if not ln.startswith("#")
            ]

        for media_pl_url in variant_urls[:2]:
            try:
                req_m = urllib.request.Request(media_pl_url, headers=headers)
                with urllib.request.urlopen(req_m, timeout=timeout, context=SSL_CTX) as rm:
                    if rm.status not in (200, 206):
                        continue
                    media_raw = rm.read(16384)
                    media_txt = media_raw.decode("utf-8", errors="ignore")
                    low_med = media_txt.lower()
                    if "#extm3u" not in low_med or "#ext-x-endlist" in low_med:
                        continue
                    if any(drm in low_med for drm in ("sample-aes", "widevine", "playready", "skd://")):
                        continue
                    if not check_hls_key(media_txt, media_pl_url, headers, timeout=2.0):
                        continue
                    seg_lines = [ln.strip() for ln in media_txt.splitlines() if ln.strip() and not ln.strip().startswith("#")]
                    if not seg_lines:
                        continue
                    # Stage 3 & 4: Verify first available TS/AAC/fMP4 segment
                    for seg_rel in seg_lines[:2]:
                        ok_s, kbps = _download_and_verify_segment(urllib.parse.urljoin(media_pl_url, seg_rel), headers, timeout=timeout)
                        if ok_s:
                            return True, kbps
            except Exception:
                continue
        return False, 0.0

    # Stage 2: Direct Media Playlist -> TS/AAC/fMP4 Segment
    seg_candidates = [ln.strip() for ln in m3u8_text.splitlines() if ln.strip() and not ln.strip().startswith("#")]
    if not seg_candidates:
        return False, 0.0

    for candidate in seg_candidates[:2]:
        target_url = urllib.parse.urljoin(base_url, candidate)
        ok_s, kbps = _download_and_verify_segment(target_url, headers, timeout=timeout)
        if ok_s:
            return True, kbps
    return False, 0.0

def check_stream(raw_url, timeout=CHECK_TIMEOUT):
    if not raw_url:
        return False, 0, "empty url", UA, "", 0.0
    _host = urllib.parse.urlparse(raw_url.split("|", 1)[0].strip()).netloc.lower()
    with get_host_semaphore(_host):
        return _check_stream_inner(raw_url, timeout=timeout)


def _check_stream_inner(raw_url, timeout=CHECK_TIMEOUT):
    if not raw_url:
        return False, 0, "empty url", UA, "", 0.0
    base, url, custom_ua = dict(HEADERS), raw_url, False
    if "|" in raw_url:
        url, extra = raw_url.split("|", 1)
        url = clean_stream_url(url.strip())
        for part in extra.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                base[k.strip()] = v.strip()
                if k.strip().lower() == "user-agent":
                    custom_ua = True
    else:
        url = clean_stream_url(raw_url)

    host = urllib.parse.urlparse(url).netloc.lower()
    if is_host_in_cooldown(host):
        return False, 0, "host cooling/dead (cached)", UA, "", 0.0

    exp_m = re.search(r"(?:exp|expires)=(\d{10})", url, re.I)
    if exp_m and int(exp_m.group(1)) < int(time.time()) + 7200:
        return False, 0, "token expired or expiring soon", UA, "", 0.0

    if AUDIO_EXT_RE.search(url):
        return False, 0, "radio/audio file", UA, "", 0.0
    if VOD_EXT_RE.search(url) or VOD_PATH_RE.search(url):
        return False, 0, "VOD/movie file", UA, "", 0.0

    if "jagobd.com" in url and "Referer" not in base:
        base["Referer"] = "https://www.jagobd.com/"
    elif "aynaott.com" in url and "Referer" not in base:
        base["Referer"] = "https://web.aynaott.com/"

    uas = (base.get("User-Agent", UA),) if custom_ua else PAY_UAS
    reason = "unknown"
    for idx, ua in enumerate(uas):
        headers = dict(base)
        headers["User-Agent"] = ua
        t0 = time.time()
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as r:
                final_url = r.geturl() or url
                if VOD_EXT_RE.search(final_url):
                    return False, 0, "VOD redirect", ua, "", 0.0

                ctype = r.headers.get("Content-Type", "").lower()
                icy_name = r.headers.get("icy-name") or r.headers.get("icy-genre")
                if icy_name or ctype.startswith("audio/"):
                    return False, 0, "radio/audio stream", ua, "", 0.0
                if any(v in ctype for v in ("video/mp4", "video/x-matroska", "video/avi", "video/webm")):
                    return False, 0, "direct movie file", ua, "", 0.0

                raw = r.read(32768)
                text_body = raw.decode("utf-8", errors="ignore")
                low = text_body.strip().lower()
                lat = time.time() - t0

                if lat > MAX_MANIFEST_LATENCY:
                    return False, lat, "slow manifest (>2.8s)", ua, "", 0.0

                if r.status not in (200, 206):
                    if r.status in (401, 403):
                        return False, 0, f"HTTP {r.status}", ua, "", 0.0
                    reason = f"HTTP {r.status}"
                    continue

                if ("<html" in low or "<body" in low or "401 unauthorized" in low or "authentication failed" in low) and "#extm3u" not in low:
                    return False, 0, "html/auth page (block/login)", ua, "", 0.0

                if "#ext-x-endlist" in low:
                    return False, 0, "VOD m3u8 (ENDLIST)", ua, "", 0.0

                if any(drm in low for drm in ("sample-aes", "widevine", "playready", "skd://",
                                              "edef8ba9-79d6-4ace-a3c8-27dcd51d21ed")):
                    return False, 0, "DRM encrypted", ua, "", 0.0

                if "#extm3u" in low and AUDIO_EXT_RE.search(low) and ".ts" not in low and "#ext-x-stream-inf" not in low:
                    return False, 0, "audio-only m3u8", ua, "", 0.0

                if "#extm3u" in low:
                    if any(tag in low for tag in ("#ext-x-stream-inf", "#extinf", "#ext-x-targetduration")):
                        ok_seg, kbps = verify_deep_hls_and_speed(text_body, final_url, headers, timeout=3.0)
                        if ok_seg:
                            stream_lang = detect_m3u8_audio_lang(text_body)
                            return True, lat, "ok", ua, stream_lang, kbps
                        return False, 0, "slow/dead HLS segment", ua, "", 0.0
                    reason = "empty/invalid m3u8"
                    continue

                if "<mpd" in low and "xmlns" in low:
                    if len(raw) >= 400 and ("baseurl" in low or "segmenttemplate" in low or "adaptation" in low):
                        return True, lat, "ok", ua, "", 120.0
                    reason = "invalid/empty DASH MPD"
                    continue
                if raw and raw[0] == 0x47:
                    return False, 0, "raw ts stream (not m3u8)", ua, "", 0.0
                if ".ts" in final_url.lower():
                    return False, 0, "raw ts stream (not m3u8)", ua, "", 0.0
                reason = "not an m3u8/mpd live stream"
        except urllib.error.HTTPError as e:
            reason = f"HTTP {e.code}"
            record_host_issue(host, reason)
            if e.code in (401, 403, 404, 410, 451):
                return False, 0, reason, ua, "", 0.0
            if e.code == 429 and idx + 1 < len(uas):
                continue
        except urllib.error.URLError as e:
            msg = str(e.reason)
            reason = "timeout" if "timed out" in msg.lower() else f"connect: {msg[:35]}"
            record_host_issue(host, reason)
            if "name or service not known" in msg.lower() or "errno -2" in msg.lower() or "errno 111" in msg.lower():
                with DEAD_HOST_LOCK:
                    HOST_FAIL_COUNTS[host] += 1
                    if HOST_FAIL_COUNTS[host] >= 2:
                        DEAD_HOSTS.add(host)
                return False, 0, reason, ua, "", 0.0
            if idx == 0 and reason != "timeout":
                break
        except TimeoutError:
            reason = "timeout"
            record_host_issue(host, reason)
        except Exception as e:
            reason = f"error: {type(e).__name__}"
            break
    return False, 0, reason, UA, "", 0.0


def save_checkpoint(channels, checked_feed_urls, started_at):
    payload = {
        "created_at": started_at,
        "updated_at": time.time(),
        "checked_feed_urls": checked_feed_urls,
        "channels": channels,
    }
    tmp_path = CHECKPOINT_FILE.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload), encoding="utf-8")
    tmp_path.replace(CHECKPOINT_FILE)


def load_checkpoint():
    if not CHECKPOINT_FILE.exists():
        return None
    try:
        data = json.loads(CHECKPOINT_FILE.read_text(encoding="utf-8"))
        age = time.time() - float(data.get("updated_at", 0))
        if age > CHECKPOINT_MAX_AGE_SECONDS:
            log(f"[Checkpoint] Purono checkpoint ({int(age // 3600)}h age) expire hoyeche, notun kore shuru hocche.")
            CHECKPOINT_FILE.unlink(missing_ok=True)
            return None
        chs = data.get("channels", [])
        if not chs:
            return None
        return data
    except Exception as e:
        log(f"[Checkpoint] Read error: {e}")
        return None


def check_all_with_resume(channels, checked_feed_urls, run_start_time, original_created_at):
    """Checks remaining unchecked channels using Dynamic Worker Management (60-140 adaptive threads), saves checkpoints, and pauses cleanly before timeout."""
    total = len(channels)
    already_done = sum(1 for c in channels if c.get("checked"))
    remaining = [c for c in channels if not c.get("checked")]

    if already_done > 0:
        alive_so_far = sum(1 for c in channels if c.get("alive"))
        log(f"[Resume] Checkpoint theke resume hocche: {already_done}/{total} agei checked ({alive_so_far} alive), baki {len(remaining)} ti check hobe...")

    BATCH_SIZE = 1000
    current_workers = INITIAL_WORKERS
    done = already_done
    paused = False

    for start_idx in range(0, len(remaining), BATCH_SIZE):
        if time.time() - run_start_time >= MAX_RUNTIME_SECONDS:
            paused = True
            break

        batch = remaining[start_idx:start_idx + BATCH_SIZE]
        batch_timeouts_or_429 = 0
        with ThreadPoolExecutor(max_workers=current_workers) as ex:
            fut = {ex.submit(check_stream, c["url"]): c for c in batch}
            for f in as_completed(fut):
                c = fut[f]
                try:
                    ok, lat, reason, matched_ua, stream_lang, kbps = f.result()
                except Exception as e:
                    ok, lat, reason, matched_ua, stream_lang, kbps = False, 0, f"error: {type(e).__name__}", UA, "", 0.0
                c["checked"] = True
                c["alive"], c["latency"], c["reason"], c["matched_ua"], c["kbps"] = ok, lat, reason, matched_ua, kbps
                if stream_lang:
                    c["stream_lang"] = stream_lang
                if not ok and any(k in (reason or "").lower() for k in ("timeout", "429", "cooling")):
                    batch_timeouts_or_429 += 1
                done += 1

        congestion_rate = batch_timeouts_or_429 / max(len(batch), 1)
        mem_ratio = get_memory_pressure_ratio()
        prev_workers = current_workers
        if (congestion_rate > 0.15 or mem_ratio > 0.82) and current_workers > MIN_WORKERS:
            current_workers = max(MIN_WORKERS, current_workers - 20)
        elif congestion_rate < 0.05 and mem_ratio < 0.70 and current_workers < MAX_WORKERS:
            current_workers = min(MAX_WORKERS, current_workers + 15)

        alive_now = sum(1 for x in channels if x.get("alive"))
        log(
            f"checked {done}/{total} | high-speed alive {alive_now} | "
            f"workers={prev_workers}->{current_workers} (congestion={congestion_rate:.1%})"
        )
        save_checkpoint(channels, checked_feed_urls, original_created_at)

        if done < total and (time.time() - run_start_time >= MAX_RUNTIME_SECONDS):
            paused = True
            break

    dead = Counter(c["reason"] for c in channels if c.get("checked") and not c.get("alive") and c.get("reason"))
    log("Slow/Dead/Invalid er karon: " + ", ".join(f"{k}: {v}" for k, v in dead.most_common(8)))
    return paused

# ------------------------------------------------------------------ canonical name normalization & deduplication
NOISE = {
    "hd", "fhd", "sd", "uhd", "4k", "live", "official", "hevc", "h265", "h264",
    "bd", "in", "ind", "india", "bangladesh", "bangladeshi", "uk", "us", "usa", "ca", "canada",
    "ch", "channel", "tv", "television", "news", "network", "digital", "plus"
}

SOURCE_RANK = {
    "AynaOTT": 0, "JagoBD": 1, "FAST-TV": 2, "IPTV-org": 3,
    "GitHub": 4, "GitLab": 5, "Codeberg": 6, "Bitbucket": 7, "HuggingFace": 8,
    "GitHub-Gist": 9, "WebPaste": 10, "OpenDir": 11, "ExistingPlaylist": 12, "DeadBackupRetry": 13, "SynthesizedScraper": 14
}

CANONICAL_ALIASES = {
    "aakaashaath": "akashaath",
    "akashahtt": "akashaath",
    "akashaath": "akashaath",
    "gazitv": "gtv",
    "gtv": "gtv",
    "satv": "satv",
    "btvctg": "btvchattogram",
    "btvchattrogram": "btvchattogram",
    "btvchattogram": "btvchattogram",
    "btvshangshad": "sangsadbangladesh",
    "sangsadbangladesh": "sangsadbangladesh",
    "ekushe": "ekusheytv",
    "ekusheetv": "ekusheytv",
    "ekusheytv": "ekusheytv",
    "ekusheyetv": "ekusheytv",
    "ekusheytv1": "ekusheytv",
    "somoy": "somoytv",
    "somoytv": "somoytv",
    "jamuna": "jamunatv",
    "jamunatv": "jamunatv",
    "ekattor": "ekattortv",
    "ekattortv": "ekattortv",
    "maasranga": "maasrangatv",
    "maasrangatv": "maasrangatv",
    "deepto": "deeptotv",
    "deeptotv": "deeptotv",
    "boishakhi": "boishakhitv",
    "boishakhitv": "boishakhitv",
    "desh": "deshtv",
    "deshtv": "deshtv",
    "bijoy": "bijoytv",
    "bijoytv": "bijoytv",
    "mohona": "mohonatv",
    "mohonatv": "mohonatv",
    "nagorik": "nagoriktv",
    "nagoriktv": "nagoriktv",
    "ananda": "anandatv",
    "anandatv": "anandatv",
    "ekhon": "ekhontv",
    "ekhontv": "ekhontv",
    "global": "globaltv",
    "globaltv": "globaltv",
    "banglavision": "banglavision",
    "ntveurope": "ntveurope",
    "atnbanglauk": "atnbanglauk",
    "channelsuk": "channelsuk",
    "biswabangla24": "biswabangla24",
    "বিশ্ববাংলা২৪": "biswabangla24",
    "abpananda": "abpananda",
    "zeebangla": "zeebangla",
    "starjalsha": "starjalsha",
    "colorsbangla": "colorsbangla",
    "sunbangla": "sunbangla",
    "sonyaath": "sonyaath",
    "news18bangla": "news18bangla",
    "tv9bangla": "tv9bangla",
    "zee24ghanta": "zee24ghanta",
    "kolkatatv": "kolkatatv",
    "calcuttanews": "calcuttanews",
    "enter10bangla": "enter10bangla",
    "enterr10bangla": "enter10bangla",
    "enteertenbangla": "enter10bangla",
    "rupashibangla": "rupashibangla",
    "ruposhibangla": "rupashibangla",
    "rupasibangla": "rupashibangla",
    "khushboobangla": "khushboobangla",
    "khusbobangla": "khushboobangla",
    "b4umovie": "b4umovies",
    "b4umovies": "b4umovies",
    "goldminesmovie": "goldminesmovies",
    "goldminesmovies": "goldminesmovies",
    "nationalgiography": "nationalgeographic",
    "nationalgeographic": "nationalgeographic",
    "natgeo": "nationalgeographic",
    "travelxp": "travelchannel",
    "travelchannel": "travelchannel",
    "cgtndocumentary": "cgtndocumentary",
    "dwnews": "dw",
    "aljazeera": "aljazeera",
    "duronto": "durontotv",
    "durontotv": "durontotv",
    "rongeen": "rongeentv",
    "rongeentv": "rongeentv",
    "cartoonnetwork": "cartoonnetwork",
    "sonyyay": "sonyyay",
    "nickjr": "nickjr",
}

VALID_SHORT_NAMES = {
    "bbc", "cnn", "ndtv", "mtv", "btv", "rtv", "ntv", "gtv", "atn", "dbc", "satv",
    "hbo", "axn", "tlc", "fx", "fxx", "wb", "cbs", "nbc", "abc", "itv", "ptv", "ary",
    "geo", "dd", "wion", "cnbc", "espn", "tnt", "tbs", "amc", "vtv", "otv", "ktv",
    "mh1", "9xm", "e24", "b4u", "tv9", "tv5", "sky", "fox", "pbs", "hln", "cw", "id",
    "osn", "mbc", "dw", "nhk", "cgtn", "rt", "trt", "tcm", "mgm", "mnx", "vh1", "zing",
    "axs", "etv", "eet"
}

GARBAGE_EXACT_RE = re.compile(
    r"^(unknown|untitled|no\s*name|none|null|test|testing|test\s*live\s*tv|demo|sample|offline|error|"
    r"live|stream|live\s*stream|tv|channel|ch|server|link|backup|main|default|"
    r"index|playlist|master|chunklist|mono|tracks|video|audio|hd|fhd|sd|uhd|4k|"
    r"720p|1080p|480p|360p|hls|m3u8|ts|mp4)(\s*[-_#]?\s*\d+)?$",
    re.I
)


def is_garbage_channel_name(name):
    if not name or len(name.strip()) > 65:
        return True
    s = name.strip()
    low_s = s.lower()
    if any(bad in low_s for bad in ("http://", "https://", ".m3u8", ".stream", "#extvlcopt", "http-user-agent", "http-referrer", "user-agent=")):
        return True
    if looks_like_random_id(s):
        return True

    clean = re.sub(r"[\(\[].*?[\)\]]", " ", s).strip()
    clean = re.sub(r"\s+", " ", clean)
    if not clean or looks_like_random_id(clean):
        return True

    alnum_only = re.sub(r"[^a-zA-Z0-9\u0980-\u09ff]", "", clean)
    if not alnum_only or alnum_only.isdigit() or len(alnum_only) < 2:
        return True

    low_clean = clean.lower()
    if low_clean in VALID_SHORT_NAMES or alnum_only.lower() in VALID_SHORT_NAMES:
        return False

    if GARBAGE_EXACT_RE.match(low_clean):
        return True

    if re.search(r"\b(amg\d+[a-z0-9]*|amgplt\d+|tracks[-_]?v\d|chunklist|playlist|master|index|mono|hls|stream\d+|ch[-_]?\d{3,}|tv[-_]?\d{3,}|up\s*off)\b", low_clean):
        return True
    if re.fullmatch(r"[0-9a-f]{8,}", alnum_only.lower()):
        return True

    digits = sum(c.isdigit() for c in alnum_only)
    letters = len(alnum_only) - digits
    if letters == 0 or (digits >= 4 and digits > letters):
        return True

    return False


def norm(name):
    n = name.lower().strip()
    n = re.sub(r"^\d+\s*[.\-_|:]\s*", "", n)
    n = re.sub(r"[_#]\d+$", "", n)
    n = re.sub(r"\s*-\s*\d+$", "", n)
    n = re.sub(r"[\(\[【].*?[\)\]】]", " ", n)
    n = re.sub(r"\b\d{3,4}p\b", " ", n)
    n = re.sub(r"\b24x7\b", " ", n)
    n = n.replace("television", "tv")
    n = re.sub(r"[^a-z0-9\u0980-\u09ff\u09e6-\u09ef]+", " ", n)

    tokens = [t for t in n.split() if t not in NOISE]
    if not tokens:
        tokens = [t for t in n.split() if t not in {"hd", "fhd", "sd", "uhd", "4k", "live"}]
    raw_key = "".join(tokens) or re.sub(r"[^a-z0-9\u0980-\u09ff]+", "", name.lower())
    return CANONICAL_ALIASES.get(raw_key, raw_key)


def is_blocked_or_non_tv(c):
    if c.get("radio_tag"):
        return True
    name = c["name"]
    if is_garbage_channel_name(name):
        return True

    group = c.get("group", "")
    url = c.get("url", "")
    t = f"{name} {group}".lower()

    if any(m in url for m in ("[DEVICE_ID]", "[IFA]", "[APP_BUNDLE]", "[COUNTRY]", "{PSID}", "{APP_DOMAIN}")):
        return True

    if c.get("source") not in ("AynaOTT", "JagoBD", "FAST-TV") and EXPIRED_TOKEN_URL_RE.search(url):
        return True

    if any(re.search(rf"\b{re.escape(w)}\b", t) for w in BLOCK_WORDS):
        return True
    if RADIO_RE.search(t) or AUDIO_EXT_RE.search(url):
        return True
    if VOD_EXT_RE.search(url) or VOD_PATH_RE.search(url):
        return True
    if VOD_NAME_RE.search(name):
        return True
    if re.search(r"\b(vod|24/7\s*movies?|box\s*office)\b", group.lower()):
        return True
    return False


BANGLA_RE = re.compile(r"\b(bangla|bengali|bengal|bangladesh|bangladeshi|jalsha|aath|ananda|kolkata|calcutta|ghanta|ebela|sangeet bangla)\b", re.I)

HINDI_RE = re.compile(
    r"\b(hindi|bollywood|star plus|star bharat|star utsav|star gold|sony sab|sab tv|sony tv|sony entertainment|"
    r"sony pal|sony max|sony pix|sony wah|colors|colors tv|colors rishtey|colors cineplex|"
    r"zee tv|zee anmol|zee cinema|zee classic|zee action|zee bollywood|zee news|zee hindustan|zee zing|zee zest|zee cafe|"
    r"zee business|zee salaam|&tv|and tv|and pictures|&pictures|and priv|&priv|dangal|ishara|shemaroo|big magic|bindass|"
    r"aaj tak|abp news|abp ganga|ndtv|india tv|news18|republic bharat|republic tv|tv9|dd national|dd news|dd bharati|"
    r"dd kisan|dd retro|dd india|sanskar|aastha|sadhna|b4u|mtv india|9xm|9x jalwa|9x tashan|9x jhakaas|zing|utv|"
    r"filamchi|goldmines|manoranjan|cineplex|news nation|india news|good news today|bharat 24|tez|zoom tv|mastiii|"
    r"movie plus|enter10|bflix|e24|times now|mirror now|et now|wion|india today|cnbc awaaz|cnbc tv18|zee bihar|"
    r"zee rajasthan|zee mp|zee up|news24 india|sudarshan|jansatta|shubh tv|dhamaal|maha movie|"
    r"wow cinema|abzy|pitara|popkorn|housefull|dil se|dhinchaak|bharat samachar|sadhna prime|tehelka tv|khushboo|yrf music)\b", re.I
)

KIDS_ANIMATION_RE = re.compile(
    r"\b(cartoon|cartoons|animation|anime|animax|crunchyroll|retrocrush|hidive|toon|toons|toonami|"
    r"cartoon network|cn hd|pogo|sony yay|hungama|super hungama|marvel hq|disney|disney channel|disney xd|disney jr|disney junior|"
    r"nickelodeon|nick|nick jr|nickjr|nicktoons|nick bangla|nick rewind|teen nick|"
    r"boomerang|baby tv|babytv|babyfirst|baby first|pbs kids|cbbc|cbeebies|pop tv|tiny pop|kix|"
    r"duronto|duronto tv|rongeen|rongeen tv|zb cartoon|discovery kids|"
    r"moonbug|moonbug kids|3abn kids|kids|kidz|junior|children|"
    r"spongebob|sonic the hedgehog|mario vs sonic|beyblade|pokemon|pokémon|doraemon|shinchan|motu patlu|"
    r"chhota bheem|green gold tv|gubbare|maha cartoon|sonic nickelodeon|tom and jerry|looney tunes|"
    r"peppa pig|paw patrol|blue's clues|blues clues|blaze and the monster|totally turtles|tmnt|ninja turtles|"
    r"icarly|power rangers|transformers|he-man|scooby|flintstones|jetsons|garfield|smurfs|ben 10)\b",
    re.I
)

INFORMATIVE_RE = re.compile(
    r"\b(discovery|discovery channel|discovery science|discovery turbo|discovery world|discovery\+|\bds\b|"
    r"animal planet|national geographic|national giography|nat geo|natgeo|nat geo wild|nat geo people|nat geo adventure|"
    r"history tv|history channel|history 18|history18|history tv18|sony bbc earth|bbc earth|bbc knowledge|"
    r"travel xp|travelxp|travel channel|fyi tv18|fyi tv|investigation discovery|id channel|science channel|"
    r"smithsonian|curiosity|curiositystream|love nature|wild earth|wildearth|sky nature|pbs|"
    r"nasa tv|esa tv|dw documentary|cgtn documentary|cgtndocumentary|epic tv|epic channel|documentary|docubay|planete\+|"
    r"crime \+ investigation|crime and investigation|bio channel|biography|h2 channel|military history|stingray naturescape)\b",
    re.I
)

KOLKATA_RE = re.compile(r"\b(jalsha movies|zee bangla cinema|colors bangla cinema|bangla cinema|"
                        r"bangla movies?|bengali movies?|bengali cinema)\b", re.I)

HINDI_MOVIE_CH_RE = re.compile(
    r"\b(star gold|sony max|sony wah|zee cinema|zee classic|zee action|zee bollywood|zee anmol cinema|"
    r"colors cineplex|and pictures|&pictures|utv movies|utv action|b4u movies|b4u movie|b4u kadak|"
    r"filamchi|goldmines|gold mines|manoranjan|enter10|bflix|movie plus|maha movie|wow cinema|abzy movies|"
    r"housefull movies|bollywood old|hindi movie classic|all time movies|public movies|roja movies|shubh cinema|the movie club)\b", re.I
)
ENGLISH_MOVIE_CH_RE = re.compile(
    r"\b(star movies|hbo|sony pix|zee cafe|and priv|&priv|movies now|mnx|mn\+|romedy now|axn|wb|warner bros|"
    r"paramount|amc|cinemax|showtime|tcm|hallmark|syfy|mgm|universal movies|sony movies|film4|sky cinema|"
    r"rakuten|plex movies|cinevault|miramax|lionsgate|starz|encore|epix)\b", re.I
)
ENGLISH_ENT_CH_RE = re.compile(
    r"\b(star world|colors infinity|comedy central|fox life|fox crime|fox news|fox business|fx|fxx|tlc|"
    r"bbc|cnn|cnbc|bloomberg|al jazeera|aljazeera|dw|dwnews|france 24|france24|france news 24|nhk|cgtn|trt world|euronews|"
    r"arirang|kbs world|cna|channel news asia|cbs|nbc|abc|fox|itv|channel 4|channel 5|e4|more4|voa|voice of america|"
    r"sky one|sky witness|sky atlantic|sky news|sky arts|bravo|lifetime|hgtv|food network|mtv|vh1|"
    r"a&e|tnt|tbs|usa network|cw|msnbc|hln|trutv|vice|dave|gold uk|alibi|drama uk|yesterday uk|eden uk|quest uk|really uk|pick tv|challenge tv|"
    r"axs|axs tv|pix 11|pix11|laff tv|theq|un web tv)\b", re.I
)

PAY_ENT_CH_RE = re.compile(
    r"\b(star plus|star bharat|star utsav|star jalsha|colors|rishtey|sony entertainment|sony tv|set hd|set india|"
    r"sony sab|sab tv|sony pal|sony aath|zee tv|zee anmol|zee bangla|zee news|zee hindustan|"
    r"zee zing|zee zest|zee business|zee salaam|&tv|and tv|dangal|ishara|shemaroo|big magic|bindass)\b", re.I
)
PAY_SPORTS_RE = re.compile(
    r"\b(star sports|sony ten|sony sports|ten sports|t sports|willow|willo tv|ptv sports|eurosport|"
    r"bein sports|beinsports|sky sports|bt sport|tnt sports|fox sports|espn|dazn|super sport|dd sports|sports 18|sports18|"
    r"geo super|a sports|premier sports|arena sport|sport tv|nova sport|canal\+ sport|fancode|"
    r"nfl network|golfchannel|golf channel|psl \+ ipl)\b", re.I
)

FOREIGN_COUNTRY_TAG_RE = re.compile(
    r"(\.(nl|rs|ru|tr|it|es|au|id|bg|gh|vn|ba|xk|al|cl|ec|cr|cm|ci|kh|mn|hu|at|ch|de|fr|br|pe|do|lt|pk|ro|cz|sk|pl|iq|ir|uz|kz|gr|fi|ug|gp|ee|kr|hn|ar|kw|sd|th|er|bo|pt)\b|"
    r"\b(netherlands|serbia|russia|russian|turkiye|turkey|italy|spain|españa|australia|indonesia|bulgaria|"
    r"ghana|vietnam|bosnia|kosovo|albania|chile|ecuador|costa rica|cameroon|ivory coast|cambodia|"
    r"mongolia|hungary|austria|switzerland|brazil|brasil|peru|dominican|san antonio|nashua|santa maria|"
    r"lompoc|east bridgewater|toscana|utrecht|noord|drenthe|rijnmond|oost|maastricht|meppel|"
    r"purmerend|veluwezoom|westerwolde|zulthe|dordrecht|manilva|malaga|calima|balkanweb|rai news|"
    r"bắc ninh|nghệ an|gia lai|silverbird|united kingdom|united states|czech republic|slovakia|colombia|finland|latin america|german|iraq|san clemente|andes|nacional|zeeland)\b)",
    re.I
)

FOREIGN_HOMONYM_DOMAINS = (
    "btnrwanda.com", "balkanweb.com", "ecuaradiotv.net", "rtv-ooe.at",
    "rtv.co.id", "dens.tv", "skygo.mn", "bitel.com.pe", "msinteractiva.com",
    "swagit.com", "telvue.com", "dogus.daioncdn.net", "nossatv", "43.252.18.195",
    "connectiktv.ddns.net", "mediawork.cz", "mediatailor.us-west-2.amazonaws.com",
    "skynewsau-live-premium.akamaized.net", "pishow.tv/ott/live/253", "ottlive.co.in/news24",
    "antenaplay.ro", "polar.cz", "tennet.ro", "cra.cz", "realitatea.net", "rtve.es",
    "rutube.ru", "tustreaming.cl", "tvkaista.net", "staratv.id", "telewebion.ir",
    "cinerama.uz", "desdeparaguay.net", "voxtvhd.com.br", "edgenextcdn.net", "mjunoon.tv",
    "tvradiozap.eu", "zettawiseroutes.com", "sb.err.ee", "artidijitalmedya.com",
    "181.224.255.210", "181.224.200.5", "yuppcdn.net/110322/channel24",
    "elitelatrade.com", "fawanews.sc", "193.47.62.41", "thaipbs", "byteark.com",
    "thaimomo.com", "acessaradios.com.br", "enhdtv.com", "powertvkannada.com"
)

BD_ONLY_RE = re.compile(
    r"(\b(bangladesh|bangladeshi|sangsad|shangshad|somoy|jamuna|ekattor|channel 24|dbc|independent|"
    r"atn bangla|atn news|atn islamic|atn music|news 24 bd|news24 tv|channel i|channel 9|channel s|channel 1 news|channel 52|"
    r"banglavision|bangla vision|maasranga|deepto|boishakhi|desh tv|desh bangla|deshe bideshe|"
    r"deshi tv|nagorik|gazi tv|g tv|asian tv|sa tv|satv|mohona|my tv|mytv|bijoy|ananda tv|anando tv|anandabarta|"
    r"nexus|t sports|gaan bangla|ekhon tv|global tv|green tv|bangla tv|spice tv|diganta|"
    r"islamic tv|madani channel bangla|madani ch\. bangla|peace tv bangla|ekushey|ekushe|etv ekushey|"
    r"enter tv|matribhumi|me tv|movie bangla|rajdhani tv|ja tv|jago news|nan tv|probashi tv|"
    r"jonmobhumi|doyel tv|cb24|ayna tv|ash tv|shikor tv|thikana tv|vision 24|news 21 bangla|news 21 hd|"
    r"banglar kontho|biswa bangla|biswabangla|বিশ্ব বাংলা|azan tv|b prime bangla|bprimebangla|nrb tv|"
    r"star news|time television|ranacable|amar bangla|aamar bangla|amardigital)\b|"
    r"^(?:\d+\s*\.\s*)?(btv|btv news|btv ctg|btv chattogram|btv chattrogram|rtv|rtv hd|ntv|ntv hd|ntv europe|gtv|gtv hd|news 24|news 24 hd|news24|etv)$)",
    re.I
)

INDIA_BANGLA_RE = re.compile(
    r"\b(star jalsha|jalsha|zee bangla|sony aath|colors bangla|sun bangla|akas aath|akash aath|aakaash aath|akash ahtt|"
    r"sangeet bangla|dhoom music|music bangla|musicbangla|rupashi bangla|ruposhi bangla|rupasi bangla|dd bangla|dd tripura|abp ananda|"
    r"star ananda|news18 bangla|news 18 bangla|etv bangla|zee 24 ghanta|24 ghanta|republic bangla|"
    r"r bangla|tv9 bangla|calcutta news|kolkata tv|r plus|rplus|cn tv|tara muzik|tara newz|tara tv|"
    r"bangla time|onkar news|high news|sadhu bangla|khabor 365|bangla jagao|bangla jago|nkh bangla|"
    r"ctvn|akd plus|bflix bangla|khoj khobor|newstime bangla|prime news bangla|"
    r"bangla plus|bangla express|kolkata|calcutta|west bengal|sananda|baraza indian bangla|"
    r"indian bangla|orange bangla|enter 10 bangla|enterr 10 bangla|enterr10 bangla|enteer ten bangla|enter10 bangla|"
    r"khushboo bangla|khusbo bangla|mon bangla|news live bangla|nk tv bangla|raatdin bangla|"
    r"salam bangla|snb cinema|sonar bangla|sonic bangla|u bangla|uphar bangla|upohar bangla|"
    r"zb bhakti|zb music|zb cinema|zodiak tv|jtbs classic|bhi channel|globe tv|"
    r"headlines tripura|friends tv|ananda barta|ananda livetv|ak bangla|ekhonkolkata|jhankar tv|sristi tv|stv bangla|channel vision|deen tv|deentv)\b",
    re.I
)


def classify_by_language_and_name(c):
    name = c["name"]
    group = c.get("group", "")
    tvg_id = c.get("tvg_id", "")
    url = c.get("url", "")
    lname = name.lower()
    lgroup = group.lower()
    lurl = url.lower()
    ltvg = tvg_id.lower()
    t = f"{lname} {lgroup}"

    if any(dom in lurl for dom in FOREIGN_HOMONYM_DOMAINS):
        return "DROP"
    if FOREIGN_COUNTRY_TAG_RE.search(f"{lname} {ltvg}") and not any(x in ltvg for x in (".bd", "aynaott", "jagobd")):
        return "DROP"

    detected_lang = c.get("stream_lang") or c.get("lang") or ""
    if detected_lang in DROP_LANG_CODES:
        return "DROP"

    compact_text = re.sub(r"[^a-z0-9]", "", f"{lname}{ltvg}")
    if any(kw in lname or kw in compact_text for kw in DROP_SUBSTRING_KEYWORDS):
        return "DROP"

    clean_lname = re.sub(r"^\d+\s*\.\s*", "", lname).strip()
    music = bool(re.search(r"\b(music|song|songs|gaan|mtv|vevo|hits|zing|sangeet|muzik|dhoom|9xm|9x)\b", clean_lname))
    movie_ch = bool(re.search(r"\b(movies?\s*(tv|channel|hd|plus|now|action|gold|club)?|cinema\s*(tv|hd)?|flix\s*tv)\b", clean_lname))

    if PAY_SPORTS_RE.search(t) or re.search(r"\b(sport|sports|cricket|football|soccer)\b", clean_lname):
        return "Sports"

    if (KIDS_ANIMATION_RE.search(clean_lname)
            or group == "Kids & Animation"
            or re.search(r"\b(kids|cartoon|animation|anime)\b", lgroup)):
        return "Kids & Animation"

    if INFORMATIVE_RE.search(clean_lname) or re.search(r"\b(documentary|science|wildlife|nature|history)\b", lgroup):
        return "Informative"

    if KOLKATA_RE.search(clean_lname):
        return "Kolkata Movies"
    if (INDIA_BANGLA_RE.search(clean_lname) or "kolkata" in clean_lname or "calcutta" in clean_lname
            or (detected_lang == "ben" and re.search(r"\b(india|indian|west bengal|kolkata)\b", lgroup))):
        return "Bangla Music" if music else "Bangla (India)"

    is_trusted_bd_source = (
        c.get("source") in ("AynaOTT", "JagoBD")
        or ".bd" in ltvg
        or "jagobd.com" in lurl
        or "aynaott.com" in lurl
        or "gpcdn.net" in lurl
        or "gpcdn" in lurl
        or re.search(r"\bbangladesh\b", lgroup)
    )
    if is_trusted_bd_source and not HINDI_RE.search(clean_lname) and not HINDI_MOVIE_CH_RE.search(clean_lname) and not ENGLISH_MOVIE_CH_RE.search(clean_lname) and not ENGLISH_ENT_CH_RE.search(clean_lname):
        return "Bangla Music" if music else "Bangladesh"

    if HINDI_MOVIE_CH_RE.search(clean_lname):
        return "Hindi Movies"
    if (detected_lang == "hin" or HINDI_RE.search(clean_lname)) and music:
        return "Hindi Music"

    if ENGLISH_MOVIE_CH_RE.search(clean_lname):
        return "English Movies"
    if ENGLISH_ENT_CH_RE.search(clean_lname) and detected_lang != "ben":
        return "English Music" if music else "English Entertainment"

    if (detected_lang == "eng"
            or re.search(r"\b(english|usa|uk|united states|united kingdom|canada|australia|hollywood)\b", lgroup)
            or re.search(r"(\(|\[|\b)(us|usa|uk|ca|au)(\)|\]|\b)", clean_lname)) and not BD_ONLY_RE.search(clean_lname) and not BANGLA_RE.search(clean_lname):
        if music:
            return "English Music"
        if movie_ch:
            return "English Movies"
        return "English Entertainment"

    if (detected_lang == "hin"
            or HINDI_RE.search(clean_lname)
            or PAY_ENT_CH_RE.search(clean_lname)
            or re.search(r"\b(india|indian|hindi|bollywood)\b", lgroup)
            or re.search(r"(\(|\[)(in|ind|india)(\)|\])", clean_lname)):
        if "zing" in clean_lname or music:
            return "Hindi Music"
        if movie_ch:
            return "Hindi Movies"
        return "India"

    if (BD_ONLY_RE.search(clean_lname)
            or ".bd" in ltvg
            or "jagobd.com" in lurl
            or "gpcdn.net" in lurl
            or re.search(r"\bbangladesh\b", lgroup)):
        if music:
            return "Bangla Music"
        return "Bangladesh"

    if "aynaott.com" in lurl:
        if music:
            return "Bangla Music"
        return "Bangladesh"

    if detected_lang == "ben" or BANGLA_RE.search(clean_lname):
        if music:
            return "Bangla Music"
        return "Bangla (India)"

    if re.search(r"\b(english|hollywood|usa|uk|british|american)\b", t):
        if music:
            return "English Music"
        if movie_ch:
            return "English Movies"
        return "English Entertainment"

    if group in ALLOWED_GROUPS and group != "Bangladesh":
        return group

    return "DROP"


def dedupe_by_name(chs, limit):
    specific = {g for g, _c, _l in COMBOS}

    def rank(c):
        g = c["group"]
        return (0 if g in specific else 1 if g in GROUP_ORDER else 2,
                round(c.get("latency", 99), 2),
                -c.get("kbps", 0),
                SOURCE_RANK.get(c["source"], 9))

    kept, count = set(), {}
    for c in sorted(chs, key=rank):
        key = (c["group"], norm(c["name"]) or c["name"].lower())
        if count.get(key, 0) < limit:
            count[key] = count.get(key, 0) + 1
            kept.add(id(c))
    return [c for c in chs if id(c) in kept]


# ------------------------------------------------------------------ source health & sleeping pool sync
def update_source_health(checked_feed_urls, all_candidate_items):
    if not checked_feed_urls:
        return
    try:
        health_data = json.loads(HEALTH_FILE.read_text(encoding="utf-8")) if HEALTH_FILE.exists() else {}
    except Exception:
        health_data = {}

    try:
        sleeping_data = json.loads(SLEEPING_FILE.read_text(encoding="utf-8")) if SLEEPING_FILE.exists() else {}
        sleeping_set = set(sleeping_data.get("sleeping_urls", []))
    except Exception:
        sleeping_set = set()

    always_keep = {u for _, u in DIRECT_GLOBAL_FEEDS}
    alive_hits_by_feed = Counter()
    for c in all_candidate_items:
        f_url = c.get("feed_url")
        if f_url and c.get("alive") and c.get("group") in ALLOWED_GROUPS:
            alive_hits_by_feed[f_url] += 1

    working_count, newly_sleeping = 0, 0
    for f_url in set(checked_feed_urls):
        hits = alive_hits_by_feed.get(f_url, 0)
        if hits > 0:
            health_data[f_url] = {"fails": 0, "last_hits": hits, "last_checked_ts": round(time.time(), 1)}
            sleeping_set.discard(f_url)
            working_count += 1
        else:
            prev_fails = health_data.get(f_url, {}).get("fails", 0) + 1
            health_data[f_url] = {"fails": prev_fails, "last_hits": 0, "last_checked_ts": round(time.time(), 1)}
            if prev_fails >= 2 and f_url not in always_keep:
                if f_url not in sleeping_set:
                    sleeping_set.add(f_url)
                    newly_sleeping += 1

    HEALTH_FILE.write_text(json.dumps(health_data, indent=2), encoding="utf-8")
    SLEEPING_FILE.write_text(json.dumps({
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "total_sleeping": len(sleeping_set),
        "sleeping_urls": sorted(sleeping_set)
    }, indent=2), encoding="utf-8")
    log(f"[SourceHealth] {working_count} working feeds active | {newly_sleeping} moved to Sleeping Pool (Total sleeping: {len(sleeping_set)}).")


# ------------------------------------------------------------------ output (logo-free)
AUTH_LEAK_URL_RE = re.compile(
    r"(?:^|[/?&=])(401|unauthorized|auth[_-]?fail|login\.php|wp-login|/signin|/sign-in)(?:$|[/?&=])",
    re.I,
)


def is_auth_or_leak_url(url):
    if not url:
        return True
    base_u = url.split("|", 1)[0].strip()
    if not re.match(r"^https?://", base_u, re.I):
        return True
    if AUTH_LEAK_URL_RE.search(base_u):
        return True
    return False


def write_playlist(channels, target_path=OUTPUT):
    def q(s):
        return str(s).replace('"', "'").replace("\n", " ")
    lines = ["#EXTM3U"]
    seen_out_urls = set()
    for c in channels:
        raw_url = c["url"]
        ref = ""
        ua = c.get("matched_ua") or UA

        if "|" in raw_url:
            clean_url, extra = raw_url.split("|", 1)
            clean_url = clean_stream_url(clean_url)
            for part in extra.split("&"):
                if "=" in part:
                    k, v = part.split("=", 1)
                    if k.strip().lower() == "referer":
                        ref = v.strip()
                    elif k.strip().lower() == "user-agent":
                        ua = v.strip()
        else:
            clean_url = clean_stream_url(raw_url)

        if is_auth_or_leak_url(clean_url):
            continue
        stream_fp = f"{clean_url}|ua={(ua or '').lower()}|ref={(ref or '').lower()}"
        if stream_fp in seen_out_urls:
            continue
        seen_out_urls.add(stream_fp)

        if "jagobd.com" in clean_url and not ref:
            ref = "https://www.jagobd.com/"
        elif "aynaott.com" in clean_url and not ref:
            ref = "https://web.aynaott.com/"

        tvg_id = clean_tvg_id(c.get("tvg_id", ""))
        lang_attr = f' tvg-language="{q(c.get("stream_lang") or c.get("lang") or "")}"' if (c.get("stream_lang") or c.get("lang")) else ""
        lines.append(f'#EXTINF:-1 tvg-id="{q(tvg_id)}" tvg-name="{q(c["name"])}" '
                     f'tvg-logo=""{lang_attr} group-title="{q(c["group"])}",{c["name"]}')
        if ua:
            lines.append(f"#EXTVLCOPT:http-user-agent={ua}")
        if ref:
            lines.append(f"#EXTVLCOPT:http-referrer={ref}")
        lines.append(clean_url)
    target_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

def write_source_report(alive):
    by_source = defaultdict(list)
    by_domain = defaultdict(list)

    for c in alive:
        src = c.get("source", "Unknown")
        clean_u = c["url"].split("|")[0].strip()
        dom = urllib.parse.urlparse(clean_u).netloc.lower() or "unknown"
        entry = f"{c['name']} [{c['group']}] ({int(c.get('latency', 0) * 1000)}ms | {int(c.get('kbps', 0))}KB/s)"
        by_source[src].append(entry)
        by_domain[dom].append(entry)

    rep = [
        f"=== Global IPTV Source & Channel Breakdown Report ({time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}) ===",
        f"Total High-Speed Alive Streams: {len(alive)}\n",
        "--- 1. SUMMARY BY SOURCE PLATFORM / ENGINE ---"
    ]
    for src, ch_list in sorted(by_source.items(), key=lambda x: -len(x[1])):
        rep.append(f"  * {src}: {len(ch_list)} channels")

    rep.append("\n--- 2. TOP STREAMING SERVERS / DOMAINS ---")
    for dom, ch_list in sorted(by_domain.items(), key=lambda x: -len(x[1]))[:40]:
        rep.append(f"  * {dom}: {len(ch_list)} channels")

    rep.append("\n--- 3. CHANNEL LIST BY SOURCE ENGINE ---")
    for src, ch_list in sorted(by_source.items(), key=lambda x: -len(x[1])):
        rep.append(f"\n[{src}] ({len(ch_list)} channels):")
        for item in sorted(set(ch_list)):
            rep.append(f"  - {item}")

    rep.append("\n--- 4. CHANNEL LIST BY SERVER / DOMAIN (TOP 25) ---")
    for dom, ch_list in sorted(by_domain.items(), key=lambda x: -len(x[1]))[:25]:
        rep.append(f"\n[{dom}] ({len(ch_list)} channels):")
        for item in sorted(set(ch_list)):
            rep.append(f"  - {item}")

    SOURCE_REPORT.write_text("\n".join(rep) + "\n", encoding="utf-8")


def load_missing_priority_keys():
    if not MISSING_CUSTOM_FILE.exists():
        return set()
    keys = set()
    for raw_ln in MISSING_CUSTOM_FILE.read_text(encoding="utf-8", errors="ignore").splitlines():
        ln = raw_ln.strip()
        if not ln or ln.startswith("#"):
            continue
        k = norm(ln)
        if k:
            keys.add(k)
    return keys


def is_priority_missing_channel(ch):
    m_keys = load_missing_priority_keys()
    if not m_keys:
        return False
    nk = norm(ch.get("name", ""))
    return bool(nk and nk in m_keys)


MAX_DEAD_RETRY_RUNS = 3
DEAD_RETRY_STATE = Path("dead_retry_state.json")


def load_dead_retry_state():
    if not DEAD_RETRY_STATE.exists():
        return {}
    try:
        data = json.loads(DEAD_RETRY_STATE.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_dead_retry_state(state_map):
    tmp_p = DEAD_RETRY_STATE.with_suffix(".tmp")
    tmp_p.write_text(json.dumps(state_map, indent=2), encoding="utf-8")
    tmp_p.replace(DEAD_RETRY_STATE)


def load_m3u_candidates_from_path(path, source_tag="ExistingPlaylist"):
    if not path.exists():
        return []
    text = path.read_text(encoding="utf-8", errors="ignore")
    out = []
    meta = None
    vlc_ua, vlc_ref = "", ""
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line == "#EXTM3U":
            continue
        if line.startswith("#EXTINF"):
            def attr(k):
                m = re.search(rf'{k}="([^"]*)"', line, re.I)
                return m.group(1).strip() if m else ""
            name = line.rsplit(",", 1)[-1].strip() if "," in line else "Unknown"
            meta = {
                "name": name,
                "tvg_id": clean_tvg_id(attr("tvg-id")),
                "group": attr("group-title") or "Others",
                "lang": normalize_lang_code(attr("tvg-language") or attr("language")),
                "source": source_tag,
                "from_existing_playlist": True,
            }
            vlc_ua, vlc_ref = "", ""
        elif line.startswith("#EXTVLCOPT:"):
            opt = line.split(":", 1)[1].strip()
            if opt.lower().startswith("http-user-agent="):
                vlc_ua = opt.split("=", 1)[1].strip()
            elif opt.lower().startswith("http-referrer="):
                vlc_ref = opt.split("=", 1)[1].strip()
        elif meta and not line.startswith("#"):
            if re.match(r"^https?://", line):
                full_u = clean_stream_url(line)
                if "|" not in full_u and (vlc_ua or vlc_ref):
                    parts = []
                    if vlc_ua:
                        parts.append(f"User-Agent={vlc_ua}")
                    if vlc_ref:
                        parts.append(f"Referer={vlc_ref}")
                    full_u = f"{full_u}|{'&'.join(parts)}"
                meta["url"] = full_u
                out.append(meta)
            meta = None
            vlc_ua, vlc_ref = "", ""
    return out


def load_existing_playlist_candidates():
    return load_m3u_candidates_from_path(OUTPUT, source_tag="ExistingPlaylist")


def get_unified_dead_backup_candidates():
    """Loads and merges all legacy dead backup files into a single deduplicated registry."""
    merged = []
    seen_fp = set()
    for p, tag in (
        (DEAD_LINKS_BACKUP, "DeadBackupRetry"),
        (DEAD_CHANNELS_BACKUP, "DeadChannelsBackupRetry"),
        (Path("dead_channels_backup.m3u"), "LowerDeadBackup"),
    ):
        if not p.exists():
            continue
        for item in load_m3u_candidates_from_path(p, source_tag=tag):
            fp = build_stream_identity_fingerprint(item.get("url", ""))
            if fp and fp not in seen_fp:
                seen_fp.add(fp)
                merged.append(item)
    return merged


def load_dead_backup_candidates():
    return get_unified_dead_backup_candidates()


def load_custom_channel_names():
    if not CUSTOM_CHANNELS_FILE.exists():
        return []
    names = []
    seen_k = set()
    for raw_ln in CUSTOM_CHANNELS_FILE.read_text(encoding="utf-8", errors="ignore").splitlines():
        ln = raw_ln.strip()
        if not ln or ln.startswith("#"):
            continue
        k = norm(ln)
        if k and k not in seen_k:
            seen_k.add(k)
            names.append(ln)
    return names


def sync_custom_playlist_and_missing(alive_channels, checked_items, id_to_name):
    legacy_custom_file = Path("playlist_custom.m3u")
    if legacy_custom_file.exists():
        try:
            legacy_cands = load_m3u_candidates_from_path(legacy_custom_file, source_tag="LegacyCustom")
            if legacy_cands:
                existing_names = load_custom_channel_names()
                existing_norm = {norm(x) for x in existing_names}
                migrated_names = list(existing_names)
                added_cnt = 0
                for lc in legacy_cands:
                    lnm = (lc.get("name") or "").strip()
                    if lnm and norm(lnm) not in existing_norm:
                        existing_norm.add(norm(lnm))
                        migrated_names.append(lnm)
                        added_cnt += 1
                if added_cnt > 0 or CUSTOM_CHANNELS_FILE.exists():
                    CUSTOM_CHANNELS_FILE.write_text("\n".join(migrated_names) + "\n", encoding="utf-8")
                    verified_after = {norm(x) for x in load_custom_channel_names()}
                    all_migrated_ok = all(
                        norm(lc.get("name", "")) in verified_after
                        for lc in legacy_cands if norm(lc.get("name", ""))
                    )
                    if all_migrated_ok:
                        legacy_custom_file.unlink(missing_ok=True)
                        log(f"[CustomPlaylist-Unified] Migrated {added_cnt} legacy channel(s) to {CUSTOM_CHANNELS_FILE} & removed playlist_custom.m3u safely.")
                    else:
                        log("[CustomPlaylist-Safe] Migration verification pending; keeping playlist_custom.m3u intact.")
                else:
                    log("[CustomPlaylist-Safe] No migratable channel names in playlist_custom.m3u; keeping file intact.")
            else:
                legacy_custom_file.unlink(missing_ok=True)
                log("[CustomPlaylist-Unified] Empty playlist_custom.m3u cleaned up.")
        except Exception as e:
            log(f"[CustomPlaylist-Safe] Migration skipped due to error (file preserved): {e}")
    return _sync_custom_playlist_and_missing_run(alive_channels, checked_items, id_to_name)


def _sync_custom_playlist_and_missing_run(alive_channels, checked_items, id_to_name):
    custom_names = load_custom_channel_names()
    if not custom_names:
        return

    live_url_to_item = {}
    for c in alive_channels:
        clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
        if clean_u:
            live_url_to_item[clean_u] = dict(c)

    for c in checked_items:
        if c.get("checked") and c.get("alive"):
            clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
            if clean_u and not is_auth_or_leak_url(clean_u) and clean_u not in live_url_to_item:
                c_copy = dict(c)
                if not c_copy.get("group") or c_copy.get("group") == "Others":
                    c_copy["group"] = "Bangladesh"
                live_url_to_item[clean_u] = c_copy

    main_pl_cands = load_m3u_candidates_from_path(OUTPUT, source_tag="ExistingPlaylist")
    dead_backup_cands = get_unified_dead_backup_candidates()

    main_url_set = {
        clean_stream_url(mc.get("url", "").split("|")[0].strip())
        for mc in main_pl_cands
        if clean_stream_url(mc.get("url", "").split("|")[0].strip())
    }

    by_key = defaultdict(list)
    for cand in (main_pl_cands + dead_backup_cands):
        nk = norm(cand.get("name", ""))
        if nk:
            by_key[nk].append(cand)

    matched_custom = []
    seen_custom_urls = set()
    recovered_dead_urls = set()
    added_to_main_items = []
    missing_names = []

    dead_url_set = {
        clean_stream_url(dc.get("url", "").split("|")[0].strip())
        for dc in dead_backup_cands
        if clean_stream_url(dc.get("url", "").split("|")[0].strip())
    }

    for raw_ch_name in custom_names:
        ckey = norm(raw_ch_name)
        found_for_ch = []

        for cand in by_key.get(ckey, []):
            clean_u = clean_stream_url(cand.get("url", "").split("|")[0].strip())
            if not clean_u or clean_u in seen_custom_urls:
                continue
            if clean_u in live_url_to_item:
                seen_custom_urls.add(clean_u)
                item = dict(live_url_to_item[clean_u])
                item["name"] = raw_ch_name
                found_for_ch.append(item)
                if clean_u in dead_url_set:
                    recovered_dead_urls.add(clean_u)

        if found_for_ch:
            matched_custom.extend(found_for_ch)
            for m_item in found_for_ch:
                m_u = clean_stream_url(m_item.get("url", "").split("|")[0].strip())
                if m_u and m_u not in main_url_set:
                    main_url_set.add(m_u)
                    m_copy = dict(m_item)
                    if not m_copy.get("group") or m_copy.get("group") == "Others":
                        m_copy["group"] = "Bangladesh"
                    added_to_main_items.append(m_copy)
        else:
            missing_names.append(raw_ch_name)

    if added_to_main_items:
        merged_main = list(alive_channels) + added_to_main_items
        write_playlist(merged_main, OUTPUT)
        alive_channels.extend(added_to_main_items)
        log(f"[MainPlaylist-Synced] {len(added_to_main_items)} ti custom live link {OUTPUT} e jukto kora holo.")

    if matched_custom:
        write_playlist(matched_custom, CUSTOM_PLAYLIST_FILE)
        log(f"[CustomPlaylist] playlist.m3u o Dead_channels_backup.m3u theke {len(matched_custom)} ti sochol link {CUSTOM_PLAYLIST_FILE} e neya holo.")

    if missing_names:
        MISSING_CUSTOM_FILE.write_text("\n".join(missing_names) + "\n", encoding="utf-8")
        log(f"[MissingCustom] {len(missing_names)} ti custom channel {MISSING_CUSTOM_FILE} e save hoyeche.")
    else:
        MISSING_CUSTOM_FILE.unlink(missing_ok=True)

    moved_custom_urls = {
        clean_stream_url(x.get("url", "").split("|")[0].strip())
        for x in matched_custom
        if clean_stream_url(x.get("url", "").split("|")[0].strip()) in recovered_dead_urls
    }
    if moved_custom_urls and DEAD_CHANNELS_BACKUP.exists():
        remaining_dead = [
            dc for dc in dead_backup_cands
            if clean_stream_url(dc.get("url", "").split("|")[0].strip()) not in moved_custom_urls
        ]
        if remaining_dead:
            write_playlist(remaining_dead, DEAD_CHANNELS_BACKUP)
        else:
            DEAD_CHANNELS_BACKUP.unlink(missing_ok=True)
        log(f"[DeadBackup-Cleaned] {len(moved_custom_urls)} ti sochol link {DEAD_CHANNELS_BACKUP} theke custom playlist e sthanantor kora holo.")






def apply_category_level_recovery(alive_channels, all_items):
    """
    Category-Level Recovery System (TestBot V3):
    - If Bangladesh drops by >=50% vs previous playlist, restores missing Bangladesh channels.
    - If Hindi Movies drops by >=50%, emits a clear CategoryAlert and restores missing Hindi Movies channels.
    - If any category becomes completely empty (0) while previously non-empty, restores prior category entries.
    """
    if not PLAYLIST_BACKUP_SNAPSHOT.exists():
        return alive_channels

    try:
        prev_cands = load_m3u_candidates_from_path(PLAYLIST_BACKUP_SNAPSHOT, source_tag="CategoryRecoverySnapshot")
    except Exception:
        return alive_channels

    if not prev_cands:
        return alive_channels

    prev_by_grp = defaultdict(list)
    seen_prev_u_by_grp = defaultdict(set)
    for pc in prev_cands:
        p_grp = (pc.get("group") or "").strip()
        p_u = clean_stream_url(pc.get("url", "").split("|")[0].strip())
        if p_grp in ALLOWED_GROUPS and p_u and p_u not in seen_prev_u_by_grp[p_grp]:
            seen_prev_u_by_grp[p_grp].add(p_u)
            prev_by_grp[p_grp].append(pc)

    if not prev_by_grp:
        return alive_channels

    current_urls = {clean_stream_url(c.get("url", "").split("|")[0].strip()) for c in alive_channels}
    curr_by_grp = Counter(c.get("group") for c in alive_channels)

    recovered_additions = []
    for grp_name, old_list in prev_by_grp.items():
        old_cnt = len(old_list)
        if old_cnt == 0:
            continue
        new_cnt = curr_by_grp.get(grp_name, 0)
        is_empty_drop = (new_cnt == 0)
        is_half_drop = (new_cnt < old_cnt * 0.50)

        if is_empty_drop or is_half_drop:
            if grp_name == "Hindi Movies" and is_half_drop:
                log(f"[CategoryAlert] Hindi Movies dropped >=50% ({new_cnt}/{old_cnt})! Running category recovery.")
            elif grp_name == "Bangladesh" and is_half_drop:
                log(f"[CategoryAlert] Bangladesh dropped >=50% ({new_cnt}/{old_cnt})! Running category recovery.")
            elif is_empty_drop:
                log(f"[CategoryAlert] Category '{grp_name}' became empty (0/{old_cnt})! Restoring previous category channels.")

            added_for_grp = 0
            for old_item in old_list:
                u_c = clean_stream_url(old_item.get("url", "").split("|")[0].strip())
                if not u_c or u_c in current_urls:
                    continue
                item_copy = dict(old_item)
                item_copy["source"] = "CategoryRecovery"
                item_copy["from_dead_recovery"] = True
                recovered_additions.append(item_copy)
                current_urls.add(u_c)
                added_for_grp += 1

            if added_for_grp:
                log(f"[CategoryRecovery] Restored {added_for_grp} channel(s) for '{grp_name}'.")

    if recovered_additions:
        return list(alive_channels) + recovered_additions
    return alive_channels

# ------------------------------------------------------------------ TestBot V2: Multi-Time Validator, Ranking, Recovery & Dashboard
PREMIUM_BRAND_RE = re.compile(
    r"\b(hbo|star sports|sony ten|sony sports|ten sports|t sports|willow|eurosport|"
    r"bein sports|sky sports|tnt sports|fox sports|espn|dazn|star movies|star gold|"
    r"sony max|sony pix|zee cinema|zee bangla cinema|jalsha movies|colors cineplex|"
    r"discovery|animal planet|national geographic|nat geo|history|bbc earth|cartoon network|"
    r"disney|nickelodeon|star plus|star jalsha|zee tv|zee bangla|sony sab|sony aath)\b",
    re.I,
)


def create_playlist_snapshot():
    """Creates a safe pre-run snapshot of playlist.m3u for automatic rollback recovery."""
    try:
        if OUTPUT.exists() and OUTPUT.stat().st_size > 200:
            PLAYLIST_BACKUP_SNAPSHOT.write_bytes(OUTPUT.read_bytes())
    except Exception as e:
        log(f"[Recovery] Snapshot warning: {e}")


def restore_playlist_snapshot():
    """Restores previous good playlist.m3u if current run fails or produces broken output."""
    try:
        if PLAYLIST_BACKUP_SNAPSHOT.exists() and PLAYLIST_BACKUP_SNAPSHOT.stat().st_size > 200:
            OUTPUT.write_bytes(PLAYLIST_BACKUP_SNAPSHOT.read_bytes())
            log("[Recovery] Broken/incomplete run detected -> Previous good playlist.m3u restored!")
            return True
    except Exception as e:
        log(f"[Recovery] Restore error: {e}")
    return False


def load_stream_history():
    if not STREAM_HISTORY_FILE.exists():
        return {}
    try:
        data = json.loads(STREAM_HISTORY_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def update_multi_time_history_and_rank(items, alive_channels, epg_channel_ids):
    """
    Intelligent Recovery Engine & Multi-Time Validator:
    1. Updates 24-hour rolling check history (3-5 runs) & computes 0-100 Stream Quality Score.
    2. Smart Primary/Backup Failover: If previous Primary is Offline or Slow, automatically promotes
       the highest-scoring Working Backup (e.g., Backup 2) to Primary.
    3. Self-Healing Primary Restoration: If an old Primary comes back online later, evaluates its
       Quality Score & 24h stability and restores it to Primary only when it outperforms the active stream.
    """
    now_ts = time.time()
    cutoff_ts = now_ts - HISTORY_WINDOW_SECONDS
    history = load_stream_history()

    # Load previous active primary URL per (group, canonical_name) from snapshot or history metadata
    prev_primary_by_channel = {}
    if PLAYLIST_BACKUP_SNAPSHOT.exists():
        try:
            for prev_c in load_m3u_candidates_from_path(PLAYLIST_BACKUP_SNAPSHOT, source_tag="Snapshot"):
                raw_nm = prev_c.get("name", "")
                if "(Backup" in raw_nm:
                    continue
                g_key = prev_c.get("group") or "Others"
                c_key = norm(raw_nm) or raw_nm.lower()
                u_clean = clean_stream_url(prev_c.get("url", "").split("|")[0].strip())
                if c_key and u_clean and (g_key, c_key) not in prev_primary_by_channel:
                    prev_primary_by_channel[(g_key, c_key)] = u_clean
        except Exception:
            pass

    for c in items:
        if not c.get("checked"):
            continue
        clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
        if not clean_u:
            continue
        rec = history.get(clean_u) or {"checks": []}
        checks = [
            chk for chk in rec.get("checks", [])
            if isinstance(chk, dict) and float(chk.get("ts", 0)) >= cutoff_ts
        ]
        checks.append({
            "ts": round(now_ts, 1),
            "ok": 1 if c.get("alive") else 0,
            "lat": round(float(c.get("latency") or 0.0), 3),
            "kbps": round(float(c.get("kbps") or 0.0), 1),
        })
        rec["checks"] = checks[-8:]
        history[clean_u] = rec

    pruned_history = {}
    for u, rec in history.items():
        valid_chks = [
            chk for chk in rec.get("checks", [])
            if isinstance(chk, dict) and float(chk.get("ts", 0)) >= cutoff_ts
        ]
        if valid_chks:
            pruned_history[u] = {"checks": valid_chks}

    tmp_h = STREAM_HISTORY_FILE.with_suffix(".tmp")
    tmp_h.write_text(json.dumps(pruned_history), encoding="utf-8")
    tmp_h.replace(STREAM_HISTORY_FILE)

    grouped = defaultdict(list)
    for c in alive_channels:
        clean_u = clean_stream_url(c.get("url", "").split("|")[0].strip())
        chks = pruned_history.get(clean_u, {}).get("checks", [])
        total_c = max(len(chks), 1)
        ok_c = sum(int(x.get("ok", 0)) for x in chks) if chks else 1
        avail_ratio = ok_c / total_c
        avg_kbps = (
            sum(float(x.get("kbps", 0)) for x in chks if x.get("ok")) / max(ok_c, 1)
            if chks else float(c.get("kbps") or 0.0)
        )
        avg_lat = (
            sum(float(x.get("lat", 0)) for x in chks if x.get("ok")) / max(ok_c, 1)
            if chks else float(c.get("latency") or 1.5)
        )

        # Multi-Time Stability Gate (3-5 checks): drop chronically unstable streams
        if total_c >= 3 and avail_ratio < 0.60:
            continue

        tid = clean_tvg_id(c.get("tvg_id", "")).lower()
        has_epg = bool(tid and (tid in epg_channel_ids or tid.split("@")[0] in epg_channel_ids))

        # Stream Quality Score (0 to 100 scale, without resolution detection)
        avail_score = avail_ratio * 40.0
        speed_score = min(avg_kbps / 10.0, 25.0)
        latency_score = max(0.0, 15.0 - (avg_lat * 5.0))
        src_rank = SOURCE_RANK.get(c.get("source", ""), 12)
        reliability_score = max(0.0, 10.0 - (src_rank * 0.7))
        verified_stable = total_c >= 3 and avail_ratio >= 0.66
        stability_bonus = 6.0 if verified_stable else (2.5 if total_c == 2 and ok_c == 2 else 0.0)
        epg_bonus = 4.0 if has_epg else 0.0

        quality_score = round(min(100.0, avail_score + speed_score + latency_score + reliability_score + stability_bonus + epg_bonus), 2)
        c["avail_24h"] = round(avail_ratio * 100.0, 1)
        c["checks_24h"] = total_c
        c["verified_stable"] = verified_stable
        c["has_epg"] = has_epg
        c["quality_score"] = quality_score
        c["rank_score"] = quality_score
        c["clean_url"] = clean_u

        grp = c.get("group") or "Others"
        canon = norm(c.get("name", "")) or c.get("name", "").lower()
        grouped[(grp, canon)].append(c)

    promoted_backups_cnt = 0
    restored_primaries_cnt = 0
    ranked_final = []

    for (grp, canon), cands in grouped.items():
        cands_sorted = sorted(
            cands,
            key=lambda x: (-x.get("quality_score", 0.0), float(x.get("latency", 99.0)), -float(x.get("kbps", 0.0))),
        )
        prev_prim_u = prev_primary_by_channel.get((grp, canon))

        if prev_prim_u and cands_sorted:
            top_cand = cands_sorted[0]
            prev_prim_cand = next((x for x in cands_sorted if x.get("clean_url") == prev_prim_u), None)

            if prev_prim_cand is None:
                # Previous Primary went Offline -> Backup automatically promoted to Primary
                promoted_backups_cnt += 1
            elif prev_prim_cand.get("clean_url") != top_cand.get("clean_url"):
                # Previous Primary is alive, check if it is Slow/degraded vs Best Backup,
                # or if it recovered with strong quality & stability (within 4 pts of top candidate)
                score_gap = top_cand.get("quality_score", 0.0) - prev_prim_cand.get("quality_score", 0.0)
                if prev_prim_cand.get("latency", 99.0) <= 1.8 and prev_prim_cand.get("kbps", 0.0) >= 40.0 and score_gap <= 4.0:
                    # Recovered old Primary has good quality -> keep/restore as Primary
                    cands_sorted.remove(prev_prim_cand)
                    cands_sorted.insert(0, prev_prim_cand)
                    restored_primaries_cnt += 1
                else:
                    # Old Primary is Slow/degraded -> promote faster Working Backup to Primary
                    promoted_backups_cnt += 1

        chosen = cands_sorted[: 1 + MAX_BACKUPS_PER_CHANNEL]
        for idx, ch_item in enumerate(chosen):
            ch_item["is_primary"] = idx == 0
            ch_item["backup_index"] = idx
            base_clean_name = re.sub(r"\s*\(Backup\s*\d+\)$", "", ch_item["name"], flags=re.I).strip()
            if idx == 0:
                ch_item["name"] = base_clean_name
            else:
                ch_item["name"] = f"{base_clean_name} (Backup {idx})"
            ranked_final.append(ch_item)

    if promoted_backups_cnt or restored_primaries_cnt:
        log(
            f"[RecoveryEngine] Backup->Primary failover: {promoted_backups_cnt} ti channel | "
            f"Recovered old Primary restored: {restored_primaries_cnt} ti channel"
        )

    return ranked_final

def update_monitoring_dashboard(alive, items, prev_urls, elapsed_sec, discovery_state=None, discovery_metrics=None, raw_pool_count=0, recovered_count=0):
    """Generates dashboard_summary.json and updates README.md with Live Monitoring & Discovery Dashboard."""
    if discovery_state is None:
        discovery_state = load_discovery_state()
    if discovery_metrics is None:
        discovery_metrics = {}

    alive_urls = {clean_stream_url(c["url"].split("|")[0].strip()) for c in alive}
    newly_found = len(alive_urls - prev_urls)
    offline_cnt = sum(1 for c in items if c.get("checked") and not c.get("alive"))
    primary_cnt = sum(1 for c in alive if c.get("is_primary", True))
    epg_cnt = sum(1 for c in alive if c.get("has_epg"))
    prem_cnt = sum(1 for c in alive if PREMIUM_BRAND_RE.search(c.get("name", "")))

    today_utc = time.strftime("%Y-%m-%d", time.gmtime())
    daily_seen = discovery_state.get("daily_seen_tracker") or {}
    if not isinstance(daily_seen, dict):
        daily_seen = {}

    prior_ch_keys = set(discovery_state.get("known_channel_keys", []))
    current_ch_keys = {norm(c.get("name", "")) for c in alive if norm(c.get("name", ""))}
    today_ch_rec = daily_seen.get(today_utc) or {"channels": [], "domains": [], "sources": []}
    today_ch_set = set(today_ch_rec.get("channels", [])) | (current_ch_keys - prior_ch_keys)
    today_ch_rec["channels"] = sorted(today_ch_set)
    brand_new_channels_today = len(today_ch_set)
    discovery_state["known_channel_keys"] = sorted(prior_ch_keys | current_ch_keys)

    prior_domains = set(discovery_state.get("known_domains", []))
    current_domains = {
        urllib.parse.urlparse(c["url"].split("|")[0].strip()).netloc.lower()
        for c in alive if c.get("url", "").startswith("http")
    }
    current_domains.discard("")
    today_dom_set = set(today_ch_rec.get("domains", [])) | (current_domains - prior_domains)
    today_ch_rec["domains"] = sorted(today_dom_set)
    new_domains_today = len(today_dom_set)
    discovery_state["known_domains"] = sorted(prior_domains | current_domains)

    today_src_set = set(today_ch_rec.get("sources", []))
    if int(discovery_metrics.get("new_sources_today", 0)) > 0:
        today_src_set.add(f"run_{int(time.time())}_{int(discovery_metrics.get('new_sources_today', 0))}")
    today_ch_rec["sources"] = sorted(today_src_set)
    daily_seen[today_utc] = today_ch_rec

    for old_d in sorted(daily_seen.keys())[:-30]:
        daily_seen.pop(old_d, None)
    discovery_state["daily_seen_tracker"] = daily_seen

    # Count failed sources from source_health.json
    failed_sources_cnt = 0
    try:
        if HEALTH_FILE.exists():
            h_map = json.loads(HEALTH_FILE.read_text(encoding="utf-8"))
            failed_sources_cnt = sum(1 for _u, st in h_map.items() if int(st.get("fails", 0) or 0) >= 2)
    except Exception:
        pass

    cat_counts = Counter(c.get("group", "Others") for c in alive)
    top_sources = Counter(c.get("source", "Unknown") for c in alive)
    now_utc = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
    today_str = today_utc

    actual_pl_count = OUTPUT.read_text(encoding="utf-8", errors="ignore").count("#EXTINF") if OUTPUT.exists() else len(alive)
    total_sources_disc = int(discovery_metrics.get("total_sources_discovered") or len(discovery_state.get("known_sources", [])))
    new_sources_today = int(discovery_metrics.get("new_sources_today", 0))
    total_channels_found = max(raw_pool_count, len(items), actual_pl_count)
    duplicate_channels_cnt = max(0, raw_pool_count - len(items))

    # Update daily discovery history
    daily_hist = discovery_state.get("daily_history") or {}
    daily_hist[today_str] = {
        "new_sources": new_sources_today,
        "new_channels": brand_new_channels_today,
        "active_channels": actual_pl_count,
        "recovered_channels": recovered_count,
    }
    # Keep last 30 days of discovery history
    for old_day in sorted(daily_hist.keys())[:-30]:
        daily_hist.pop(old_day, None)
    discovery_state["daily_history"] = daily_hist
    save_discovery_state(discovery_state)

    discovery_summary = {
        "total_sources_discovered": total_sources_disc,
        "new_sources_today": new_sources_today,
        "new_domains_today": new_domains_today,
        "github_playlists_discovered": int(discovery_metrics.get("github_sources_found", 0)),
        "recursive_playlists_discovered": int(discovery_metrics.get("recursive_playlists_found", 0)),
        "all_discovered_streams": int(discovery_metrics.get("all_discovered_total") or total_channels_found),
        "backup_and_recovery_streams": int(discovery_metrics.get("backup_and_recovery_total") or offline_cnt),
        "total_channels_found": total_channels_found,
        "new_channels_today": brand_new_channels_today,
        "active_channels": actual_pl_count,
        "recovered_channels": recovered_count,
        "duplicate_channels": duplicate_channels_cnt,
        "failed_sources": failed_sources_cnt,
    }

    summary = {
        "updated_at": now_utc,
        "status": "SUCCESS",
        "runtime_seconds": elapsed_sec,
        "total_active_streams": actual_pl_count,
        "unique_primary_channels": primary_cnt,
        "newly_added_streams": newly_found,
        "offline_filtered_streams": offline_cnt,
        "epg_matched_streams": epg_cnt,
        "verified_public_premium_brand_streams": prem_cnt,
        "discovery_dashboard": discovery_summary,
        "category_breakdown": dict(cat_counts.most_common()),
        "source_breakdown": dict(top_sources.most_common()),
    }
    DASHBOARD_JSON_FILE.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    cat_rows = "\n".join(f"| {g} | {n} |" for g, n in cat_counts.most_common())
    dashboard_md = (
        "<!-- TESTBOT_DASHBOARD_START -->\n"
        "## TestBot V2 Live Monitoring & Discovery Dashboard\n\n"
        f"- **Last Updated:** `{now_utc}`\n"
        f"- **Total Active Streams (Primary + Backup):** `{actual_pl_count}`\n"
        f"- **Unique Primary Channels:** `{primary_cnt}`\n"
        f"- **Offline / Blocked / 401 Filtered:** `{offline_cnt}`\n"
        f"- **EPG-Matched Streams:** `{epg_cnt}`\n"
        f"- **Verified Public/FAST Premium-Brand Streams:** `{prem_cnt}`\n\n"
        "### Discovery Engine Metrics\n"
        "| Metric | Value |\n"
        "| :--- | ---: |\n"
        f"| Total Sources Discovered | {total_sources_disc:,} |\n"
        f"| New Sources Today | {new_sources_today:,} |\n"
        f"| New Domains Discovered Today | {new_domains_today:,} |\n"
        f"| Total Channels Found (Pool) | {total_channels_found:,} |\n"
        f"| New Channels Today | {brand_new_channels_today:,} |\n"
        f"| Active Channels | {actual_pl_count:,} |\n"
        f"| Recovered Channels | {recovered_count:,} |\n"
        f"| Duplicate Channels Filtered | {duplicate_channels_cnt:,} |\n"
        f"| Failed Sources (Sleeping/Dead) | {failed_sources_cnt:,} |\n\n"
        "### Category Breakdown\n"
        "| Category | Active Streams |\n"
        "| :--- | ---: |\n"
        f"{cat_rows}\n"
        "<!-- TESTBOT_DASHBOARD_END -->\n"
    )

    try:
        if README_FILE.exists():
            existing = README_FILE.read_text(encoding="utf-8", errors="ignore")
            if "<!-- TESTBOT_DASHBOARD_START -->" in existing and "<!-- TESTBOT_DASHBOARD_END -->" in existing:
                updated_readme = re.sub(
                    r"<!-- TESTBOT_DASHBOARD_START -->.*?<!-- TESTBOT_DASHBOARD_END -->\n?",
                    dashboard_md,
                    existing,
                    flags=re.S,
                )
            else:
                updated_readme = existing.rstrip() + "\n\n" + dashboard_md
        else:
            updated_readme = "# TestBot V2 Autonomous IPTV Pipeline\n\n" + dashboard_md
        README_FILE.write_text(updated_readme, encoding="utf-8")
    except Exception as e:
        log(f"[Dashboard] README update info: {e}")

    log(
        f"[DiscoveryDashboard] Sources: {total_sources_disc} (+{new_sources_today} today) | "
        f"Pool: {total_channels_found} | Active: {actual_pl_count} (+{brand_new_channels_today} new) | "
        f"Recovered: {recovered_count} | Dupes: {duplicate_channels_cnt} | Failed Sources: {failed_sources_cnt}"
    )


def ensure_repo_gitignore():
    gi = Path(".gitignore")
    rules = [
        "*.tmp",
        "__pycache__/",
        "*.pyc",
        "check_checkpoint.json",
        # Persistent state files are tracked across runs for 24h stability & historical recovery
        "analyzed_scripts_report.json",
        "synthesized_channels.json",
        "synthesized_channel_scraper_full.txt",
        "bot_report.txt",
        "source_report.txt",
        "dead_links_backup.m3u",
        "Dead_channels_backup.m3u",
        ".playlist_last_good.m3u",
    ]
    existing = gi.read_text(encoding="utf-8", errors="ignore").splitlines() if gi.exists() else []
    existing_set = {ln.strip() for ln in existing if ln.strip()}
    added = False
    for r in rules:
        if r not in existing_set:
            existing.append(r)
            existing_set.add(r)
            added = True
    if added or not gi.exists():
        gi.write_text("\n".join(existing).rstrip() + "\n", encoding="utf-8")


def main():
    start_time = time.time()
    ensure_repo_gitignore()
    create_playlist_snapshot()
    prev_existing = load_existing_playlist_candidates()
    prev_urls = {clean_stream_url(x["url"].split("|")[0].strip()) for x in prev_existing if x.get("url")}
    discovery_state = load_discovery_state()
    discovery_metrics = {}
    raw_pool_count = 0
    id_to_name, name_to_id, epg_channel_ids = fetch_official_channel_names()

    ckpt = load_checkpoint()
    if ckpt:
        items = ckpt.get("channels", [])
        checked_feed_urls = ckpt.get("checked_feed_urls", [])
        original_created_at = ckpt.get("created_at", start_time)
    else:
        pool = []
        checked_feed_urls = []
        original_created_at = start_time

        scrapers = (
            ("AynaOTT", scrape_aynaott),
            ("JagoBD", scrape_jagobd),
            ("InternetSources", lambda: scrape_discovered_and_global_feeds(checked_feed_urls, discovery_state, discovery_metrics)),
            ("AdaptiveRepos", scrape_adaptive_repos),
            ("IPTV-org", scrape_iptv_org_base),
        )
        for name, fn in scrapers:
            try:
                pool.extend(fn())
            except Exception as e:
                log(f"[{name}] error: {e}")

        existing_links = load_existing_playlist_candidates()
        if existing_links:
            log(f"[Preserve-Existing] Ager playlist.m3u theke {len(existing_links)} ti link check-pool e jukto kora holo; live test e dead holei shudhu bad jabe.")
            pool.extend(existing_links)

        dead_retry_links = load_dead_backup_candidates()
        if dead_retry_links:
            log(f"[Dead-Retry] Ager {DEAD_LINKS_BACKUP} theke {len(dead_retry_links)} ti dead link punoray check-pool e jukto kora holo.")
            for dl in dead_retry_links:
                dl["from_dead_recovery"] = True
            pool.extend(dead_retry_links)

        synth_script_path = Path("synthesized_channel_scraper.py")
        if synth_script_path.exists():
            try:
                import subprocess
                log("[Synth-Engine] Running synthesized_channel_scraper.py before main pool merge...")
                subprocess.run([sys.executable, str(synth_script_path)], timeout=600, check=False)
            except Exception as e:
                log(f"[Synth-Engine] Execution warning: {e}")

        if SYNTH_PLAYLIST_FILE.exists():
            synth_links = load_m3u_candidates_from_path(SYNTH_PLAYLIST_FILE, source_tag="SynthesizedScraper")
            if synth_links:
                log(f"[Synth-Pool] {SYNTH_PLAYLIST_FILE} theke {len(synth_links)} ti link check-pool e neya holo.")
                pool.extend(synth_links)

        priority_keys = load_missing_priority_keys() | {norm(n) for n in load_custom_channel_names() if norm(n)}
        if priority_keys:
            log(f"[Priority-Missing] missing_custom.txt theke {len(priority_keys)} ti missing channel high priority te khoja hocche.")

        raw_pool_count = len(pool)
        seen, items = set(), []
        expanded_pool = []
        for c in pool:
            expanded_pool.append(c)
            alt_xt = generate_xtream_alt_candidate(c.get("url", ""))
            if alt_xt:
                c_alt = dict(c)
                c_alt["url"] = alt_xt
                c_alt["xtream_variant"] = True
                expanded_pool.append(c_alt)

        for c in expanded_pool:
            raw = canonicalize_stream_url(c["url"])
            is_prio = bool(priority_keys and norm(c.get("name", "")) in priority_keys)
            if not raw:
                continue
            if raw in seen:
                continue
            if not is_prio and is_blocked_or_non_tv(c):
                continue
            if any(b in c["url"] for b in BLOCK_URLS):
                continue

            pre_grp = classify_by_language_and_name(c)
            if not is_prio and pre_grp == "DROP":
                continue

            seen.add(raw)
            c["checked"] = False
            c["priority_missing"] = is_prio
            items.append(c)

        items.sort(key=lambda x: (not x.get("priority_missing", False), -regional_discovery_score(x)))

        log(f"Total unique BD/Bangla-Hindi/English/Informative/Kids candidate: {len(items)}")
        save_checkpoint(items, checked_feed_urls, original_created_at)

    paused = check_all_with_resume(items, checked_feed_urls, start_time, original_created_at)
    if paused:
        done_cnt = sum(1 for c in items if c.get("checked"))
        alive_cnt = sum(1 for c in items if c.get("alive"))
        log(f"[PAUSED] Time limit ({MAX_RUNTIME_SECONDS}s) reached! Progress saved: {done_cnt}/{len(items)} checked ({alive_cnt} alive). Poroborti run e ekhan thekei resume hobe.")
        return 0

    alive_raw = [c for c in items if c.get("alive")]

    priority_keys = load_missing_priority_keys()
    alive = []
    for c in alive_raw:
        is_prio = bool(c.get("priority_missing") or (priority_keys and norm(c.get("name", "")) in priority_keys))
        grp = classify_by_language_and_name(c)
        if grp not in ALLOWED_GROUPS:
            if is_prio and not is_blocked_or_non_tv(c):
                grp = c.get("group") if c.get("group") in ALLOWED_GROUPS else "Unclassified"
            else:
                continue
        if (not is_prio and c["source"] not in ("AynaOTT", "JagoBD")
                and grp in ("Bangladesh", "Kolkata Movies", "Bangla Music")
                and any(h in c["url"].lower() for h in NOT_BANGLA_HOSTS)):
            continue
        c["group"] = grp
        alive.append(c)

    update_source_health(checked_feed_urls, alive)

    log(f"High-Speed Alive (Filtered Groups only): {len(alive)} / {len(items)}")

    prev = OUTPUT.read_text(encoding="utf-8", errors="ignore").count("#EXTINF") if OUTPUT.exists() else 0
    if prev >= 20 and len(alive) < prev * MIN_KEEP_RATIO:
        log(f"[SAFETY] Alive ({len(alive)}) ager playlist ({prev}) er theke onek kom. Rollback recovery chalano hocche.")
        restore_playlist_snapshot()
        CHECKPOINT_FILE.unlink(missing_ok=True)
        return 1

    for c in alive:
        tid = clean_tvg_id(c.get("tvg_id", "")).lower()
        tid_base = tid.split("@")[0]

        if tid in id_to_name:
            c["name"] = id_to_name[tid]
        elif tid_base in id_to_name:
            c["name"] = id_to_name[tid_base]
        else:
            c["name"] = clean_display_name(c["name"])
            nk_match = norm(c["name"])
            if nk_match and nk_match in name_to_id:
                matched_cid = name_to_id[nk_match]
                if not tid:
                    c["tvg_id"] = matched_cid
                if matched_cid.lower() in id_to_name:
                    c["name"] = id_to_name[matched_cid.lower()]

    alive = [c for c in alive if not is_garbage_channel_name(c["name"])]

    before_rank = len(alive)
    alive = update_multi_time_history_and_rank(items, alive, epg_channel_ids)
    log(f"[TestBot-V2-Rank] {before_rank} ti stream -> {len(alive)} ti Primary+Backup stream (24h stability + EPG + speed ranked).")

    alive.sort(key=lambda c: (GROUP_ORDER.index(c["group"]) if c["group"] in GROUP_ORDER else 99,
                              c["name"].lower(),
                              round(c.get("latency", 99), 2),
                              -c.get("kbps", 0),
                              SOURCE_RANK.get(c["source"], 9)))

    cnt = Counter(c["group"] for c in alive)
    log("Language & Category wise high-speed channel: " + ", ".join(f"{g}: {n}" for g, n in cnt.most_common()))

    # Separate dead/slow links from this check cycle and track retry attempts.
    # Drop HTTP 401/403 unauthorized links immediately so expired credentials don't bloat dead backup.
    retry_state = load_dead_retry_state()
    alive_clean_urls = {clean_stream_url(c["url"].split("|")[0].strip()) for c in alive}
    for au in alive_clean_urls:
        retry_state.pop(au, None)

    dead_entries = []
    seen_dead = set()
    permanently_dropped_count = 0

    for c in items:
        if not c.get("checked") or c.get("alive"):
            continue
        clean_u = clean_stream_url(c["url"].split("|")[0].strip())
        if not clean_u or clean_u in alive_clean_urls or clean_u in seen_dead:
            continue
        reason_str = c.get("reason", "offline/recovery")
        grp = classify_by_language_and_name(c)
        if grp not in ALLOWED_GROUPS:
            grp = "Unclassified" if c.get("priority_missing") else "Others"
        seen_dead.add(clean_u)

        prev_fails = int(retry_state.get(clean_u, {}).get("fail_runs", 0) or 0)
        new_fails = prev_fails + 1

        retry_state[clean_u] = {
            "fail_runs": new_fails,
            "last_reason": reason_str,
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        }

        c_copy = dict(c)
        c_copy["group"] = grp
        tid = clean_tvg_id(c_copy.get("tvg_id", "")).lower()
        tid_base = tid.split("@")[0]
        if tid in id_to_name:
            c_copy["name"] = id_to_name[tid]
        elif tid_base in id_to_name:
            c_copy["name"] = id_to_name[tid_base]
        else:
            c_copy["name"] = clean_display_name(c_copy["name"])
        if not is_garbage_channel_name(c_copy["name"]):
            dead_entries.append(c_copy)

    valid_dead_urls = {clean_stream_url(d["url"].split("|")[0].strip()) for d in dead_entries}
    for k in list(retry_state.keys()):
        if k not in valid_dead_urls:
            retry_state.pop(k, None)

    save_dead_retry_state(retry_state)
    if permanently_dropped_count:
        log(f"[Dead-Expired] {permanently_dropped_count} ti expired/401/dead link permanently remove kora holo.")

    if dead_entries:
        dead_entries.sort(key=lambda c: (GROUP_ORDER.index(c["group"]) if c["group"] in GROUP_ORDER else 99, c["name"].lower()))
        write_playlist(dead_entries, DEAD_LINKS_BACKUP)
        write_playlist(dead_entries, DEAD_CHANNELS_BACKUP)
        log(f"[Dead-Separated] {len(dead_entries)} ti dead/slow link {DEAD_LINKS_BACKUP} e alada kora holo (poroborti search e abar check hobe).")
    else:
        DEAD_LINKS_BACKUP.unlink(missing_ok=True)

    alive = apply_category_level_recovery(alive, items)
    write_playlist(alive, OUTPUT)
    sync_custom_playlist_and_missing(alive, items, id_to_name)
    write_source_report(alive)

    CHECKPOINT_FILE.unlink(missing_ok=True)
    PLAYLIST_BACKUP_SNAPSHOT.unlink(missing_ok=True)

    two_phase_info = build_two_phase_database_and_backups(items, alive, discovery_state)
    discovery_metrics["all_discovered_total"] = two_phase_info["all_discovered_count"]
    discovery_metrics["backup_and_recovery_total"] = two_phase_info["backup_and_recovery_count"]
    log(
        f"[TwoPhaseEngine] All Discovered: {two_phase_info['all_discovered_count']} | "
        f"Active: {two_phase_info['active_channels_count']} | "
        f"Backup & Recovery: {two_phase_info['backup_and_recovery_count']}"
    )

    new_hist_chs, _ret_chs = compare_with_historical_discovery(alive, discovery_state)
    if new_hist_chs:
        log(f"[HistoricalDiscoveryDB] {len(new_hist_chs)} ti notun channel ager database er sathe tulona kore chihnhito hoyeche.")
    recovered_count = sum(1 for c in alive if c.get("from_dead_recovery"))
    if not raw_pool_count:
        raw_pool_count = len(items)
    elapsed = int(time.time() - start_time)
    update_monitoring_dashboard(
        alive, items, prev_urls, elapsed,
        discovery_state=discovery_state,
        discovery_metrics=discovery_metrics,
        raw_pool_count=raw_pool_count,
        recovered_count=recovered_count,
    )
    save_v4_databases_and_identities(items, alive, discovery_state)
    if not archive_versioned_playlist_and_verify(alive):
        log("[V4-Verify] Playlist sanity check failed -> restoring previous good snapshot.")
        restore_playlist_snapshot()
        return 1
    log(f"{OUTPUT} e {len(alive)} ta high-speed channel ebong {SOURCE_REPORT} save hoise (Total time: {elapsed // 60}m {elapsed % 60}s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
