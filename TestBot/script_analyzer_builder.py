"""
Script-Only Harvester & Autonomous Scraper Builder (V2 — Smart Categorized & Verified)
- Collects scraper scripts (.py, .js, .sh, .php, .ts) from GitHub, GitLab, Codeberg, and discovered repos
- Ignores `.m3u` / `.m3u8` playlist files completely (does not harvest links from others' playlists)
- Extracts scraping patterns: HTTP headers/User-Agents, JSON/API/web endpoints, and parsing hints
- Generates a standalone runnable Python collector script `synthesized_channel_scraper.py` with:
  * Multi-format extraction (M3U8, TS, MPD, JSON/API, Base64/Escaped JS, Nested M3U8, M3U #EXTINF)
  * Smart Auto Categorization & Language/Region detection
  * 3-Step Stream Verification (HTTP Status Check + Retry -> HLS/MPD Playlist Validation -> Segment Availability Check)
- Saves analysis details to `analyzed_scripts_report.json`
"""
import json
import os
import random
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "").strip()
ENABLE_GITHUB_API = os.getenv("ENABLE_GITHUB_API", "1").strip().lower() in ("1", "true", "yes")

OUT_REPORT_JSON = Path("analyzed_scripts_report.json")
OUT_SCRAPER_PY = Path("synthesized_channel_scraper.py")
DISCOVERED_JSON = Path("discovered_sources.json")
SLOT_STATE_JSON = Path("script_builder_slot_state.json")
LEGACY_SLOT_STATE_JSON = Path("search_slot_state.json")
TOTAL_SLOTS = 6

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

GH_HEADERS = {
    "User-Agent": UA,
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2026-03-10",
}
if GITHUB_TOKEN:
    GH_HEADERS["Authorization"] = f"Bearer {GITHUB_TOKEN}"

SCRIPT_QUERIES = [
    "iptv scraper python",
    "m3u8 scraper python",
    "iptv m3u python",
    "bdix iptv python",
    "bangla tv m3u8",
    "live tv scraper",
    "m3u playlist generator python",
    "ott stream python",
    "xtream iptv python",
    "hls m3u8 parser python",
    "iptv checker python",
    "bangladesh live tv m3u8",
    "somoy tv jamuna tv ekattor tv m3u8",
    "channel 24 independent tv rtv deepto tv m3u8",
]

SCRIPT_FILENAMES = (
    "main.py",
    "scraper.py",
    "scrape.py",
    "iptv.py",
    "collector.py",
    "fetch.py",
    "update.py",
    "bot.py",
    "app.py",
    "tv.py",
    "m3u.py",
    "playlist.py",
    "run.py",
    "discover.py",
    "harvest.py",
    "index.js",
    "scraper.js",
    "server.js",
    "app.js",
)

URL_RE = re.compile(
    r"https?://[a-zA-Z0-9.-]+(?:/[a-zA-Z0-9._~:/?#\[\]@!$&'()*+,;=-]*)?"
)

EXCLUDED_DOMAINS = (
    "github.com",
    "api.github.com",
    "raw.githubusercontent.com",
    "gitlab.com",
    "codeberg.org",
    "pypi.org",
    "npmjs.com",
    "stackoverflow.com",
    "youtube.com",
    "youtu.be",
    "t.me",
    "telegram.me",
    "discord.com",
    "discord.gg",
    "example.com",
    "localhost",
    "127.0.0.1",
    "w3.org",
    "schema.org",
    "epgshare.online",
    "xmltv",
)

NON_STREAM_ENDPOINT_RE = re.compile(
    r"(?:/epg(?:/|$|[-_])|/xmltv(?:/|$|[-_])|/guides?\.json|/channels?\.json|\.xml(?:\.gz)?(?:\?|$)|/docs?/|/wiki/|/privacy|/terms)",
    re.I,
)

PLAYLIST_LIKE_SUFFIXES = (".m3u", ".m3u8", ".pls", ".xspf")


def log(msg):
    print(msg, flush=True)


def get_current_slot_idx():
    target_path = SLOT_STATE_JSON if SLOT_STATE_JSON.exists() else (LEGACY_SLOT_STATE_JSON if LEGACY_SLOT_STATE_JSON.exists() else None)
    if not target_path:
        return 0
    try:
        st = json.loads(target_path.read_text(encoding="utf-8"))
        if "next_slot" in st and st["next_slot"] is not None:
            return int(st["next_slot"]) % TOTAL_SLOTS
        if "last_ran_slot" in st and st["last_ran_slot"] is not None:
            return (int(st["last_ran_slot"]) + 1) % TOTAL_SLOTS
        return 0
    except Exception:
        return 0


def advance_and_save_slot_state(current_slot_idx):
    next_slot = (int(current_slot_idx) + 1) % TOTAL_SLOTS
    payload = {
        "last_ran_slot": int(current_slot_idx),
        "next_slot": int(next_slot),
        "total_slots": TOTAL_SLOTS,
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
    }
    tmp_p = SLOT_STATE_JSON.with_suffix(".tmp")
    tmp_p.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp_p.replace(SLOT_STATE_JSON)
    log(f"[SlotState] Completed slot {int(current_slot_idx) + 1}/{TOTAL_SLOTS}; next run will use slot {next_slot + 1}/{TOTAL_SLOTS}.")


def slot_window(items, slot_idx, slots=TOTAL_SLOTS, window_size=3):
    if not items:
        return []
    total = len(items)
    if total <= window_size:
        return list(items)
    start = (slot_idx * max(1, total // slots)) % total
    out = []
    for i in range(window_size):
        out.append(items[(start + i) % total])
    return out


def http_get_text(url, headers=None, timeout=12, max_bytes=1_200_000, pause_tracker=None):
    if pause_tracker and time.time() < pause_tracker.get("until", 0.0):
        return ""
    try:
        time.sleep(random.uniform(0.25, 0.65))
        req = urllib.request.Request(url, headers=headers or {"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            if pause_tracker:
                pause_tracker["streak"] = 0
            return resp.read(max_bytes).decode("utf-8", errors="ignore")
    except urllib.error.HTTPError as e:
        if pause_tracker and e.code in (403, 429):
            pause_tracker["streak"] = pause_tracker.get("streak", 0) + 1
            ra = int(e.headers.get("Retry-After", 0) or 0)
            cool = min(max(ra, 25) if ra > 0 else 40, 65)
            pause_tracker["until"] = time.time() + cool
            log(f"[Safe-Pause {e.code}] script analyzer -> {cool}s cool-down.")
        return ""
    except Exception:
        return ""


def is_script_source_endpoint(url):
    if not url or not url.startswith(("http://", "https://")):
        return False
    cleaned = url.strip().rstrip(".,;\x27\")]}>")
    low = cleaned.lower()
    path_only = low.split("?")[0]
    if path_only.endswith(PLAYLIST_LIKE_SUFFIXES):
        return False
    if any(dom in low for dom in EXCLUDED_DOMAINS):
        return False
    if NON_STREAM_ENDPOINT_RE.search(cleaned):
        return False
    if any(path_only.endswith(ext) for ext in (".png", ".jpg", ".jpeg", ".gif", ".svg", ".css", ".html", ".md", ".zip", ".exe", ".apk")):
        return False
    return True


def looks_like_scraper_script(code_txt):
    if not code_txt or len(code_txt.strip()) < 40:
        return False
    low = code_txt.lower()
    if "#extm3u" in low and "def " not in low and "function " not in low:
        return False
    markers = (
        "def ", "function ", "requests", "urllib", "httpx", "aiohttp",
        "fetch(", "axios", "re.findall", "re.search", "beautifulsoup",
        "m3u8", "extinf", "extm3u", "json.loads"
    )
    return any(m in low for m in markers)


def _probe_single_raw_url(repo_label, fname, raw_url, timeout=7):
    txt = http_get_text(raw_url, headers={"User-Agent": UA}, timeout=timeout)
    if looks_like_scraper_script(txt):
        return {
            "repo": repo_label,
            "file": fname,
            "url": raw_url,
            "code": txt,
        }
    return None


def fetch_github_script_from_repo(full_name, default_branch="main", gh_pause=None):
    if gh_pause and time.time() < gh_pause.get("until", 0.0):
        return []
    branches = []
    for b in (default_branch, "main", "master"):
        if b and b not in branches:
            branches.append(b)

    candidate_urls = []
    for br in branches[:2]:
        for fname in SCRIPT_FILENAMES[:12]:
            if fname.lower().endswith(PLAYLIST_LIKE_SUFFIXES):
                continue
            candidate_urls.append((fname, f"https://raw.githubusercontent.com/{full_name}/{br}/{fname}"))

    found = []
    seen_u = set()
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = {pool.submit(_probe_single_raw_url, full_name, fn, ru): (fn, ru) for fn, ru in candidate_urls}
        for fut in as_completed(futs):
            res = fut.result()
            if res and res["url"] not in seen_u:
                seen_u.add(res["url"])
                found.append(res)
                if len(found) >= 2:
                    break
    return found


def collect_scripts_from_github(slot_idx, gh_pause):
    if not ENABLE_GITHUB_API:
        log("[Zero-GH-API] GitHub API skipped in script_analyzer_builder to avoid GitHub API limits.")
        return []
    scripts = []
    seen_repos = set()

    active_queries = slot_window(SCRIPT_QUERIES, slot_idx, slots=TOTAL_SLOTS, window_size=3)
    log(f"[Script-Slot {slot_idx + 1}/{TOTAL_SLOTS}] GitHub script queries: {active_queries}")

    for q in active_queries:
        if time.time() < gh_pause.get("until", 0.0):
            break
        search_url = (
            f"https://api.github.com/search/repositories"
            f"?q={urllib.parse.quote(q)}&sort=updated&per_page=20&page=1"
        )
        raw = http_get_text(search_url, headers=GH_HEADERS, timeout=15, pause_tracker=gh_pause)
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue

        items = data.get("items", [])[:8]
        for repo in items:
            full_name = repo.get("full_name", "")
            branch = repo.get("default_branch", "main")
            if not full_name or full_name in seen_repos:
                continue
            seen_repos.add(full_name)
            found_list = fetch_github_script_from_repo(full_name, branch, gh_pause)
            for sc in found_list:
                scripts.append(sc)
        time.sleep(2.5)

    return scripts


def collect_scripts_from_discovered_repos(slot_idx, gh_pause):
    if not DISCOVERED_JSON.exists():
        return []
    scripts = []
    seen_repos = set()
    try:
        data = json.loads(DISCOVERED_JSON.read_text(encoding="utf-8"))
        candidate_repos = []

        for b in data.get("bots", []):
            if isinstance(b, dict) and b.get("platform", "github") == "github" and (b.get("repo") or "").strip():
                candidate_repos.append((b["repo"].strip(), b.get("branch") or "main"))

        for u in (data.get("all_bot_playlists", []) + data.get("all_upstream_sources", [])):
            if not isinstance(u, str):
                continue
            m = re.match(r"https?://raw\.githubusercontent\.com/([^/]+/[^/]+)/([^/]+)/", u.strip())
            if m:
                candidate_repos.append((m.group(1), m.group(2)))

        unique_repos = []
        seen_pairs = set()
        for r_name, r_br in candidate_repos:
            key = r_name.lower()
            if key not in seen_pairs:
                seen_pairs.add(key)
                unique_repos.append((r_name, r_br))

        slot_repos = slot_window(unique_repos, slot_idx, slots=TOTAL_SLOTS, window_size=8)
        for repo_name, br in slot_repos:
            if time.time() < gh_pause.get("until", 0.0):
                break
            if repo_name in seen_repos:
                continue
            seen_repos.add(repo_name)
            found_list = fetch_github_script_from_repo(repo_name, br, gh_pause)
            scripts.extend(found_list)
    except Exception as e:
        log(f"[DiscoveredRepos] script harvest info: {e}")
    return scripts


def collect_scripts_from_gitlab_and_codeberg(slot_idx):
    scripts = []
    seen_ns = set()
    keywords = ["iptv", "m3u8", "bangla tv", "bdix", "live tv", "xtream"]
    active_kw = slot_window(keywords, slot_idx, slots=TOTAL_SLOTS, window_size=2)

    for kw in active_kw:
        gl_url = f"https://gitlab.com/api/v4/projects?search={urllib.parse.quote(kw)}&order_by=last_activity_at&per_page=15&page=1"
        raw_gl = http_get_text(gl_url, timeout=12)
        if raw_gl:
            try:
                projects = json.loads(raw_gl)
                for p in projects[:6]:
                    ns = p.get("path_with_namespace", "")
                    if not ns or ns in seen_ns:
                        continue
                    seen_ns.add(ns)
                    branches = [b for b in (p.get("default_branch"), "main", "master") if b]
                    for br in dict.fromkeys(branches):
                        matched = False
                        for fname in SCRIPT_FILENAMES[:10]:
                            if fname.lower().endswith(PLAYLIST_LIKE_SUFFIXES):
                                continue
                            r_url = f"https://gitlab.com/{ns}/-/raw/{br}/{fname}"
                            txt = http_get_text(r_url, timeout=8)
                            if looks_like_scraper_script(txt):
                                scripts.append({"repo": f"gitlab:{ns}", "file": fname, "url": r_url, "code": txt})
                                matched = True
                                break
                        if matched:
                            break
            except Exception:
                pass
        time.sleep(1.2)

    cb_kw = slot_window(["iptv", "m3u8", "tv", "bdix", "stream"], slot_idx, slots=TOTAL_SLOTS, window_size=2)
    for kw in cb_kw:
        cb_url = f"https://codeberg.org/api/v1/repos/search?q={urllib.parse.quote(kw)}&sort=updated&limit=15"
        raw_cb = http_get_text(cb_url, timeout=12)
        if raw_cb:
            try:
                res = json.loads(raw_cb)
                for item in res.get("data", [])[:6]:
                    fn = item.get("full_name", "")
                    key = f"codeberg:{fn}"
                    if not fn or key in seen_ns:
                        continue
                    seen_ns.add(key)
                    branches = [b for b in (item.get("default_branch"), "main", "master") if b]
                    for br in dict.fromkeys(branches):
                        matched = False
                        for fname in SCRIPT_FILENAMES[:10]:
                            if fname.lower().endswith(PLAYLIST_LIKE_SUFFIXES):
                                continue
                            r_url = f"https://codeberg.org/{fn}/raw/branch/{br}/{fname}"
                            txt = http_get_text(r_url, timeout=8)
                            if looks_like_scraper_script(txt):
                                scripts.append({"repo": key, "file": fname, "url": r_url, "code": txt})
                                matched = True
                                break
                        if matched:
                            break
            except Exception:
                pass
        time.sleep(1.2)

    return scripts


def extract_raw_playlists_from_alt_repos(slot_idx):
    """Extracts direct raw playlist URLs from GitLab & Codeberg repositories into discovered_sources.json."""
    raw_playlists = []
    seen_ns = set()
    playlist_names = ("playlist.m3u", "playlist.m3u8", "index.m3u", "index.m3u8", "tv.m3u", "bd.m3u", "bangla.m3u", "in.m3u")

    for kw in slot_window(["iptv", "m3u8", "bangla", "bdix", "live tv"], slot_idx, slots=TOTAL_SLOTS, window_size=2):
        gl_url = f"https://gitlab.com/api/v4/projects?search={urllib.parse.quote(kw)}&order_by=last_activity_at&per_page=10&page=1"
        raw_gl = http_get_text(gl_url, timeout=10)
        if raw_gl:
            try:
                for p in json.loads(raw_gl)[:5]:
                    ns = (p.get("path_with_namespace") or "").strip()
                    if not ns or ns in seen_ns:
                        continue
                    seen_ns.add(ns)
                    br = (p.get("default_branch") or "main").strip()
                    for pn in playlist_names[:4]:
                        raw_playlists.append(f"https://gitlab.com/{ns}/-/raw/{br}/{pn}")
            except Exception:
                pass
        time.sleep(1.0)

    for kw in slot_window(["iptv", "m3u8", "tv", "bdix"], slot_idx, slots=TOTAL_SLOTS, window_size=2):
        cb_url = f"https://codeberg.org/api/v1/repos/search?q={urllib.parse.quote(kw)}&sort=updated&limit=10"
        raw_cb = http_get_text(cb_url, timeout=10)
        if raw_cb:
            try:
                for item in json.loads(raw_cb).get("data", [])[:5]:
                    fn = (item.get("full_name") or "").strip()
                    key = f"codeberg:{fn}"
                    if not fn or key in seen_ns:
                        continue
                    seen_ns.add(key)
                    br = (item.get("default_branch") or "main").strip()
                    for pn in playlist_names[:4]:
                        raw_playlists.append(f"https://codeberg.org/{fn}/raw/branch/{br}/{pn}")
            except Exception:
                pass
        time.sleep(1.0)

    return list(dict.fromkeys(raw_playlists))


def analyze_scripts(scripts):
    endpoint_counter = Counter()
    technique_counter = Counter()
    user_agents = set()
    analyzed_meta = []
    ua_pattern = re.compile(r"(?:User-Agent|user_agent)\s*[:=]\s*[\x27\"]([^\x27\"]{12,140})[\x27\"]")

    for s in scripts:
        code = s["code"]
        low_code = code.lower()

        techs = []
        if "re.findall" in code or "re.search" in code:
            techs.append("regex_extraction")
            technique_counter["regex_extraction"] += 1
        if "json.loads" in code or ".json()" in code:
            techs.append("json_api_parsing")
            technique_counter["json_api_parsing"] += 1
        if "beautifulsoup" in low_code or "html.parser" in low_code or "<a" in low_code or "<iframe" in low_code:
            techs.append("html_dom_parsing")
            technique_counter["html_dom_parsing"] += 1
        if "threadpoolexecutor" in low_code or "asyncio" in low_code:
            techs.append("concurrent_fetching")
            technique_counter["concurrent_fetching"] += 1

        for ua_match in ua_pattern.findall(code):
            user_agents.add(ua_match.strip())

        found_endpoints = []
        for match in URL_RE.findall(code):
            clean_u = match.strip().rstrip(".,;\x27\")]}>")
            if is_script_source_endpoint(clean_u):
                endpoint_counter[clean_u] += 1
                found_endpoints.append(clean_u)

        analyzed_meta.append({
            "repo": s["repo"],
            "file": s["file"],
            "source_url": s["url"],
            "techniques": techs,
            "extracted_endpoints_count": len(found_endpoints),
        })

    top_endpoints = [ep for ep, _cnt in endpoint_counter.most_common(60)]
    return analyzed_meta, top_endpoints, dict(technique_counter), sorted(user_agents)[:10]


def build_synthesized_scraper(top_endpoints, techniques, user_agents):
    default_ua = user_agents[0] if user_agents else UA
    ep_str = json.dumps(top_endpoints, indent=2)
    ua_str = json.dumps(default_ua)
    q = chr(34)
    tq = q * 3
    nl = chr(10)
    bs = chr(92)
    lines = [
        tq,
        "Autonomous Synthesized Channel Scraper (V6 — Multi-Format Discovery + 3-Step Stream Verification)",
        "- Multi-format extraction: M3U8, TS, MPD, JSON/API fields, Base64/Escaped JS, Nested M3U8, M3U #EXTINF",
        "- Auto Categorization & Language/Region detection",
        "- 3-Step Verification: HTTP Status + Retry -> HLS Master/Media/MPD Validation -> Segment Availability Check",
        tq,
        "import base64",
        "import json",
        "import re",
        "import ssl",
        "import time",
        "import urllib.error",
        "import urllib.parse",
        "import urllib.request",
        "from collections import Counter",
        "from concurrent.futures import ThreadPoolExecutor, as_completed",
        "from pathlib import Path",
        "",
        f"OUT_SYNTH_M3U = Path({q}synthesized_channels.m3u{q})",
        f"OUT_SYNTH_JSON = Path({q}synthesized_channels.json{q})",
        "",
        "SSL_CTX = ssl.create_default_context()",
        "SSL_CTX.check_hostname = False",
        "SSL_CTX.verify_mode = ssl.CERT_NONE",
        "",
        f"DEFAULT_UA = {ua_str}",
        f"LEARNED_SCRAPE_ENDPOINTS = {ep_str}",
        "",
        f"STREAM_URL_RE = re.compile(r{q}https?://[^\\s\\x27\\\\\\\"<>`\\)]+(?:\\.m3u8|\\.ts|\\.mpd|\\.m3u)(?:\\?[^\\s\\x27\\\\\\\"<>`\\)]*)?|https?://[^\\s\\x27\\\\\\\"<>`\\)]*(?:/live/|/hls/|/stream/)[^\\s\\x27\\\\\\\"<>`\\)]*{q}, re.I)",
        f"ESCAPED_STREAM_RE = re.compile(r{q}https?:(?:\\\\/|/)+[^\\s\\x27\\\\\\\"<>`\\)]+(?:\\.m3u8|\\.ts|\\.mpd|\\.m3u)(?:\\\\?[^\\s\\x27\\\\\\\"<>`\\)]*)?{q}, re.I)",
        f"JSON_STREAM_RE = re.compile(r{q}(?:stream_url|hls|m3u8|play_url|playback_url|manifest|mpd|url|file|source)\\s*[:=]\\s*[\\x27\\\"]([^\\x27\\\"]+)[\\x27\\\"]{q}, re.I)",
        f"DROP_LANG_RE = re.compile(r{q}\\b(tamil|telugu|malayalam|kannada|marathi|punjabi|gujarati|odia|assamese|bhojpuri|urdu|arabic|nepali|spanish|french|german|russian|portuguese|thai|polish)\\b{q}, re.I)",
        f"SPORTS_RE = re.compile(r{q}\\b(sport|sports|cricket|football|soccer|espn|willow|eurosport|bein|ten sports|star sports|t sports)\\b{q}, re.I)",
        f"KIDS_RE = re.compile(r{q}\\b(kids|cartoon|animation|anime|nick|disney|pogo|sonic yay|hungama|duronto|rongeen|boomerang|cbeebies)\\b{q}, re.I)",
        f"INFO_RE = re.compile(r{q}\\b(discovery|animal planet|national geographic|nat geo|history|bbc earth|science|documentary|nasa|dw)\\b{q}, re.I)",
        f"KOLKATA_MOVIE_RE = re.compile(r{q}\\b(jalsha movies|zee bangla cinema|colors bangla cinema|bangla cinema|bengali cinema|kolkata movie)\\b{q}, re.I)",
        f"INDIA_BANGLA_RE = re.compile(r{q}\\b(star jalsha|jalsha|zee bangla|sony aath|colors bangla|sun bangla|akash aath|dd bangla|abp ananda|news18 bangla|zee 24 ghanta|kolkata tv|calcutta news)\\b{q}, re.I)",
        f"BD_RE = re.compile(r{q}\\b(bangladesh|bangladeshi|somoy|jamuna|ekattor|channel 24|dbc|independent|atn bangla|atn news|channel i|banglavision|maasranga|deepto|boishakhi|desh tv|nagorik|gtv|satv|mohona|bijoy|ekhon|global tv|ntv|rtv|btv)\\b{q}, re.I)",
        f"HINDI_MOVIE_RE = re.compile(r{q}\\b(star gold|sony max|sony wah|zee cinema|zee classic|zee action|zee bollywood|colors cineplex|and pictures|&pictures|b4u movies|goldmines|manoranjan)\\b{q}, re.I)",
        f"HINDI_RE = re.compile(r{q}\\b(hindi|bollywood|star plus|star bharat|sony sab|sab tv|sony tv|colors tv|zee tv|aaj tak|abp news|ndtv|india tv|news18|republic bharat|dd national|dd news)\\b{q}, re.I)",
        f"ENG_MOVIE_RE = re.compile(r{q}\\b(star movies|hbo|sony pix|zee cafe|and priv|&priv|movies now|mnx|romedy now|warner|paramount|amc|cinemax|showtime)\\b{q}, re.I)",
        "",
        "def log(msg):",
        "    print(msg, flush=True)",
        "",
        "def clean_and_resolve_url(raw_u, base_url=\"\"):",
        "    if not raw_u or not isinstance(raw_u, str):",
        f"        return {q}{q}",
        f"    u = raw_u.replace({q}{bs}{bs}/{q}, {q}/{q}).replace({q}{bs}{bs}u002f{q}, {q}/{q}).replace({q}{bs}{bs}u002F{q}, {q}/{q}).strip()",
        f"    u = u.rstrip({q}.,;\\x27\\\\\\\")]}}> {q})",
        f"    if u.startswith(({q}http://{q}, {q}https://{q})):",
        "        return u",
        f"    if base_url and u and not u.startswith(({q}#{q}, {q}javascript:{q}, {q}data:{q})):",
        "        return urllib.parse.urljoin(base_url, u)",
        f"    return {q}{q}",
        "",
        "def looks_like_stream_url(u):",
        f"    if not u or not u.startswith(({q}http://{q}, {q}https://{q})):",
        "        return False",
        "    low = u.lower()",
        f"    path_only = low.split({q}?{q})[0]",
        f"    if any(path_only.endswith(ext) for ext in ({q}.m3u8{q}, {q}.ts{q}, {q}.mpd{q}, {q}.m3u{q})):",
        "        return True",
        f"    return any(seg in low for seg in ({q}/live/{q}, {q}/hls/{q}, {q}/stream/{q}, {q}.m3u8?{q}, {q}.ts?{q}))",
        "",
        "def extract_from_json_node(node, base_url=\"\", out=None):",
        "    if out is None:",
        "        out = set()",
        "    if isinstance(node, dict):",
        "        host_hint = base_url",
        f"        for hk in ({q}base_url{q}, {q}baseUrl{q}, {q}server{q}, {q}cdn{q}, {q}host{q}, {q}domain{q}):",
        "            hv = node.get(hk)",
        f"            if isinstance(hv, str) and hv.startswith(({q}http://{q}, {q}https://{q})):",
        f"                host_hint = hv.rstrip({q}/{q}) + {q}/{q}",
        "                break",
        "        for k, v in node.items():",
        "            kl = str(k).lower()",
        "            if isinstance(v, str):",
        "                cand = clean_and_resolve_url(v, host_hint)",
        f"                if cand and (looks_like_stream_url(cand) or kl in ({q}stream_url{q}, {q}hls{q}, {q}m3u8{q}, {q}play_url{q}, {q}playback_url{q}, {q}manifest{q}, {q}mpd{q})):",
        "                    out.add(cand)",
        "                else:",
        "                    for m in STREAM_URL_RE.findall(v):",
        "                        rc = clean_and_resolve_url(m, host_hint)",
        "                        if rc:",
        "                            out.add(rc)",
        "            elif isinstance(v, (dict, list)):",
        "                extract_from_json_node(v, host_hint, out)",
        "    elif isinstance(node, list):",
        "        for item in node:",
        "            extract_from_json_node(item, base_url, out)",
        "    return out",
        "",
        "def extract_base64_urls(text, base_url=\"\"):",
        "    found = set()",
        f"    for b64 in re.findall(r{q}[A-Za-z0-9+/=]{{24,}}{q}, text):",
        "        try:",
        f"            padded = b64 + ({q}={q} * ((4 - len(b64) % 4) % 4))",
        f"            dec = base64.b64decode(padded, validate=False).decode({q}utf-8{q}, errors={q}ignore{q})",
        f"            if {q}http{q} in dec or {q}.m3u8{q} in dec or {q}.ts{q} in dec:",
        "                for m in STREAM_URL_RE.findall(dec):",
        "                    rc = clean_and_resolve_url(m, base_url)",
        "                    if rc:",
        "                        found.add(rc)",
        "        except Exception:",
        "            continue",
        "    return found",
        "",
        "def resolve_nested_m3u8_links(m3u8_url, max_depth=2, max_children=12):",
        "    nested = []",
        "    visited = {m3u8_url}",
        "    queue = [(m3u8_url, 0)]",
        "    while queue and len(nested) < max_children:",
        "        cur_url, depth = queue.pop(0)",
        "        if depth >= max_depth:",
        "            continue",
        "        try:",
        f"            req = urllib.request.Request(cur_url, headers={{{q}User-Agent{q}: DEFAULT_UA, {q}Accept{q}: {q}*/*{q}}})",
        "            with urllib.request.urlopen(req, timeout=6, context=SSL_CTX) as resp:",
        f"                txt = resp.read(262_144).decode({q}utf-8{q}, errors={q}ignore{q})",
        "        except Exception:",
        "            continue",
        "        for line in txt.splitlines():",
        "            s_line = line.strip()",
        f"            if not s_line or s_line.startswith({q}#{q}):",
        "                continue",
        "            resolved = clean_and_resolve_url(s_line, cur_url)",
        "            if not resolved or resolved in visited:",
        "                continue",
        "            visited.add(resolved)",
        "            if looks_like_stream_url(resolved):",
        "                nested.append(resolved)",
        "                if len(nested) >= max_children:",
        "                    break",
        f"                if {q}.m3u8{q} in resolved.lower().split({q}?{q})[0] and depth + 1 < max_depth:",
        "                    queue.append((resolved, depth + 1))",
        "    return nested",
        "",
        f"def auto_categorize(name, url={q}{q}):",
        f"    t = f{q}{{name}} {{url}}{q}.lower()",
        "    if DROP_LANG_RE.search(t):",
        "        return None",
        f"    path_low = url.lower().split({q}?{q})[0]",
        f"    if {q}.m3u{q} in path_low and not path_low.endswith(({q}.m3u8{q}, {q}.ts{q}, {q}.mpd{q})):",
        "        return None",
        f"    is_music = bool(re.search(r{q}\\b(music|song|gaan|mtv|vevo|sangeet|9xm|zing)\\b{q}, t))",
        f"    if SPORTS_RE.search(t): return {q}Sports{q}",
        f"    if KIDS_RE.search(t): return {q}Kids & Animation{q}",
        f"    if INFO_RE.search(t): return {q}Informative{q}",
        f"    if KOLKATA_MOVIE_RE.search(t): return {q}Kolkata Movies{q}",
        f"    if INDIA_BANGLA_RE.search(t): return {q}Bangla Music{q} if is_music else {q}Bangla (India){q}",
        f"    if BD_RE.search(t) or {q}jagobd{q} in t or {q}aynaott{q} in t: return {q}Bangla Music{q} if is_music else {q}Bangladesh{q}",
        f"    if HINDI_MOVIE_RE.search(t): return {q}Hindi Movies{q}",
        f"    if HINDI_RE.search(t): return {q}Hindi Music{q} if is_music else {q}India{q}",
        f"    if ENG_MOVIE_RE.search(t): return {q}English Movies{q}",
        f"    if re.search(r{q}\\b(bbc|cnn|cnbc|bloomberg|al jazeera|france 24|nhk|cgtn|cbs|nbc|abc|fox|itv|sky|comedy central|tlc|mtv|vh1)\\b{q}, t):",
        f"        return {q}English Music{q} if is_music else {q}English Entertainment{q}",
        f"    return {q}Unknown{q}",
        "",
        "def infer_channel_name(stream_url, fallback_idx):",
        "    try:",
        f"        path_parts = [p for p in urllib.parse.urlparse(stream_url).path.split({q}/{q}) if p]",
        "        for part in reversed(path_parts):",
        "            low = part.lower()",
        f"            if low in ({q}index.m3u8{q}, {q}playlist.m3u8{q}, {q}master.m3u8{q}, {q}live.m3u8{q}, {q}hls{q}, {q}live{q}, {q}stream{q}, {q}chunklist.m3u8{q}, {q}manifest.mpd{q}):",
        "                continue",
        f"            cleaned = re.sub(r{q}\\.(m3u8?|ts|mpd)${q}, {q}{q}, part, flags=re.I)",
        f"            cleaned = re.sub(r{q}([a-z])([A-Z]){q}, r{q}\\1 \\2{q}, cleaned)",
        f"            cleaned = re.sub(r{q}[-_]+{q}, {q} {q}, cleaned).strip()",
        "            if len(cleaned) >= 2 and not cleaned.isdigit():",
        "                return cleaned.title()",
        "    except Exception:",
        "        pass",
        f"    return f{q}Channel {{fallback_idx}}{q}",
        "",
        "def _open_stream_url(target_url, timeout=5.5, retries=1):",
        f"    headers = {{{q}User-Agent{q}: DEFAULT_UA, {q}Accept{q}: {q}*/*{q}}}",
        "    for attempt in range(retries + 1):",
        "        try:",
        "            req = urllib.request.Request(target_url, headers=headers)",
        "            resp = urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX)",
        f"            status = getattr(resp, {q}status{q}, None) or resp.getcode()",
        "            if status in (200, 206):",
        "                return resp",
        "            resp.close()",
        "        except urllib.error.HTTPError as e:",
        "            if e.code in (429, 500, 502, 503, 504) and attempt < retries:",
        "                time.sleep(0.6 * (attempt + 1))",
        "                continue",
        "            return None",
        "        except Exception:",
        "            if attempt < retries:",
        "                time.sleep(0.5 * (attempt + 1))",
        "                continue",
        "            return None",
        "    return None",
        "",
        "def _check_segment_available(seg_url, timeout=3.5):",
        f"    if not seg_url or not seg_url.startswith(({q}http://{q}, {q}https://{q})):",
        "        return False",
        "    resp = _open_stream_url(seg_url, timeout=timeout, retries=1)",
        "    if not resp:",
        "        return False",
        "    try:",
        "        chunk = resp.read(2048)",
        "        return len(chunk) > 0",
        "    except Exception:",
        "        return False",
        "    finally:",
        "        try:",
        "            resp.close()",
        "        except Exception:",
        "            pass",
        "",
        "def _extract_first_media_entry(playlist_text, playlist_url):",
        f"    variant_m3u8 = {q}{q}",
        f"    segment_url = {q}{q}",
        "    lines = [ln.strip() for ln in playlist_text.splitlines() if ln.strip()]",
        "    for idx, ln in enumerate(lines):",
        f"        if ln.startswith({q}#{q}):",
        "            continue",
        "        resolved = clean_and_resolve_url(ln, playlist_url)",
        "        if not resolved:",
        "            continue",
        f"        prev_tag = lines[idx - 1].upper() if idx > 0 and lines[idx - 1].startswith({q}#{q}) else {q}{q}",
        f"        if {q}#EXT-X-STREAM-INF{q} in prev_tag or {q}.m3u8{q} in resolved.lower().split({q}?{q})[0]:",
        "            if not variant_m3u8:",
        "                variant_m3u8 = resolved",
        "        elif not segment_url:",
        "            segment_url = resolved",
        "    return variant_m3u8, segment_url",
        "",
        "def verify_stream_3step(stream_url, timeout=5.5):",
        f"    if not stream_url or not stream_url.startswith(({q}http://{q}, {q}https://{q})):",
        f"        return False, {q}invalid_url{q}",
        "    # Step 1: HTTP Status Check with retry",
        "    resp = _open_stream_url(stream_url, timeout=timeout, retries=1)",
        "    if not resp:",
        f"        return False, {q}http_unreachable{q}",
        "    try:",
        "        sample = resp.read(65536)",
        "    except Exception:",
        f"        return False, {q}read_error{q}",
        "    finally:",
        "        try:",
        "            resp.close()",
        "        except Exception:",
        "            pass",
        "    if not sample:",
        f"        return False, {q}empty_response{q}",
        "    if sample[0] == 0x47:",
        f"        return True, {q}verified_ts{q}",
        f"    txt = sample.decode({q}utf-8{q}, errors={q}ignore{q})",
        "    low = txt.lower()",
        f"    if {q}#ext-x-endlist{q} in low:",
        f"        return False, {q}vod_endlist{q}",
        f"    if any(k in low for k in ({q}sample-aes{q}, {q}widevine{q}, {q}playready{q})):",
        f"        return False, {q}drm_protected{q}",
        f"    if {q}<mpd{q} in low and ({q}<period{q} in low or {q}<representation{q} in low or {q}</mpd>{q} in low):",
        f"        return True, {q}verified_mpd{q}",
        "    # Step 2: HLS Playlist Validation (Master -> Media resolution)",
        f"    if {q}#extm3u{q} in low:",
        "        variant_url, seg_url = _extract_first_media_entry(txt, stream_url)",
        "        if variant_url and not seg_url:",
        "            v_resp = _open_stream_url(variant_url, timeout=timeout, retries=1)",
        "            if not v_resp:",
        f"                return False, {q}variant_unreachable{q}",
        "            try:",
        "                v_sample = v_resp.read(65536)",
        "            except Exception:",
        f"                return False, {q}variant_read_error{q}",
        "            finally:",
        "                try:",
        "                    v_resp.close()",
        "                except Exception:",
        "                    pass",
        f"            v_txt = v_sample.decode({q}utf-8{q}, errors={q}ignore{q})",
        "            v_low = v_txt.lower()",
        f"            if {q}#ext-x-endlist{q} in v_low:",
        f"                return False, {q}variant_vod_endlist{q}",
        f"            if any(k in v_low for k in ({q}sample-aes{q}, {q}widevine{q}, {q}playready{q})):",
        f"                return False, {q}variant_drm{q}",
        "            _, seg_url = _extract_first_media_entry(v_txt, variant_url)",
        "        # Step 3: Segment Availability Check",
        "        if seg_url:",
        "            if _check_segment_available(seg_url, timeout=3.5):",
        f"                return True, {q}verified_hls_segment{q}",
        f"            return False, {q}segment_unavailable{q}",
        f"        if any(tag in low for tag in ({q}#extinf{q}, {q}#ext-x-targetduration{q}, {q}#ext-x-stream-inf{q})):",
        f"            return True, {q}verified_hls_manifest{q}",
        f"    return False, {q}not_valid_stream{q}",
        "",
        "def is_stream_playable_hls(stream_url, timeout=5.5):",
        "    ok, _reason = verify_stream_3step(stream_url, timeout=timeout)",
        "    return ok",
        "",
        "def extract_channels_from_endpoint(ep_url):",
        "    results = []",
        "    try:",
        f"        headers = {{{q}User-Agent{q}: DEFAULT_UA, {q}Accept{q}: {q}*/*{q}}}",
        "        req = urllib.request.Request(ep_url, headers=headers)",
        "        with urllib.request.urlopen(req, timeout=9, context=SSL_CTX) as resp:",
        f"            body = resp.read(1_500_000).decode({q}utf-8{q}, errors={q}ignore{q})",
        "    except urllib.error.HTTPError as e:",
        f"        return [], f{q}HTTP {{e.code}}{q}",
        "    except urllib.error.URLError as e:",
        f"        return [], f{q}net:{{str(e.reason)[:25]}}{q}",
        "    except Exception as e:",
        f"        return [], f{q}err:{{type(e).__name__}}{q}",
        f"    if not body: return [], {q}empty{q}",
        "    collected_urls = set()",
        "    extinf_meta = {}",
        f"    for ext_line, s_url in re.findall(r{q}(#EXTINF[^\\r\\n]+)[\\r\\n]+([^\\s\\r\\n]+){q}, body, re.I):",
        "        resolved_s = clean_and_resolve_url(s_url, ep_url)",
        "        if resolved_s and looks_like_stream_url(resolved_s):",
        "            collected_urls.add(resolved_s)",
        f"            ch_title = ext_line.rsplit({q},{q}, 1)[-1].strip() if {q},{q} in ext_line else {q}{q}",
        f"            gm = re.search(r{q}group-title=\\\"([^\\\"]*)\\\"{q}, ext_line, re.I)",
        f"            raw_grp = gm.group(1).strip() if gm else {q}{q}",
        "            extinf_meta[resolved_s] = (ch_title, raw_grp)",
        "    stripped = body.strip()",
        f"    if stripped.startswith(({q}{{{q}, {q}[{q})):",
        "        try:",
        "            parsed = json.loads(stripped)",
        "            extract_from_json_node(parsed, ep_url, collected_urls)",
        f"            blob = json.dumps(parsed).replace({q}{bs}{bs}/{q}, {q}/{q})",
        "            for m_url in STREAM_URL_RE.findall(blob) + ESCAPED_STREAM_RE.findall(blob):",
        "                rc = clean_and_resolve_url(m_url, ep_url)",
        "                if rc and looks_like_stream_url(rc):",
        "                    collected_urls.add(rc)",
        "            for _k, j_val in JSON_STREAM_RE.findall(blob):",
        "                rc = clean_and_resolve_url(j_val, ep_url)",
        "                if rc and looks_like_stream_url(rc):",
        "                    collected_urls.add(rc)",
        "        except Exception:",
        "            pass",
        "    for m_url in STREAM_URL_RE.findall(body) + ESCAPED_STREAM_RE.findall(body):",
        "        rc = clean_and_resolve_url(m_url, ep_url)",
        "        if rc and looks_like_stream_url(rc):",
        "            collected_urls.add(rc)",
        "    collected_urls.update(extract_base64_urls(body, ep_url))",
        f"    nested_seeds = [u for u in list(collected_urls) if {q}.m3u8{q} in u.lower().split({q}?{q})[0]][:5]",
        "    for n_seed in nested_seeds:",
        "        for child_u in resolve_nested_m3u8_links(n_seed):",
        "            collected_urls.add(child_u)",
        "    for idx, u_val in enumerate(sorted(collected_urls), 1):",
        f"        ch_title, raw_grp = extinf_meta.get(u_val, ({q}{q}, {q}{q}))",
        "        nm = ch_title or infer_channel_name(u_val, idx)",
        f"        grp = auto_categorize(f{q}{{nm}} {{raw_grp}}{q}, u_val)",
        "        if grp:",
        f"            results.append({{{q}name{q}: nm, {q}url{q}: u_val, {q}group{q}: grp, {q}source_endpoint{q}: ep_url}})",
        f"    if not results: return [], {q}no_stream_found{q}",
        "    return results, None",
        "",
        "def main():",
        f"    log(f{q}[SynthScraper V6] {{len(LEARNED_SCRAPE_ENDPOINTS)}} ti learned endpoint theke channel collect hocche...{q})",
        "    raw_candidates = []",
        "    seen_u = set()",
        "    err_counter = Counter()",
        "    working_endpoints = 0",
        "    with ThreadPoolExecutor(max_workers=20) as pool:",
        "        futures = {pool.submit(extract_channels_from_endpoint, ep): ep for ep in LEARNED_SCRAPE_ENDPOINTS}",
        "        for fut in as_completed(futures):",
        "            items, err_reason = fut.result()",
        "            if err_reason:",
        "                err_counter[err_reason] += 1",
        "            elif items:",
        "                working_endpoints += 1",
        "                for item in items:",
        f"                    u = item[{q}url{q}]",
        "                    if u not in seen_u:",
        "                        seen_u.add(u)",
        "                        raw_candidates.append(item)",
        "    verified_channels = []",
        "    unverified_channels = []",
        "    verify_stats = Counter()",
        "    batch_sz = 400",
        "    for b_idx in range(0, len(raw_candidates), batch_sz):",
        "        batch_slice = raw_candidates[b_idx:b_idx + batch_sz]",
        "        with ThreadPoolExecutor(max_workers=32) as vpool:",
        f"            vfut = {{vpool.submit(verify_stream_3step, ch[{q}url{q}]): ch for ch in batch_slice}}",
        "            for fut in as_completed(vfut):",
        "                ch_rec = dict(vfut[fut])",
        "                ok, v_reason = fut.result()",
        "                verify_stats[v_reason] += 1",
        "                if ok:",
        f"                    ch_rec[{q}verification_status{q}] = {q}VERIFIED{q}",
        f"                    ch_rec[{q}verification_detail{q}] = v_reason",
        "                    verified_channels.append(ch_rec)",
        "                else:",
        f"                    ch_rec[{q}verification_status{q}] = {q}UNVERIFIED{q}",
        f"                    ch_rec[{q}verification_detail{q}] = v_reason",
        "                    unverified_channels.append(ch_rec)",
        "    final_list = verified_channels",
        "    OUT_SYNTH_JSON.write_text(",
        "        json.dumps(",
        "            {",
        f"                {q}updated_at{q}: time.strftime({q}%Y-%m-%d %H:%M:%S UTC{q}, time.gmtime()),",
        f"                {q}working_endpoints{q}: working_endpoints,",
        f"                {q}total_endpoints{q}: len(LEARNED_SCRAPE_ENDPOINTS),",
        f"                {q}verified_playable{q}: len(verified_channels),",
        f"                {q}unverified_count{q}: len(unverified_channels),",
        f"                {q}verification_breakdown{q}: dict(verify_stats.most_common()),",
        f"                {q}total{q}: len(final_list),",
        f"                {q}errors{q}: dict(err_counter.most_common(6)),",
        f"                {q}channels{q}: final_list,",
        f"                {q}unverified_channels{q}: unverified_channels[:1500],",
        "            },",
        "            indent=2,",
        "        ),",
        f"        encoding={q}utf-8{q},",
        "    )",
        f"    m3u_lines = [{q}#EXTM3U{q}]",
        "    for ch in final_list:",
        f"        safe_name = ch[{q}name{q}].replace({q}{bs}n{q}, {q} {q}).replace({q},{q}, {q} {q}).strip()",
        f"        grp_name = ch.get({q}group{q}) or {q}English Entertainment{q}",
        f"        m3u_lines.append(f{q}#EXTINF:-1 tvg-name=\\\"{{safe_name}}\\\" group-title=\\\"{{grp_name}}\\\",{{safe_name}}{q})",
        f"        m3u_lines.append(ch[{q}url{q}])",
        f"    OUT_SYNTH_M3U.write_text({q}{bs}n{q}.join(m3u_lines) + {q}{bs}n{q}, encoding={q}utf-8{q})",
        f"    err_summary = {q}, {q}.join(f{q}{{k}}:{{v}}{q} for k, v in err_counter.most_common(5)) or {q}none{q}",
        "    log(",
        f"        f{q}[SynthScraper V6] Working endpoints: {{working_endpoints}}/{{len(LEARNED_SCRAPE_ENDPOINTS)}} | {q}",
        f"        f{q}Playable verified: {{len(verified_channels)}}/{{len(raw_candidates)}} | {q}",
        f"        f{q}Saved {{len(final_list)}} categorized channels to {{OUT_SYNTH_M3U}} | Errors: {{err_summary}}{q}",
        "    )",
        f"if __name__ == {q}__main__{q}:",
        "    main()",
        "",
    ]
    synth_code = nl.join(lines)
    compile(synth_code, "synthesized_channel_scraper.py", "exec")
    OUT_SCRAPER_PY.write_text(synth_code, encoding="utf-8")
    return synth_code


def load_previous_learnings():
    prev_endpoints = []
    prev_techniques = {}
    prev_scripts = []
    if OUT_REPORT_JSON.exists():
        try:
            old_rep = json.loads(OUT_REPORT_JSON.read_text(encoding="utf-8"))
            prev_endpoints = [ep for ep in old_rep.get("learned_endpoints", []) if is_script_source_endpoint(ep)]
            prev_techniques = old_rep.get("learned_techniques") or {}
            prev_scripts = old_rep.get("scripts") or []
        except Exception:
            pass
    return prev_endpoints, prev_techniques, prev_scripts


def main():
    slot_idx = get_current_slot_idx()
    gh_pause = {"until": 0.0, "streak": 0}
    log(f"[ScriptBuilder Slot {slot_idx + 1}/{TOTAL_SLOTS}] GitHub, GitLab, Codeberg o discovered repo theke scraper script collect kora hocche (playlist files bad)...")

    gh_scripts = collect_scripts_from_github(slot_idx, gh_pause)
    alt_scripts = collect_scripts_from_gitlab_and_codeberg(slot_idx)
    disc_scripts = collect_scripts_from_discovered_repos(slot_idx, gh_pause)

    seen_urls = set()
    all_scripts = []
    for sc in gh_scripts + alt_scripts + disc_scripts:
        if sc["url"] not in seen_urls:
            seen_urls.add(sc["url"])
            all_scripts.append(sc)

    analyzed_meta, fresh_endpoints, fresh_techniques, user_agents = analyze_scripts(all_scripts)
    prev_endpoints, prev_techniques, prev_scripts = load_previous_learnings()

    merged_endpoints = list(dict.fromkeys(fresh_endpoints + prev_endpoints))[:60]
    merged_techniques = Counter(prev_techniques)
    merged_techniques.update(fresh_techniques)

    final_scripts_meta = analyzed_meta if analyzed_meta else prev_scripts
    synth_code = build_synthesized_scraper(merged_endpoints, dict(merged_techniques), user_agents)

    alt_raw_playlists = extract_raw_playlists_from_alt_repos(slot_idx)
    if alt_raw_playlists and DISCOVERED_JSON.exists():
        try:
            d_obj = json.loads(DISCOVERED_JSON.read_text(encoding="utf-8"))
            prev_up = d_obj.get("all_upstream_sources") or []
            d_obj["all_upstream_sources"] = list(dict.fromkeys(alt_raw_playlists + prev_up))[-5000:]
            DISCOVERED_JSON.write_text(json.dumps(d_obj, indent=2), encoding="utf-8")
            log(f"[AltRawPlaylists] Added {len(alt_raw_playlists)} GitLab/Codeberg raw playlist candidates.")
        except Exception:
            pass

    report = {
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "slot": f"{slot_idx + 1}/{TOTAL_SLOTS}",
        "fresh_scripts_this_run": len(all_scripts),
        "total_scripts_analyzed": len(final_scripts_meta),
        "learned_techniques": dict(merged_techniques),
        "learned_endpoints_count": len(merged_endpoints),
        "learned_endpoints": merged_endpoints,
        "scripts": final_scripts_meta,
    }
    OUT_REPORT_JSON.write_text(json.dumps(report, indent=2), encoding="utf-8")

    Path("synthesized_channel_scraper_full.txt").write_text(synth_code, encoding="utf-8")
    advance_and_save_slot_state(slot_idx)
    log(
        f"[ScriptBuilder] Somponno! Fresh scripts: {len(all_scripts)} | "
        f"Total endpoints active: {len(merged_endpoints)} | "
        f"Generated: {OUT_SCRAPER_PY} & synthesized_channel_scraper_full.txt"
    )


if __name__ == "__main__":
    main()
