"""
Autonomous Synthesized Channel Scraper (V4 Full — Multi-Format Discovery, Batch Validation & Unknown Categorization)
- Multi-format extraction: M3U8, JSON/API fields, M3U #EXTINF
- Auto Categorization & Language/Region detection
- Live HLS/TS stream check & concise endpoint error summary
"""
import json
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

OUT_SYNTH_M3U = Path("synthesized_channels.m3u")
OUT_SYNTH_JSON = Path("synthesized_channels.json")

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

DEFAULT_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
LEARNED_SCRAPE_ENDPOINTS = [
  "https://api.telegram.org/bot",
  "https://roscoche.com/",
  "https://da.gd/g8pHvl",
  "http://217.20.112.199",
  "https://anikai.to/",
  "https://livetvmax.com/channels/videoland-sports/",
  "https://livetvmax.com/channels/elta-sports1/",
  "https://livetvmax.com/channels/elta-sports2/",
  "https://livetvmax.com/channels/dazn1/",
  "https://livetvmax.com/channels/dazn2/",
  "https://anikai.to/home",
  "https://anikai.to/ajax/anime/search",
  "https://anikai.to/ajax/episodes/list",
  "https://anikai.to/ajax/links/list",
  "https://anikai.to/ajax/links/view",
  "https://enc-dec.app/api/enc-kai",
  "https://enc-dec.app/api/dec-kai",
  "https://enc-dec.app/api/dec-mega",
  "https://new.vidnest.fun",
  "https://vidnest.fun",
  "https://vidnest.fun/",
  "https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@400;500;700&family=Fira+Code:wght@400;500&display=swap"
]

STREAM_URL_RE = re.compile(r"https?://[^\s\x27\"<>`\)]+?\.m3u8(?:\?[^\s\x27\"<>`\)]*)?", re.I)
JSON_STREAM_RE = re.compile(r"(?:stream_url|hls|m3u8|play_url|playback_url|url|file|source)\s*[:=]\s*[\x27\"](https?://[^\x27\"]+\.m3u8(?:[^\x27\"]*)?)[\x27\"]", re.I)
DROP_LANG_RE = re.compile(r"\b(tamil|telugu|malayalam|kannada|marathi|punjabi|gujarati|odia|assamese|bhojpuri|urdu|arabic|nepali|spanish|french|german|russian|portuguese|thai|polish)\b", re.I)
SPORTS_RE = re.compile(r"\b(sport|sports|cricket|football|soccer|espn|willow|eurosport|bein|ten sports|star sports|t sports)\b", re.I)
KIDS_RE = re.compile(r"\b(kids|cartoon|animation|anime|nick|disney|pogo|sonic yay|hungama|duronto|rongeen|boomerang|cbeebies)\b", re.I)
INFO_RE = re.compile(r"\b(discovery|animal planet|national geographic|nat geo|history|bbc earth|science|documentary|nasa|dw)\b", re.I)
KOLKATA_MOVIE_RE = re.compile(r"\b(jalsha movies|zee bangla cinema|colors bangla cinema|bangla cinema|bengali cinema|kolkata movie)\b", re.I)
INDIA_BANGLA_RE = re.compile(r"\b(star jalsha|jalsha|zee bangla|sony aath|colors bangla|sun bangla|akash aath|dd bangla|abp ananda|news18 bangla|zee 24 ghanta|kolkata tv|calcutta news)\b", re.I)
BD_RE = re.compile(r"\b(bangladesh|bangladeshi|somoy|jamuna|ekattor|channel 24|dbc|independent|atn bangla|atn news|channel i|banglavision|maasranga|deepto|boishakhi|desh tv|nagorik|gtv|satv|mohona|bijoy|ekhon|global tv|ntv|rtv|btv)\b", re.I)
HINDI_MOVIE_RE = re.compile(r"\b(star gold|sony max|sony wah|zee cinema|zee classic|zee action|zee bollywood|colors cineplex|and pictures|&pictures|b4u movies|goldmines|manoranjan)\b", re.I)
HINDI_RE = re.compile(r"\b(hindi|bollywood|star plus|star bharat|sony sab|sab tv|sony tv|colors tv|zee tv|aaj tak|abp news|ndtv|india tv|news18|republic bharat|dd national|dd news)\b", re.I)
ENG_MOVIE_RE = re.compile(r"\b(star movies|hbo|sony pix|zee cafe|and priv|&priv|movies now|mnx|romedy now|warner|paramount|amc|cinemax|showtime)\b", re.I)

def log(msg):
    print(msg, flush=True)

def auto_categorize(name, url=""):
    t = f"{name} {url}".lower()
    if DROP_LANG_RE.search(t):
        return None
    path_low = url.lower().split("?")[0]
    if ".m3u" in path_low and not path_low.endswith(".m3u8"):
        return None
    is_music = bool(re.search(r"\b(music|song|gaan|mtv|vevo|sangeet|9xm|zing)\b", t))
    if SPORTS_RE.search(t): return "Sports"
    if KIDS_RE.search(t): return "Kids & Animation"
    if INFO_RE.search(t): return "Informative"
    if KOLKATA_MOVIE_RE.search(t): return "Kolkata Movies"
    if INDIA_BANGLA_RE.search(t): return "Bangla Music" if is_music else "Bangla (India)"
    if BD_RE.search(t) or "jagobd" in t or "aynaott" in t: return "Bangla Music" if is_music else "Bangladesh"
    if HINDI_MOVIE_RE.search(t): return "Hindi Movies"
    if HINDI_RE.search(t): return "Hindi Music" if is_music else "India"
    if ENG_MOVIE_RE.search(t): return "English Movies"
    if re.search(r"\b(bbc|cnn|cnbc|bloomberg|al jazeera|france 24|nhk|cgtn|cbs|nbc|abc|fox|itv|sky|comedy central|tlc|mtv|vh1)\b", t):
        return "English Music" if is_music else "English Entertainment"
    return "Unknown"

def infer_channel_name(stream_url, fallback_idx):
    try:
        path_parts = [p for p in urllib.parse.urlparse(stream_url).path.split("/") if p]
        for part in reversed(path_parts):
            low = part.lower()
            if low in ("index.m3u8", "playlist.m3u8", "master.m3u8", "live.m3u8", "hls", "live", "stream", "chunklist.m3u8"):
                continue
            cleaned = re.sub(r"\.m3u8?$", "", part, flags=re.I)
            cleaned = re.sub(r"([a-z])([A-Z])", r"\1 \2", cleaned)
            cleaned = re.sub(r"[-_]+", " ", cleaned).strip()
            if len(cleaned) >= 2 and not cleaned.isdigit():
                return cleaned.title()
    except Exception:
        pass
    return f"Channel {fallback_idx}"

def is_stream_playable_hls(stream_url, timeout=3.5):
    if not stream_url or not stream_url.startswith(("http://", "https://")):
        return False
    try:
        headers = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
        req = urllib.request.Request(stream_url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            if resp.status not in (200, 206):
                return False
            sample = resp.read(8192)
            txt = sample.decode("utf-8", errors="ignore").lower()
            if "#ext-x-endlist" in txt: return False
            if any(k in txt for k in ("sample-aes", "widevine", "playready")): return False
            if "#extm3u" in txt and any(tag in txt for tag in ("#ext-x-stream-inf", "#extinf", "#ext-x-targetduration")): return True
            if sample and sample[0] == 0x47: return True
            return False
    except Exception:
        return False

def extract_channels_from_endpoint(ep_url):
    results = []
    try:
        headers = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
        req = urllib.request.Request(ep_url, headers=headers)
        with urllib.request.urlopen(req, timeout=9, context=SSL_CTX) as resp:
            body = resp.read(1_500_000).decode("utf-8", errors="ignore")
    except urllib.error.HTTPError as e:
        return [], f"HTTP {e.code}"
    except urllib.error.URLError as e:
        return [], f"net:{str(e.reason)[:25]}"
    except Exception as e:
        return [], f"err:{type(e).__name__}"
    if not body: return [], "empty"
    stripped = body.strip()
    if stripped.startswith(("{", "[")):
        try:
            parsed = json.loads(stripped)
            blob = json.dumps(parsed).replace("\/", "/")
            for idx, m_url in enumerate(dict.fromkeys(STREAM_URL_RE.findall(blob) + JSON_STREAM_RE.findall(blob)), 1):
                u_val = (m_url[1] if isinstance(m_url, tuple) else m_url).strip()
                nm = infer_channel_name(u_val, idx)
                grp = auto_categorize(nm, u_val)
                if grp:
                    results.append({"name": nm, "url": u_val, "group": grp, "source_endpoint": ep_url})
            if results: return results, None
        except Exception:
            pass
    for idx, (ext_line, s_url) in enumerate(re.findall(r"(#EXTINF[^\r\n]+)[\r\n]+(https?://[^\s\r\n]+)", body, re.I), 1):
        ch_title = ext_line.rsplit(",", 1)[-1].strip() if "," in ext_line else ""
        gm = re.search(r"group-title=\"([^\"]*)\"", ext_line, re.I)
        raw_grp = gm.group(1).strip() if gm else ""
        u_val = s_url.strip()
        nm = ch_title or infer_channel_name(u_val, idx)
        grp = auto_categorize(f"{nm} {raw_grp}", u_val)
        if grp:
            results.append({"name": nm, "url": u_val, "group": grp, "source_endpoint": ep_url})
    seen_urls = {r["url"] for r in results}
    for idx, m_url in enumerate(dict.fromkeys(STREAM_URL_RE.findall(body)), len(results) + 1):
        clean_u = m_url.strip()
        if clean_u not in seen_urls:
            seen_urls.add(clean_u)
            nm = infer_channel_name(clean_u, idx)
            grp = auto_categorize(nm, clean_u)
            if grp:
                results.append({"name": nm, "url": clean_u, "group": grp, "source_endpoint": ep_url})
    if not results: return [], "no_m3u8_found"
    return results, None

def main():
    log(f"[SynthScraper V4] {len(LEARNED_SCRAPE_ENDPOINTS)} ti learned endpoint theke channel collect hocche...")
    raw_candidates = []
    seen_u = set()
    err_counter = Counter()
    working_endpoints = 0
    with ThreadPoolExecutor(max_workers=20) as pool:
        futures = {pool.submit(extract_channels_from_endpoint, ep): ep for ep in LEARNED_SCRAPE_ENDPOINTS}
        for fut in as_completed(futures):
            items, err_reason = fut.result()
            if err_reason:
                err_counter[err_reason] += 1
            elif items:
                working_endpoints += 1
                for item in items:
                    u = item["url"]
                    if u not in seen_u:
                        seen_u.add(u)
                        raw_candidates.append(item)
    verified_channels = []
    unverified_channels = []
    batch_sz = 500
    for b_idx in range(0, len(raw_candidates), batch_sz):
        batch_slice = raw_candidates[b_idx:b_idx + batch_sz]
        with ThreadPoolExecutor(max_workers=40) as vpool:
            vfut = {vpool.submit(is_stream_playable_hls, ch["url"]): ch for ch in batch_slice}
            for fut in as_completed(vfut):
                ch_rec = dict(vfut[fut])
                if fut.result():
                    ch_rec["verification_status"] = "VERIFIED"
                    verified_channels.append(ch_rec)
                else:
                    ch_rec["verification_status"] = "UNVERIFIED"
                    unverified_channels.append(ch_rec)
    final_list = verified_channels
    OUT_SYNTH_JSON.write_text(
        json.dumps(
            {
                "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
                "working_endpoints": working_endpoints,
                "total_endpoints": len(LEARNED_SCRAPE_ENDPOINTS),
                "verified_playable": len(verified_channels),
                "unverified_count": len(unverified_channels),
                "total": len(final_list),
                "errors": dict(err_counter.most_common(6)),
                "channels": final_list,
                "unverified_channels": unverified_channels[:1500],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    m3u_lines = ["#EXTM3U"]
    for ch in final_list:
        safe_name = ch["name"].replace("\n", " ").replace(",", " ").strip()
        grp_name = ch.get("group") or "English Entertainment"
        m3u_lines.append(f"#EXTINF:-1 tvg-name=\"{safe_name}\" group-title=\"{grp_name}\",{safe_name}")
        m3u_lines.append(ch["url"])
    OUT_SYNTH_M3U.write_text("\n".join(m3u_lines) + "\n", encoding="utf-8")
    err_summary = ", ".join(f"{k}:{v}" for k, v in err_counter.most_common(5)) or "none"
    log(
        f"[SynthScraper V4] Working endpoints: {working_endpoints}/{len(LEARNED_SCRAPE_ENDPOINTS)} | "
        f"Playable verified: {len(verified_channels)}/{len(raw_candidates)} | "
        f"Saved {len(final_list)} categorized channels to {OUT_SYNTH_M3U} | Errors: {err_summary}"
    )
if __name__ == "__main__":
    main()
