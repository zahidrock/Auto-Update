"""
Synthesized OTT & Scraper Analyzer Builder (V2.4)
-------------------------------------------------
- Absorbs candidate endpoints from `discovered_sources.json`, `mined_scraper_patterns.json`,
  and existing `synthesized_endpoints.json` without deleting older working endpoints.
- Uses domain-specific header profiles (`domain_headers.json`) during GET probing so
  Referer/Origin-gated OTT streams verify reliably.
- Enforces strict protocol-aware GET verification (HLS manifests/segments, DASH MPDs/segments,
  MPEG-TS 0x47 sync signatures) while rejecting HTML/login/error pages, empty payloads, and DRM.
- Rejects unverified candidate scores (`verified_count > 0` required to be healthy/active).
- Validates public hosts (`is_public_host` with DNS cache) and re-checks redirects (`_SafeRedirectHandler`).
- Generates `synthesized_ott_scraper.py` containing verified endpoints and domain headers.
"""
from __future__ import annotations

import ipaddress
import json
import os
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

DISCOVERED_SOURCES_JSON = Path(os.getenv("DISCOVERED_SOURCES_JSON", "discovered_sources.json"))
MINED_PATTERNS_JSON = Path(os.getenv("MINED_PATTERNS_JSON", "mined_scraper_patterns.json"))
SOURCE_HISTORY_JSON = Path(os.getenv("SOURCE_HISTORY_JSON", "source_history.json"))
DOMAIN_HEADERS_JSON = Path(os.getenv("DOMAIN_HEADERS_JSON", "domain_headers.json"))
SYNTH_ENDPOINTS_JSON = Path(os.getenv("SYNTH_ENDPOINTS_JSON", "synthesized_endpoints.json"))
SYNTH_SCRAPER_PY = Path(os.getenv("SYNTH_SCRAPER_PY", "synthesized_ott_scraper.py"))

PROBE_TIMEOUT = max(2.5, min(20.0, float(os.getenv("SYNTH_PROBE_TIMEOUT", "7.0"))))
PROBE_WORKERS = max(4, min(24, int(os.getenv("SYNTH_PROBE_WORKERS", "12"))))
MAX_CANDIDATE_ENDPOINTS = max(10, min(500, int(os.getenv("SYNTH_MAX_CANDIDATES", "180"))))
MAX_STREAMS_PER_ENDPOINT = max(1, min(20, int(os.getenv("SYNTH_STREAMS_PER_EP", "6"))))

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

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

_DNS_CACHE_LOCK = threading.Lock()
_DNS_PUBLIC_CACHE: Dict[str, Tuple[float, bool]] = {}
_DNS_CACHE_TTL_SEC = 300.0

URL_EXTRACT_RE = re.compile(r"https?://[^\s'\"<>()\]]+", re.I)
DRM_MARKERS = ("widevine", "playready", "sample-aes", "cenc:default_kid")
HTML_MARKERS = (
    "<!doctype html",
    "<html",
    "<head",
    "<body",
    "<form",
    "<input",
    "access denied",
    "unauthorized",
    "token expired",
    "stream expired",
    "login required",
    "sign in",
    "log in",
    "404 not found",
)


def log(msg: str) -> None:
    print(f"[SynthBuilderV2.4] {msg}", flush=True)


def load_json_dict(path: Path) -> Dict[str, Any]:
    try:
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception as exc:
        log(f"Could not read {path}: {exc}")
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


def get_headers_for_url(url: str, referer: Optional[str] = None) -> Dict[str, str]:
    headers: Dict[str, str] = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Connection": "close",
    }
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    if host:
        for dom_suffix, prof in DOMAIN_HEADERS.items():
            if host == dom_suffix or host.endswith("." + dom_suffix):
                headers.update(prof)
                break
    if referer and "Referer" not in headers:
        headers["Referer"] = referer
    return headers


def _is_global_ip_str(ip_str: str) -> bool:
    try:
        ip_obj = ipaddress.ip_address(ip_str.split("%", 1)[0])
        return bool(ip_obj.is_global) and not (
            ip_obj.is_private
            or ip_obj.is_loopback
            or ip_obj.is_link_local
            or ip_obj.is_multicast
            or ip_obj.is_reserved
            or ip_obj.is_unspecified
        )
    except ValueError:
        return False


def is_public_host(url_or_host: str) -> bool:
    raw = (url_or_host or "").strip()
    if not raw:
        return False
    host = raw
    if "://" in raw:
        parsed = urllib.parse.urlparse(raw)
        if parsed.scheme not in ("http", "https"):
            return False
        host = parsed.hostname or ""
    host = host.strip().lower().rstrip(".")
    if not host or host in ("localhost", "localhost.localdomain") or host.endswith((".local", ".internal", ".lan")):
        return False

    try:
        ipaddress.ip_address(host.split("%", 1)[0])
        return _is_global_ip_str(host)
    except ValueError:
        pass

    now = time.monotonic()
    with _DNS_CACHE_LOCK:
        cached = _DNS_PUBLIC_CACHE.get(host)
        if cached and (now - cached[0]) < _DNS_CACHE_TTL_SEC:
            return cached[1]

    is_pub = False
    try:
        infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
        resolved_ips = {info[4][0] for info in infos if info and info[4]}
        if resolved_ips and all(_is_global_ip_str(ip) for ip in resolved_ips):
            is_pub = True
    except Exception:
        is_pub = False

    with _DNS_CACHE_LOCK:
        _DNS_PUBLIC_CACHE[host] = (now, is_pub)
    return is_pub


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        abs_target = urllib.parse.urljoin(req.full_url, newurl)
        if not is_public_host(abs_target):
            raise urllib.error.URLError(f"Blocked redirect to non-public host: {abs_target}")
        return super().redirect_request(req, fp, code, msg, headers, abs_target)


_SAFE_OPENER = urllib.request.build_opener(
    urllib.request.HTTPSHandler(context=SSL_CTX),
    _SafeRedirectHandler(),
)


def clean_url(raw_u: str, base_url: str = "") -> str:
    if not raw_u or not isinstance(raw_u, str):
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
        return u
    if base_url:
        return urllib.parse.urljoin(base_url, u)
    return ""


def http_get_bytes(
    url: str,
    max_bytes: int = 262144,
    timeout: float = PROBE_TIMEOUT,
    referer: Optional[str] = None,
) -> Tuple[int, Dict[str, str], bytes, str]:
    if not is_public_host(url):
        return 0, {}, b"", url
    headers = get_headers_for_url(url, referer=referer)
    try:
        req = urllib.request.Request(url, headers=headers, method="GET")
        with _SAFE_OPENER.open(req, timeout=timeout) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            final_url = resp.geturl() or url
            if not is_public_host(final_url):
                return 0, {}, b"", final_url
            hdrs = {
                str(k).lower(): str(v)
                for k, v in (resp.headers.items() if resp.headers else [])
            }
            data = resp.read(max_bytes) if max_bytes > 0 else resp.read()
            return status, hdrs, data or b"", final_url
    except urllib.error.HTTPError as exc:
        hdrs = {
            str(k).lower(): str(v)
            for k, v in (exc.headers.items() if exc.headers else [])
        }
        body = b""
        try:
            body = exc.read(4096) or b""
        except Exception:
            pass
        return int(exc.code), hdrs, body, exc.geturl() or url
    except Exception:
        return 0, {}, b"", url


def _looks_like_html_or_error(text: str, headers: Optional[Dict[str, str]] = None) -> bool:
    ctype = (headers or {}).get("content-type", "").lower()
    low = (text or "").lstrip().lower()
    if "text/html" in ctype or "application/xhtml+xml" in ctype:
        return True
    if low.startswith(("<!doctype html", "<html", "<head", "<body", "<script")):
        return True
    if "<form" in low and ("login" in low or "password" in low or "sign in" in low):
        return True
    return any(tok in low[:2048] for tok in HTML_MARKERS)


def _has_drm(text: str) -> bool:
    low = (text or "").lower()
    return any(tok in low for tok in DRM_MARKERS)


def _is_mpeg_ts_bytes(data: bytes) -> bool:
    if not data or len(data) < 16:
        return False
    if len(data) >= 188 * 2:
        for offset in range(min(len(data) - 188, 512)):
            if data[offset] == 0x47 and data[offset + 188] == 0x47:
                return True
    return data[0] == 0x47


def _is_plausible_media_segment(data: bytes) -> bool:
    if not data or len(data) < 16:
        return False
    if _is_mpeg_ts_bytes(data):
        return True
    if len(data) >= 8 and data[4:8] in (b"ftyp", b"styp", b"sidx", b"moof", b"moov", b"mdat", b"emsg"):
        return True
    if len(data) >= 2 and data[0] == 0xFF and (data[1] & 0xF0) == 0xF0:
        return True
    if data[:3] == b"ID3" or data[:4] in (b"OggS", b"\x1a\x45\xdf\xa3"):
        return True
    head_txt = data[:512].lstrip().decode("utf-8", errors="ignore").lower()
    if any(tok in head_txt for tok in HTML_MARKERS) or _has_drm(head_txt):
        return False
    if head_txt.startswith(("<?xml", "{", "error", "404", "403")):
        return False
    non_ascii = sum(1 for b in data[:512] if b >= 0x80 or b < 0x09)
    return non_ascii >= 8


def verify_hls_stream(manifest_text: str, manifest_url: str, depth: int = 0) -> Tuple[bool, str]:
    low = (manifest_text or "").lower()
    if "#extm3u" not in low:
        return False, "not_m3u8"
    if _has_drm(low):
        return False, "drm_protected"
    if "#ext-x-endlist" in low and "#ext-x-media-sequence" not in low:
        return False, "vod_endlist"

    variants: List[str] = []
    segments: List[str] = []
    next_is_variant = False

    for raw_line in (manifest_text or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#"):
            up = line.upper()
            if up.startswith("#EXT-X-STREAM-INF"):
                next_is_variant = True
            elif up.startswith("#EXT-X-MAP:"):
                m_uri = re.search(r'URI=(?:"([^"]+)"|\'([^\']+)\'|([^\s,]+))', line, re.I)
                if m_uri:
                    seg_u = clean_url(m_uri.group(1) or m_uri.group(2) or m_uri.group(3) or "", manifest_url)
                    if seg_u and seg_u not in segments:
                        segments.append(seg_u)
            continue

        resolved = clean_url(line, manifest_url)
        if not resolved:
            next_is_variant = False
            continue
        if next_is_variant or urllib.parse.urlparse(resolved).path.lower().endswith(".m3u8"):
            if resolved not in variants:
                variants.append(resolved)
        else:
            if resolved not in segments:
                segments.append(resolved)
        next_is_variant = False

    for seg_url in segments[:3]:
        st, hdrs, seg_data, _ = http_get_bytes(
            seg_url, max_bytes=16384, timeout=min(PROBE_TIMEOUT, 6.0), referer=manifest_url
        )
        if st in (200, 206) and seg_data:
            if not _looks_like_html_or_error(seg_data.decode("utf-8", errors="ignore"), hdrs):
                if _is_plausible_media_segment(seg_data):
                    return True, "verified_hls_segment"

    if depth < 2:
        for var_url in variants[:3]:
            st, hdrs, var_data, final_var = http_get_bytes(
                var_url, max_bytes=262144, timeout=PROBE_TIMEOUT, referer=manifest_url
            )
            if st in (200, 206) and var_data:
                var_txt = var_data.decode("utf-8", errors="ignore")
                if _looks_like_html_or_error(var_txt, hdrs) or _has_drm(var_txt):
                    continue
                if "#extm3u" in var_txt.lower():
                    ok, rsn = verify_hls_stream(var_txt, final_var or var_url, depth=depth + 1)
                    if ok:
                        return True, f"verified_hls_variant:{rsn}"
                elif _is_plausible_media_segment(var_data):
                    return True, "verified_hls_variant_media"

    return False, "hls_no_playable_segment"


def verify_dash_stream(mpd_text: str, mpd_url: str) -> Tuple[bool, str]:
    low = (mpd_text or "").lower()
    if "<mpd" not in low:
        return False, "not_mpd"
    if _has_drm(low):
        return False, "drm_protected"
    if 'type="static"' in low or "type='static'" in low:
        return False, "dash_static_vod"

    try:
        clean_xml = re.sub(r'\sxmlns(?:[:\w-]+)?="[^"]+"', "", mpd_text, count=12)
        root = ET.fromstring(clean_xml)
    except Exception:
        return False, "dash_invalid_xml"

    seg_candidates: List[str] = []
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
                    if u and u not in seg_candidates:
                        seg_candidates.append(u)
        if len(seg_candidates) >= 3:
            break

    for seg_u in seg_candidates[:3]:
        st, hdrs, seg_data, _ = http_get_bytes(
            seg_u, max_bytes=16384, timeout=min(PROBE_TIMEOUT, 6.0), referer=mpd_url
        )
        if st in (200, 206) and seg_data:
            if not _looks_like_html_or_error(seg_data.decode("utf-8", errors="ignore"), hdrs):
                if _is_plausible_media_segment(seg_data):
                    return True, "verified_dash_segment"

    return False, "dash_no_playable_segment"


def verify_stream_url(url: str, referer: Optional[str] = None) -> Tuple[bool, str, str]:
    st, hdrs, data, final_url = http_get_bytes(url, max_bytes=262144, timeout=PROBE_TIMEOUT, referer=referer)
    if st not in (200, 206) or not data:
        return False, "unknown", f"http_{st}" if st else "network_error"

    txt = data.decode("utf-8", errors="ignore")
    if _looks_like_html_or_error(txt, hdrs):
        return False, "unknown", "html_or_login_response"
    if _has_drm(txt):
        return False, "unknown", "drm_protected"

    path_low = urllib.parse.urlparse(final_url or url).path.lower()
    ctype_low = hdrs.get("content-type", "").lower()
    low = txt.lower()

    if "#extm3u" in low or path_low.endswith(".m3u8") or "mpegurl" in ctype_low:
        ok, rsn = verify_hls_stream(txt, final_url or url)
        return ok, "hls", rsn

    if "<mpd" in low or path_low.endswith(".mpd") or "dash+xml" in ctype_low:
        ok, rsn = verify_dash_stream(txt, final_url or url)
        return ok, "dash", rsn

    if _is_mpeg_ts_bytes(data) or path_low.endswith(".ts"):
        ok = _is_mpeg_ts_bytes(data)
        return ok, "ts", "verified_mpeg_ts" if ok else "invalid_ts_sync"

    if _is_plausible_media_segment(data):
        return True, "media", "verified_media_bytes"

    return False, "unknown", "unrecognized_or_empty_stream"


def _extract_urls_from_json_node(node: Any, base_url: str, out: List[str]) -> None:
    if isinstance(node, str):
        for match in URL_EXTRACT_RE.findall(node):
            u = clean_url(match, base_url)
            if u:
                out.append(u)
        if node.startswith(("/", "http://", "https://")):
            u = clean_url(node, base_url)
            if u:
                out.append(u)
    elif isinstance(node, list):
        for item in node:
            _extract_urls_from_json_node(item, base_url, out)
    elif isinstance(node, dict):
        for val in node.values():
            _extract_urls_from_json_node(val, base_url, out)


def extract_candidate_streams(payload_bytes: bytes, base_url: str) -> List[str]:
    if not payload_bytes:
        return []
    txt = payload_bytes.decode("utf-8", errors="ignore")
    raw_urls: List[str] = []

    stripped = txt.lstrip()
    if stripped.startswith(("{", "[")):
        try:
            parsed = json.loads(txt)
            _extract_urls_from_json_node(parsed, base_url, raw_urls)
        except Exception:
            pass

    for line in txt.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        u = clean_url(s, base_url)
        if u:
            raw_urls.append(u)

    for match in URL_EXTRACT_RE.findall(txt):
        u = clean_url(match, base_url)
        if u:
            raw_urls.append(u)

    seen: Set[str] = set()
    cleaned_list: List[str] = []
    for u in raw_urls:
        if u not in seen and is_public_host(u):
            seen.add(u)
            cleaned_list.append(u)
    return cleaned_list


def probe_candidate_endpoint(endpoint_url: str) -> Dict[str, Any]:
    now_ts = int(time.time())
    if not is_public_host(endpoint_url):
        return {
            "url": endpoint_url,
            "probed": False,
            "healthy": False,
            "raw_count": 0,
            "verified_count": 0,
            "verified_streams": [],
            "last_checked": now_ts,
            "reason": "non_public_host",
        }

    st, hdrs, body, final_url = http_get_bytes(endpoint_url, max_bytes=524288, timeout=PROBE_TIMEOUT)
    if st not in (200, 206) or not body:
        return {
            "url": endpoint_url,
            "probed": True,
            "healthy": False,
            "raw_count": 0,
            "verified_count": 0,
            "verified_streams": [],
            "last_checked": now_ts,
            "reason": f"endpoint_http_{st}" if st else "endpoint_unreachable",
        }

    effective_url = final_url or endpoint_url
    txt = body.decode("utf-8", errors="ignore")
    low = txt.lower()
    path_low = urllib.parse.urlparse(effective_url).path.lower()

    is_direct_stream = (
        "#ext-x-stream-inf" in low
        or "#ext-x-targetduration" in low
        or "<mpd" in low
        or _is_mpeg_ts_bytes(body)
        or path_low.endswith(".ts")
    )

    if is_direct_stream:
        candidate_streams = [effective_url]
    else:
        candidate_streams = extract_candidate_streams(body, effective_url)

    raw_count = len(candidate_streams)
    verified_streams: List[Dict[str, str]] = []
    for cand_u in candidate_streams[:MAX_STREAMS_PER_ENDPOINT]:
        ok, kind, reason = verify_stream_url(cand_u, referer=effective_url)
        if ok:
            verified_streams.append({
                "url": cand_u,
                "kind": kind,
                "reason": reason,
            })

    verified_count = len(verified_streams)
    healthy = verified_count > 0
    return {
        "url": endpoint_url,
        "probed": True,
        "healthy": healthy,
        "raw_count": raw_count,
        "verified_count": verified_count,
        "verified_streams": verified_streams,
        "last_checked": now_ts,
        "reason": "ok" if healthy else "no_verified_playable_streams",
    }


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, path)


def atomic_write_json(path: Path, payload: Dict[str, Any], compact: bool = False) -> None:
    indent = None if compact else 2
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=indent, separators=(',', ':') if compact else None))


def collect_candidate_endpoints(
    discovered: Dict[str, Any],
    mined_patterns: Dict[str, Any],
    existing: Dict[str, Any],
    history_data: Dict[str, Any],
) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()

    def add_u(raw: Any) -> None:
        u = clean_url(str(raw or ""))
        if u and u not in seen and is_public_host(u):
            seen.add(u)
            urls.append(u)

    for key in ("playlists", "direct_streams", "json_api_streams", "discovered_api_routes", "all_bot_playlists", "all_upstream_sources"):
        items = discovered.get(key)
        if isinstance(items, list):
            for x in items:
                add_u(x.get("url") if isinstance(x, dict) else x)

    for ep in (mined_patterns.get("discovered_endpoints") or []):
        add_u(ep)

    prev_eps = existing.get("endpoints")
    if isinstance(prev_eps, dict):
        for ep_url in prev_eps.keys():
            add_u(ep_url)
    elif isinstance(prev_eps, list):
        for ep_obj in prev_eps:
            add_u(ep_obj.get("url") if isinstance(ep_obj, dict) else ep_obj)

    hist_sources = history_data.get("sources") if isinstance(history_data, dict) else {}
    if not isinstance(hist_sources, dict):
        hist_sources = {}
    prev_map = prev_eps if isinstance(prev_eps, dict) else {}

    def endpoint_rank(u: str) -> float:
        h_rec = hist_sources.get(u) if isinstance(hist_sources.get(u), dict) else {}
        e_rec = prev_map.get(u) if isinstance(prev_map.get(u), dict) else {}
        return float(h_rec.get("trust_score", 50.0)) + float(e_rec.get("score", 0.0))

    return sorted(urls, key=endpoint_rank, reverse=True)[:MAX_CANDIDATE_ENDPOINTS]


def generate_synthesized_scraper_module(endpoints_map: Dict[str, Dict[str, Any]], out_py: Path = SYNTH_SCRAPER_PY) -> None:
    healthy_urls = sorted(
        ep_url
        for ep_url, rec in endpoints_map.items()
        if isinstance(rec, dict) and rec.get("healthy") and int(rec.get("verified_count", 0)) > 0
    )
    code_lines = [
        '"""',
        "Auto-Synthesized OTT & IPTV Scraper Module",
        "Generated automatically by script_analyzer_builder.py (V2.4)",
        '"""',
        "from __future__ import annotations",
        "from typing import Dict, List",
        "",
        "SYNTHESIZED_VERIFIED_ENDPOINTS: List[str] = [",
    ]
    for u in healthy_urls:
        code_lines.append(f"    {json.dumps(u)},")
    code_lines.extend([
        "]",
        "",
        f"SYNTHESIZED_DOMAIN_HEADERS: Dict[str, Dict[str, str]] = {json.dumps(DOMAIN_HEADERS, indent=2)}",
        "",
        "def get_synthesized_endpoints() -> List[str]:",
        "    return list(SYNTHESIZED_VERIFIED_ENDPOINTS)",
        "",
    ])
    atomic_write_text(out_py, "\n".join(code_lines))


def build_and_update_endpoints() -> int:
    discovered = load_json_dict(DISCOVERED_SOURCES_JSON)
    mined_patterns = load_json_dict(MINED_PATTERNS_JSON)
    existing = load_json_dict(SYNTH_ENDPOINTS_JSON)
    history_data = load_json_dict(SOURCE_HISTORY_JSON)

    prev_map: Dict[str, Dict[str, Any]] = {}
    if isinstance(existing.get("endpoints"), dict):
        for k, v in existing["endpoints"].items():
            if isinstance(v, dict):
                prev_map[k] = dict(v)

    candidates = collect_candidate_endpoints(discovered, mined_patterns, existing, history_data)
    if not candidates:
        log("No candidate endpoints found; preserving existing endpoint records untouched.")
        return 0

    probe_results: Dict[str, Dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=PROBE_WORKERS) as pool:
        fmap = {pool.submit(probe_candidate_endpoint, u): u for u in candidates}
        for fut in as_completed(fmap):
            u = fmap[fut]
            try:
                probe_results[u] = fut.result()
            except Exception as exc:
                probe_results[u] = {
                    "url": u,
                    "probed": True,
                    "healthy": False,
                    "raw_count": 0,
                    "verified_count": 0,
                    "verified_streams": [],
                    "last_checked": int(time.time()),
                    "reason": f"probe_exception:{type(exc).__name__}",
                }

    updated_map: Dict[str, Dict[str, Any]] = dict(prev_map)
    for u, res in probe_results.items():
        if not res.get("probed"):
            continue

        prev_rec = prev_map.get(u, {})
        prev_score = float(prev_rec.get("score", 0.0))
        prev_streak = int(prev_rec.get("fail_streak", 0))
        v_cnt = int(res.get("verified_count", 0))
        r_cnt = int(res.get("raw_count", 0))

        if v_cnt > 0:
            new_score = min(100.0, round(prev_score * 0.7 + min(30.0, v_cnt * 10.0), 2))
            healthy = True
            fail_streak = 0
        else:
            new_score = max(0.0, round(prev_score * 0.6 - 5.0, 2))
            healthy = False
            fail_streak = prev_streak + 1

        updated_map[u] = {
            "url": u,
            "healthy": healthy,
            "score": new_score,
            "raw_count": r_cnt,
            "verified_count": v_cnt,
            "fail_streak": fail_streak,
            "verified_streams": res.get("verified_streams", []),
            "last_checked": res.get("last_checked", int(time.time())),
            "reason": res.get("reason", ""),
        }

    healthy_total = sum(
        1 for rec in updated_map.values()
        if rec.get("healthy") and int(rec.get("verified_count", 0)) > 0
    )

    out_payload = {
        "updated_at": int(time.time()),
        "total_endpoints": len(updated_map),
        "healthy_endpoints": healthy_total,
        "endpoints": updated_map,
    }
    atomic_write_json(SYNTH_ENDPOINTS_JSON, out_payload, compact=True)
    generate_synthesized_scraper_module(updated_map, SYNTH_SCRAPER_PY)
    log(
        f"Probed {len(probe_results)} endpoints -> healthy={healthy_total}, "
        f"total_tracked={len(updated_map)} (synthesized module -> {SYNTH_SCRAPER_PY})"
    )
    return 0


def main() -> int:
    return build_and_update_endpoints()


if __name__ == "__main__":
    raise SystemExit(main())
