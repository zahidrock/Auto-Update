"""
Autonomous IPTV Playlist Pruner & Recovery Engine (V3.0)
- Takes an isolated pre-prune snapshot before any modification.
- Verifies streams end-to-end via GET requests (HLS manifest + segment, DASH segment, MPEG-TS sync).
- Rejects HTTP 200 HTML/login/error pages, empty payloads, and DRM streams.
- Enforces Network Failure Guard, HTTP 429 Guard, Host-wide Failure Guard, and MIN_KEEP_RATIO (0.85).
- Atomically writes pruned output and updates last-good backup only after full validation.
"""
import os
import re
import shutil
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# ----------------------------- Configuration -----------------------------

INPUT_M3U = Path(os.getenv("PRUNE_INPUT_M3U", "playlist.m3u"))
OUTPUT_M3U = Path(os.getenv("PRUNE_OUTPUT_M3U", "playlist_clean.m3u"))
BACKUP_M3U = Path(os.getenv("PRUNE_BACKUP_M3U", "playlist.last_good.m3u"))
SNAPSHOT_DIR = Path(os.getenv("PRUNE_SNAPSHOT_DIR", ".pruner_snapshots"))
MAX_SNAPSHOTS = max(3, min(30, int(os.getenv("PRUNE_MAX_SNAPSHOTS", "10"))))

MIN_KEEP_RATIO = max(0.10, min(1.00, float(os.getenv("MIN_KEEP_RATIO", "0.85"))))
MIN_VALID_STREAMS = max(1, int(os.getenv("PRUNE_MIN_VALID_STREAMS", "5")))
MAX_WORKERS = max(4, min(24, int(os.getenv("PRUNE_WORKERS", "12"))))
STREAM_TIMEOUT = max(3.0, min(20.0, float(os.getenv("PRUNE_TIMEOUT", "7.0"))))
MAX_SAMPLE_BYTES = max(16384, min(524288, int(os.getenv("PRUNE_MAX_SAMPLE_BYTES", "131072"))))

# Guards against transient network outages, rate-limiting, or single-host blocks
NETWORK_FAIL_ABORT_RATIO = max(0.20, min(0.95, float(os.getenv("PRUNE_NET_FAIL_ABORT_RATIO", "0.45"))))
HTTP_429_PAUSE_SECONDS = max(5.0, min(120.0, float(os.getenv("PRUNE_429_PAUSE_SECONDS", "20.0"))))
HOST_FAIL_THRESHOLD = max(2, min(20, int(os.getenv("PRUNE_HOST_FAIL_THRESHOLD", "4"))))

PRUNER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

_HTML_LOGIN_SIGNATURES = (
    "<!doctype html",
    "<html",
    "<head",
    "<body",
    "<form",
    "<input",
    'name="password"',
    "name='password'",
    'type="password"',
    "type='password'",
    "sign in",
    "log in",
    "login",
    "unauthorized",
    "access denied",
    "forbidden",
    "token expired",
    "stream expired",
    "session expired",
)

_DRM_SIGNATURES = (
    "sample-aes",
    "widevine",
    "playready",
    "cenc:default_kid",
)


# ----------------------------- Guard State -------------------------------

class RuntimeGuardState:
    """Thread-safe tracker for HTTP 429 rate limits, host-wide failures, and global network health."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.host_pause_until: Dict[str, float] = {}
        self.host_consecutive_net_fails: Dict[str, int] = defaultdict(int)
        self.host_protected: set[str] = set()
        self.global_429_count: int = 0
        self.total_checked: int = 0
        self.network_errors: int = 0

    def is_host_paused(self, host: str) -> bool:
        if not host:
            return False
        with self.lock:
            return time.time() < self.host_pause_until.get(host, 0.0)

    def is_host_protected(self, host: str) -> bool:
        if not host:
            return False
        with self.lock:
            return host in self.host_protected

    def record_outcome(self, host: str, status: int, alive: bool, reason: str) -> None:
        with self.lock:
            self.total_checked += 1
            if status == 429:
                self.global_429_count += 1
                if host:
                    self.host_pause_until[host] = time.time() + HTTP_429_PAUSE_SECONDS
                    self.host_protected.add(host)
                return

            if status == 0 or reason == "network_error":
                self.network_errors += 1
                if host:
                    self.host_consecutive_net_fails[host] += 1
                    if self.host_consecutive_net_fails[host] >= HOST_FAIL_THRESHOLD:
                        self.host_protected.add(host)
                return

            if alive and host:
                self.host_consecutive_net_fails[host] = 0

    def network_failure_ratio(self) -> float:
        with self.lock:
            if self.total_checked <= 0:
                return 0.0
            return self.network_errors / float(self.total_checked)


# ----------------------------- Utilities ---------------------------------

def log(msg: str) -> None:
    print(msg, flush=True)


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp_path.write_text(content, encoding="utf-8")
    os.replace(tmp_path, path)


def atomic_copy_file(src: Path, dst: Path) -> None:
    if not src.exists():
        raise FileNotFoundError(f"Missing source file for atomic copy: {src}")
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dst.with_name(f".{dst.name}.tmp.{os.getpid()}")
    shutil.copy2(src, tmp_path)
    os.replace(tmp_path, dst)


def resolve_url(raw_url: str, base_url: str = "") -> str:
    if not raw_url or not isinstance(raw_url, str):
        return ""
    cleaned = (
        raw_url.replace("\\/", "/")
        .replace("\\u002f", "/")
        .replace("\\u002F", "/")
        .strip()
        .strip("\"'")
    )
    if not cleaned or cleaned.startswith(("#", "javascript:", "data:", "mailto:")):
        return ""
    if cleaned.startswith(("http://", "https://")):
        return cleaned
    if base_url:
        return urllib.parse.urljoin(base_url, cleaned)
    return ""


# ------------------------ Stream Verification ----------------------------

def http_get_bytes(
    url: str,
    max_bytes: int = MAX_SAMPLE_BYTES,
    timeout: float = STREAM_TIMEOUT,
    referer: Optional[str] = None,
) -> Tuple[int, Dict[str, str], bytes, str]:
    """Performs a GET request and returns (status_code, headers_lower, body_bytes, final_url)."""
    headers = {
        "User-Agent": PRUNER_UA,
        "Accept": "*/*",
        "Connection": "close",
    }
    if referer:
        headers["Referer"] = referer

    try:
        req = urllib.request.Request(url, headers=headers, method="GET")
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            final_url = resp.geturl() or url
            resp_headers = {
                str(k).lower(): str(v)
                for k, v in (resp.headers.items() if resp.headers else [])
            }
            data = resp.read(max_bytes) if max_bytes > 0 else resp.read()
            return status, resp_headers, data or b"", final_url
    except urllib.error.HTTPError as exc:
        err_headers = {
            str(k).lower(): str(v)
            for k, v in (exc.headers.items() if exc.headers else [])
        }
        err_body = b""
        try:
            err_body = exc.read(4096) or b""
        except Exception:
            err_body = b""
        return int(exc.code), err_headers, err_body, exc.geturl() or url
    except Exception:
        return 0, {}, b"", url


def is_mpeg_ts_bytes(data: bytes) -> bool:
    """Validates MPEG-TS sync byte (0x47) across packet boundaries when available."""
    if not data:
        return False
    if len(data) >= 188 * 2:
        for offset in range(min(len(data) - 188, 512)):
            if data[offset] == 0x47 and data[offset + 188] == 0x47:
                return True
    if data[0] == 0x47 and len(data) >= 16:
        return True
    return False


def is_media_segment_bytes(data: bytes) -> bool:
    """Validates binary audio/video segment signatures and rejects HTML/JSON/text errors."""
    if not data or len(data) < 16:
        return False

    if is_mpeg_ts_bytes(data):
        return True

    # fMP4 / ISOBMFF boxes
    if len(data) >= 8 and data[4:8] in (b"ftyp", b"styp", b"sidx", b"moof", b"moov", b"mdat", b"emsg"):
        return True

    # AAC ADTS sync
    if len(data) >= 2 and data[0] == 0xFF and (data[1] & 0xF0) == 0xF0:
        return True

    # ID3-wrapped audio segments
    if data[:3] == b"ID3":
        return True

    # Ogg / WebM / Matroska
    if data[:4] in (b"OggS", b"\x1a\x45\xdf\xa3"):
        return True

    head_txt = data[:512].lstrip().decode("utf-8", errors="ignore").lower()
    if any(sig in head_txt for sig in _HTML_LOGIN_SIGNATURES):
        return False
    if head_txt.startswith(("<?xml", "{", "error", "not found", "404", "403", "expired")):
        return False

    non_ascii = sum(1 for b in data[:512] if b >= 0x80 or b < 0x09)
    return non_ascii >= 8


def looks_like_html_or_login(text: str, headers: Optional[Dict[str, str]] = None) -> bool:
    ctype = (headers or {}).get("content-type", "").lower()
    low = (text or "").lstrip().lower()

    if "text/html" in ctype or "application/xhtml+xml" in ctype:
        return True

    if low.startswith(("<!doctype html", "<html", "<head", "<body", "<script")):
        return True

    if "<form" in low and ("login" in low or "password" in low or "sign in" in low):
        return True

    if any(
        marker in low[:2048]
        for marker in (
            "<title>login",
            "<title>sign in",
            "please log in",
            "please login",
            "invalid token",
            "token expired",
            "stream expired",
            "channel offline",
            "stream offline",
        )
    ):
        return True

    return False


def parse_hls_manifest(manifest_text: str, manifest_url: str) -> Tuple[List[str], List[str]]:
    """Extracts (variant_playlist_urls, media_segment_urls) from an M3U8 manifest."""
    variants: List[str] = []
    segments: List[str] = []
    expect_variant = False
    expect_segment = False

    for raw_line in (manifest_text or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue

        if line.startswith("#"):
            upper = line.upper()
            if upper.startswith("#EXT-X-STREAM-INF"):
                expect_variant = True
                expect_segment = False
            elif upper.startswith("#EXTINF"):
                expect_segment = True
                expect_variant = False
            elif upper.startswith("#EXT-X-MAP:"):
                m = re.search(r'URI=(?:"([^"]+)"|\'([^\']+)\'|([^\s,]+))', line, re.I)
                if m:
                    uri_raw = m.group(1) or m.group(2) or m.group(3) or ""
                    resolved = resolve_url(uri_raw, manifest_url)
                    if resolved and resolved not in segments:
                        segments.append(resolved)
            continue

        resolved = resolve_url(line, manifest_url)
        if not resolved:
            expect_variant = False
            expect_segment = False
            continue

        path_only = urllib.parse.urlparse(resolved).path.lower()
        if expect_variant or path_only.endswith(".m3u8"):
            if resolved not in variants:
                variants.append(resolved)
        else:
            if resolved not in segments:
                segments.append(resolved)

        expect_variant = False
        expect_segment = False

    return variants, segments


def verify_hls_segment_url(seg_url: str, referer: str, timeout: float = 5.0) -> bool:
    status, headers, payload, _ = http_get_bytes(
        seg_url,
        max_bytes=16384,
        timeout=timeout,
        referer=referer,
    )
    if status not in (200, 206) or not payload:
        return False
    if looks_like_html_or_login(payload.decode("utf-8", errors="ignore"), headers):
        return False
    return is_media_segment_bytes(payload)


def verify_hls_manifest(
    manifest_text: str,
    manifest_url: str,
    timeout: float = 6.0,
    depth: int = 0,
) -> Tuple[bool, str]:
    low = (manifest_text or "").lower()
    if "#extm3u" not in low:
        return False, "invalid_hls_manifest"
    if any(drm in low for drm in _DRM_SIGNATURES):
        return False, "drm_protected"
    if "#ext-x-endlist" in low and "#ext-x-media-sequence" not in low:
        return False, "hls_vod_endlist"

    variants, segments = parse_hls_manifest(manifest_text, manifest_url)
    if not variants and not segments:
        return False, "hls_empty_manifest"

    for seg_url in segments[:3]:
        if verify_hls_segment_url(seg_url, referer=manifest_url, timeout=min(timeout, 5.0)):
            return True, "verified_hls_segment"

    if depth < 2:
        for var_url in variants[:3]:
            v_status, v_headers, v_bytes, v_final = http_get_bytes(
                var_url,
                max_bytes=MAX_SAMPLE_BYTES,
                timeout=timeout,
                referer=manifest_url,
            )
            if v_status not in (200, 206) or not v_bytes:
                continue
            v_text = v_bytes.decode("utf-8", errors="ignore")
            if looks_like_html_or_login(v_text, v_headers):
                continue
            if "#extm3u" not in v_text.lower():
                if is_media_segment_bytes(v_bytes):
                    return True, "verified_hls_variant_media"
                continue
            ok, reason = verify_hls_manifest(v_text, v_final or var_url, timeout=timeout, depth=depth + 1)
            if ok:
                return True, f"verified_hls_variant:{reason}"

    return False, "hls_no_playable_segment"


def extract_dash_sample_segments(mpd_text: str, mpd_url: str) -> List[str]:
    urls: List[str] = []
    try:
        sanitized = re.sub(r'\sxmlns(?:[:\w-]+)?="[^"]+"', "", mpd_text, count=12)
        root = ET.fromstring(sanitized)
    except Exception:
        return urls

    root_base = mpd_url
    root_base_el = root.find("BaseURL")
    if root_base_el is not None and (root_base_el.text or "").strip():
        root_base = resolve_url(root_base_el.text.strip(), root_base) or root_base

    for period in root.findall(".//Period"):
        p_base = root_base
        p_base_el = period.find("BaseURL")
        if p_base_el is not None and (p_base_el.text or "").strip():
            p_base = resolve_url(p_base_el.text.strip(), p_base) or p_base

        for aset in period.findall(".//AdaptationSet"):
            a_base = p_base
            a_base_el = aset.find("BaseURL")
            if a_base_el is not None and (a_base_el.text or "").strip():
                a_base = resolve_url(a_base_el.text.strip(), a_base) or a_base

            aset_tmpl = aset.find("SegmentTemplate")
            for rep in aset.findall(".//Representation"):
                r_base = a_base
                r_base_el = rep.find("BaseURL")
                if r_base_el is not None and (r_base_el.text or "").strip():
                    r_base = resolve_url(r_base_el.text.strip(), r_base) or r_base

                seg_tmpl = rep.find("SegmentTemplate") or aset_tmpl
                if seg_tmpl is not None:
                    start_num = int(seg_tmpl.attrib.get("startNumber") or 1)
                    rep_id = rep.attrib.get("id", "1")
                    bw = rep.attrib.get("bandwidth", "1000000")
                    for attr in ("initialization", "media"):
                        tmpl_val = seg_tmpl.attrib.get(attr, "")
                        if tmpl_val:
                            expanded = (
                                tmpl_val.replace("$RepresentationID$", rep_id)
                                .replace("$Bandwidth$", bw)
                            )
                            expanded = re.sub(
                                r"\$Number(?:%0(\d+)d)?\$",
                                lambda m: f"{start_num:0{int(m.group(1) or 1)}d}",
                                expanded,
                            )
                            expanded = expanded.replace("$$", "$")
                            resolved = resolve_url(expanded, r_base)
                            if resolved and resolved not in urls:
                                urls.append(resolved)

                seg_list = rep.find("SegmentList") or aset.find("SegmentList")
                if seg_list is not None:
                    init_el = seg_list.find("Initialization")
                    if init_el is not None and init_el.attrib.get("sourceURL"):
                        resolved = resolve_url(init_el.attrib["sourceURL"], r_base)
                        if resolved and resolved not in urls:
                            urls.append(resolved)
                    for seg_el in seg_list.findall("SegmentURL")[:2]:
                        resolved = resolve_url(seg_el.attrib.get("media", ""), r_base)
                        if resolved and resolved not in urls:
                            urls.append(resolved)

                if len(urls) >= 4:
                    return urls[:4]

    return urls[:4]


def verify_dash_manifest(mpd_text: str, mpd_url: str, timeout: float = 6.0) -> Tuple[bool, str]:
    low = (mpd_text or "").lower()
    if "<mpd" not in low:
        return False, "invalid_dash_manifest"
    if any(drm in low for drm in _DRM_SIGNATURES):
        return False, "drm_protected"
    if 'type="static"' in low or "type='static'" in low:
        return False, "dash_static_vod"

    segments = extract_dash_sample_segments(mpd_text, mpd_url)
    for seg_url in segments[:3]:
        if verify_hls_segment_url(seg_url, referer=mpd_url, timeout=min(timeout, 5.0)):
            return True, "verified_dash_segment"

    return False, "dash_no_playable_segment"


def check_single_stream(
    url: str,
    guard: Optional[RuntimeGuardState] = None,
    timeout: float = STREAM_TIMEOUT,
) -> Dict[str, Any]:
    """
    Performs protocol-aware stream verification via GET:
    1. Rejects empty responses, HTML/login/error pages, and DRM streams.
    2. Verifies HLS manifests and at least one playable media segment.
    3. Verifies DASH MPD manifests and at least one playable segment.
    4. Verifies MPEG-TS streams using MPEG-TS sync signatures.
    5. Preserves streams when a host is temporarily rate-limited (HTTP 429) or suffering host-wide outages.
    """
    cleaned_url = (url or "").strip()
    if not cleaned_url.startswith(("http://", "https://")):
        return {"alive": False, "keep": False, "reason": "invalid_url", "status": 0}

    host = urllib.parse.urlparse(cleaned_url).netloc.lower()
    if guard is not None:
        if guard.is_host_paused(host) or guard.is_host_protected(host):
            return {"alive": False, "keep": True, "reason": "host_guarded_skip", "status": 429}

    status, headers, payload, final_url = http_get_bytes(
        cleaned_url,
        max_bytes=MAX_SAMPLE_BYTES,
        timeout=timeout,
    )

    if status == 429:
        if guard is not None:
            guard.record_outcome(host, status, False, "http_429")
        return {"alive": False, "keep": True, "reason": "http_429_rate_limited", "status": 429}

    if status == 0:
        if guard is not None:
            guard.record_outcome(host, 0, False, "network_error")
        return {"alive": False, "keep": True, "reason": "network_error", "status": 0}

    if status not in (200, 206):
        if guard is not None:
            guard.record_outcome(host, status, False, f"http_{status}")
        return {"alive": False, "keep": False, "reason": f"http_{status}", "status": status}

    if not payload:
        if guard is not None:
            guard.record_outcome(host, status, False, "empty_response")
        return {"alive": False, "keep": False, "reason": "empty_response", "status": status}

    text_sample = payload.decode("utf-8", errors="ignore")
    low_sample = text_sample.lower()

    if looks_like_html_or_login(text_sample, headers):
        if guard is not None:
            guard.record_outcome(host, status, False, "html_or_login_page")
        return {"alive": False, "keep": False, "reason": "html_or_login_page", "status": status}

    if any(drm in low_sample for drm in _DRM_SIGNATURES):
        if guard is not None:
            guard.record_outcome(host, status, False, "drm_protected")
        return {"alive": False, "keep": False, "reason": "drm_protected", "status": status}

    path_lower = urllib.parse.urlparse(final_url or cleaned_url).path.lower()
    ctype_lower = headers.get("content-type", "").lower()

    # 1. HLS manifest + media segment check
    if "#extm3u" in low_sample or path_lower.endswith(".m3u8") or "mpegurl" in ctype_lower:
        ok, reason = verify_hls_manifest(
            text_sample,
            final_url or cleaned_url,
            timeout=timeout,
            depth=0,
        )
        if guard is not None:
            guard.record_outcome(host, status, ok, reason)
        return {"alive": ok, "keep": ok, "reason": reason, "status": status}

    # 2. DASH MPD + segment check
    if "<mpd" in low_sample or path_lower.endswith(".mpd") or "dash+xml" in ctype_lower:
        ok, reason = verify_dash_manifest(
            text_sample,
            final_url or cleaned_url,
            timeout=timeout,
        )
        if guard is not None:
            guard.record_outcome(host, status, ok, reason)
        return {"alive": ok, "keep": ok, "reason": reason, "status": status}

    # 3. Direct MPEG-TS signature check
    if is_mpeg_ts_bytes(payload) or path_lower.endswith(".ts"):
        ok = is_mpeg_ts_bytes(payload)
        reason = "verified_mpeg_ts" if ok else "invalid_ts_signature"
        if guard is not None:
            guard.record_outcome(host, status, ok, reason)
        return {"alive": ok, "keep": ok, "reason": reason, "status": status}

    # 4. Generic direct media payload check
    if is_media_segment_bytes(payload):
        if guard is not None:
            guard.record_outcome(host, status, True, "verified_media_stream")
        return {"alive": True, "keep": True, "reason": "verified_media_stream", "status": status}

    if guard is not None:
        guard.record_outcome(host, status, False, "unverified_payload")
    return {"alive": False, "keep": False, "reason": "unverified_payload", "status": status}


# ----------------------- Playlist Parsing & Pruning ----------------------

def parse_m3u_entries(m3u_text: str) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Parses global header directives and channel blocks from an M3U playlist."""
    header_lines: List[str] = []
    entries: List[Dict[str, Any]] = []
    pending_meta: List[str] = []
    seen_first_channel = False

    for raw_line in (m3u_text or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue

        if not seen_first_channel and line.startswith("#") and not line.upper().startswith("#EXTINF"):
            header_lines.append(line)
            continue

        if line.startswith("#"):
            seen_first_channel = True
            pending_meta.append(line)
            continue

        seen_first_channel = True
        entries.append({
            "meta": list(pending_meta),
            "url": line,
        })
        pending_meta.clear()

    if not header_lines or not header_lines[0].upper().startswith("#EXTM3U"):
        header_lines.insert(0, "#EXTM3U")

    return header_lines, entries


def render_m3u_entries(header_lines: List[str], entries: List[Dict[str, Any]]) -> str:
    out: List[str] = list(header_lines) if header_lines else ["#EXTM3U"]
    if not out[0].upper().startswith("#EXTM3U"):
        out.insert(0, "#EXTM3U")
    for item in entries:
        for meta_line in item.get("meta", []):
            out.append(meta_line)
        out.append(item["url"])
    return "\n".join(out) + "\n"


def validate_playlist_text(
    text: str,
    original_count: Optional[int] = None,
    min_keep_ratio: float = MIN_KEEP_RATIO,
    min_entries: int = MIN_VALID_STREAMS,
) -> Tuple[bool, str]:
    if not text or not isinstance(text, str):
        return False, "empty_playlist"
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if not lines or not lines[0].upper().startswith("#EXTM3U"):
        return False, "missing_extm3u_header"

    urls = [ln for ln in lines if ln.startswith(("http://", "https://"))]
    if len(urls) < max(1, int(min_entries)):
        return False, f"too_few_streams({len(urls)}<{min_entries})"

    if original_count is not None and original_count > 0 and min_keep_ratio > 0.0:
        ratio = len(urls) / float(original_count)
        if ratio < float(min_keep_ratio):
            return False, f"keep_ratio_too_low({ratio:.3f}<{min_keep_ratio:.3f})"

    return True, "ok"


# ----------------------- Snapshot & Backup Lifecycle ---------------------

def rotate_snapshots(snapshot_dir: Path, stem: str, max_keep: int = MAX_SNAPSHOTS) -> None:
    if not snapshot_dir.exists():
        return
    snaps = sorted(
        snapshot_dir.glob(f"{stem}.pre_prune_*.m3u"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for old_snap in snaps[max_keep:]:
        try:
            old_snap.unlink()
        except Exception:
            pass


def take_pre_prune_snapshot(
    source_m3u: Path,
    snapshot_dir: Path,
    backup_m3u: Path,
) -> Tuple[Optional[Path], str]:
    """
    Captures an immutable pre-prune snapshot of the original playlist before pruning.
    Only initializes backup_m3u if no prior last-good backup exists yet.
    """
    if not source_m3u.exists():
        return None, ""

    original_text = source_m3u.read_text(encoding="utf-8", errors="ignore")
    ok, _ = validate_playlist_text(original_text, min_entries=1)
    if not ok:
        return None, original_text

    if not backup_m3u.exists():
        atomic_write_text(backup_m3u, original_text)

    snapshot_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    snap_path = snapshot_dir / f"{source_m3u.stem}.pre_prune_{stamp}.m3u"
    atomic_write_text(snap_path, original_text)
    rotate_snapshots(snapshot_dir, source_m3u.stem, MAX_SNAPSHOTS)
    return snap_path, original_text


# --------------------------------- Main ----------------------------------

def prune_playlist(
    input_m3u: Path = INPUT_M3U,
    output_m3u: Path = OUTPUT_M3U,
    backup_m3u: Path = BACKUP_M3U,
    snapshot_dir: Path = SNAPSHOT_DIR,
    min_keep_ratio: float = MIN_KEEP_RATIO,
) -> int:
    if not input_m3u.exists():
        log(f"[Pruner] Input playlist not found: {input_m3u}")
        if backup_m3u.exists() and not output_m3u.exists():
            atomic_copy_file(backup_m3u, output_m3u)
            log(f"[Pruner] Restored {output_m3u} from {backup_m3u}.")
        return 1

    # Step 1: Isolate pre-prune snapshot before touching any output/backup
    snapshot_path, original_text = take_pre_prune_snapshot(
        source_m3u=input_m3u,
        snapshot_dir=snapshot_dir,
        backup_m3u=backup_m3u,
    )
    if snapshot_path:
        log(f"[Pruner] Pre-prune snapshot saved: {snapshot_path}")

    header_lines, entries = parse_m3u_entries(original_text)
    total_entries = len(entries)
    if total_entries == 0:
        log("[Pruner] Input playlist has 0 streams; aborting prune and keeping existing files.")
        return 1

    # Step 2: Concurrent protocol-aware stream verification
    guard = RuntimeGuardState()
    unique_urls = list(dict.fromkeys(e["url"] for e in entries))
    probe_results: Dict[str, Dict[str, Any]] = {}

    log(f"[Pruner V3.0] Verifying {len(unique_urls)} unique streams across {total_entries} entries...")
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        future_map = {
            pool.submit(check_single_stream, u, guard, STREAM_TIMEOUT): u
            for u in unique_urls
        }
        for fut in as_completed(future_map):
            u = future_map[fut]
            try:
                probe_results[u] = fut.result()
            except Exception as exc:
                probe_results[u] = {
                    "alive": False,
                    "keep": True,
                    "reason": f"probe_exception:{type(exc).__name__}",
                    "status": 0,
                }

    # Step 3: Network Failure Guard
    net_fail_ratio = guard.network_failure_ratio()
    if net_fail_ratio >= NETWORK_FAIL_ABORT_RATIO:
        log(
            f"[Pruner] ABORTED by Network Failure Guard "
            f"(network error ratio {net_fail_ratio:.2%} >= {NETWORK_FAIL_ABORT_RATIO:.2%}). "
            f"Preserving existing playlist and backup."
        )
        return 0

    kept_entries: List[Dict[str, Any]] = []
    removed_reasons: Dict[str, int] = defaultdict(int)
    guarded_kept = 0

    for item in entries:
        res = probe_results.get(item["url"], {"alive": False, "keep": True, "reason": "unchecked"})
        if res.get("alive"):
            kept_entries.append(item)
        elif res.get("keep"):
            kept_entries.append(item)
            guarded_kept += 1
        else:
            removed_reasons[str(res.get("reason") or "dead")] += 1

    pruned_text = render_m3u_entries(header_lines, kept_entries)

    # Step 4: Validate pruned output independently before writing or promoting backup
    is_valid, val_reason = validate_playlist_text(
        text=pruned_text,
        original_count=total_entries,
        min_keep_ratio=min_keep_ratio,
        min_entries=MIN_VALID_STREAMS,
    )
    if not is_valid:
        log(
            f"[Pruner] Validation failed ({val_reason}) | Kept {len(kept_entries)}/{total_entries}. "
            f"Aborting overwrite; preserving existing output & backup."
        )
        if not output_m3u.exists() and backup_m3u.exists():
            atomic_copy_file(backup_m3u, output_m3u)
        return 0

    # Step 5: Atomically write validated output, re-verify on disk, then promote last-good backup
    atomic_write_text(output_m3u, pruned_text)
    disk_ok, disk_reason = validate_playlist_text(
        text=output_m3u.read_text(encoding="utf-8", errors="ignore"),
        original_count=total_entries,
        min_keep_ratio=min_keep_ratio,
        min_entries=MIN_VALID_STREAMS,
    )
    if not disk_ok:
        log(f"[Pruner] Post-write check failed ({disk_reason}); restoring from {backup_m3u}.")
        if backup_m3u.exists():
            atomic_copy_file(backup_m3u, output_m3u)
        return 1

    atomic_copy_file(output_m3u, backup_m3u)

    removed_total = total_entries - len(kept_entries)
    log(
        f"[Pruner V3.0] Done | Kept: {len(kept_entries)}/{total_entries} "
        f"(Guarded: {guarded_kept}) | Removed: {removed_total} "
        f"| Reasons: {dict(removed_reasons)} | Backup updated: {backup_m3u}"
    )
    return 0


def main() -> int:
    return prune_playlist()


if __name__ == "__main__":
    raise SystemExit(main())
