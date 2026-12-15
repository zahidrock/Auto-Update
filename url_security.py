import ipaddress
import socket
import ssl
import http.client
import urllib.parse
from typing import Dict, Tuple, Optional, Any, List

__all__ = [
    "UnsafeURLError",
    "validate_url",
    "safe_http_request",
]


class UnsafeURLError(ValueError):
    """Raised when a URL violates SSRF security policies (non-http(s) scheme, private/reserved IP, etc.)."""
    pass
def _is_global_ip(ip_obj):
    if not isinstance(ip_obj, (ipaddress.IPv4Address, ipaddress.IPv6Address)):
        return False
    return (
        bool(ip_obj.is_global)
        and not ip_obj.is_private
        and not ip_obj.is_loopback
        and not ip_obj.is_link_local
def validate_url(url):
    if not url or not isinstance(url, str):
        raise UnsafeURLError("Empty or invalid URL")
    raw = url.strip()
    if not raw:
        raise UnsafeURLError("Empty or invalid URL")
    parsed = urllib.parse.urlparse(raw)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise UnsafeURLError(f"Unsafe URL scheme: {scheme!r}. Only http and https are allowed.")
    hostname = parsed.hostname
    if not hostname:
        raise UnsafeURLError(f"URL missing hostname: {raw}")
    hostname_clean = hostname.strip().lower().rstrip(".")
    if not hostname_clean or hostname_clean in ("localhost", "localhost.localdomain"):
        raise UnsafeURLError(f"Blocked local/internal hostname: {hostname}")
    if hostname_clean.endswith((".local", ".internal", ".lan")):
        raise UnsafeURLError(f"Blocked local hostname suffix: {hostname_clean}")
    ip_prefix = hostname_clean.split("%", 1)[0]
    try:
        ip_literal = ipaddress.ip_address(ip_prefix)
        if not _is_global_ip(ip_literal):
            raise UnsafeURLError(f"Blocked private/reserved/loopback IP literal: {hostname_clean} ({ip_literal})")
        resolved_ips = [str(ip_literal)]
    except ValueError:
        try:
            infos = socket.getaddrinfo(hostname_clean, None, proto=socket.IPPROTO_TCP)
        except Exception as exc:
            raise UnsafeURLError(f"DNS resolution failed for {hostname_clean}: {exc}") from exc
        resolved_ips = sorted(
            list({info[4][0].split("%", 1)[0] for info in infos if info and info[4]})
        )
        if not resolved_ips:
            raise UnsafeURLError(f"No IP addresses resolved for hostname {hostname_clean}")
        for ip_str in resolved_ips:
            try:
                ip_obj = ipaddress.ip_address(ip_str)
            except ValueError:
                raise UnsafeURLError(f"Invalid resolved IP address {ip_str} for {hostname_clean}")
            if not _is_global_ip(ip_obj):
                raise UnsafeURLError(f"Resolved IP {ip_str} for hostname {hostname_clean} is private/reserved/loopback (SSRF block)")
    port = parsed.port
    if port is None:
        port = 443 if scheme == "https" else 80
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    return scheme, hostname_clean, port, path, resolved_ips
        and not ip_obj.is_multicast
        and not ip_obj.is_reserved
        and not ip_obj.is_unspecified
    )
# url_security.py
# Centralized URL security and SSRF protection module
from __future__ import annotations