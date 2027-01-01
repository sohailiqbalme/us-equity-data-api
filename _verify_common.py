"""Shared safety helpers for the operator verify scripts.

These scripts send the real DATA_API_KEY, so they must never send it to an
arbitrary host: the base URL must be https, or plain http on loopback only,
and server-supplied receipt/ref URLs are followed only when they stay on the
same origin under /v1/. Keys come from the environment only.
"""

import ipaddress
import os
from urllib.parse import quote, urlsplit

DEFAULT_BASE_URL = "http://127.0.0.1:8090"
MIN_KEY_LENGTH = 32


def _is_loopback(hostname):
    if hostname == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return False


def validate_base_url(url):
    """Return the normalized base URL, or raise ValueError if unsafe."""
    if not url or any(ch.isspace() for ch in url):
        raise ValueError("DATA_BASE_URL is empty or contains whitespace")
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"DATA_BASE_URL must be an http(s) URL: {url!r}")
    if parts.username or parts.password:
        raise ValueError("DATA_BASE_URL must not contain credentials")
    if parts.query or parts.fragment:
        raise ValueError("DATA_BASE_URL must not contain a query or fragment")
    if parts.scheme == "http" and not _is_loopback(parts.hostname):
        raise ValueError(
            "refusing to send DATA_API_KEY over plain http to a non-loopback "
            f"host ({parts.hostname}); use https or a loopback address"
        )
    return url.rstrip("/")


def base_url_from_env():
    return validate_base_url(os.getenv("DATA_BASE_URL", DEFAULT_BASE_URL))


def api_key_from_env():
    key = os.environ.get("DATA_API_KEY", "")
    if len(key) < MIN_KEY_LENGTH:
        raise ValueError(
            f"DATA_API_KEY must be set in the environment and at least "
            f"{MIN_KEY_LENGTH} characters (generate one with: "
            'python3 -c "import secrets; print(secrets.token_hex(32))")'
        )
    return key


def safe_ref_url(ref, base_url):
    """Validate a server-supplied receipt/ref URL before an authenticated GET.

    Accepts a relative path under /v1/, or an absolute URL on exactly the
    same origin as base_url with a path under /v1/. Returns a relative path
    (with query) safe to pass to an httpx client bound to base_url.
    """
    if not isinstance(ref, str) or not ref or any(ch.isspace() for ch in ref):
        raise ValueError(f"unsafe server-supplied ref: {ref!r}")
    if "\\" in ref:
        raise ValueError(f"unsafe server-supplied ref: {ref!r}")
    path = urlsplit(ref).path
    if any(segment in (".", "..") for segment in path.split("/")):
        raise ValueError(f"server-supplied ref with dot segments: {ref!r}")
    if ref.startswith("/"):
        if ref.startswith("//") or not ref.startswith("/v1/"):
            raise ValueError(f"server-supplied ref outside /v1/: {ref!r}")
        return ref
    parts = urlsplit(ref)
    base = urlsplit(base_url)
    if (
        parts.scheme != base.scheme
        or parts.hostname != base.hostname
        or (parts.port or (443 if parts.scheme == "https" else 80))
        != (base.port or (443 if base.scheme == "https" else 80))
        or parts.username
        or parts.password
        or not parts.path.startswith("/v1/")
    ):
        raise ValueError(f"server-supplied ref is not same-origin /v1/: {ref!r}")
    return parts.path + ("?" + parts.query if parts.query else "")


def quote_segment(value):
    """URL-encode one path segment (e.g. a symbol) with nothing left safe."""
    return quote(str(value), safe="")
