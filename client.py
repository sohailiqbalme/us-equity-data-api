"""Backend-only example adapter. Preserve the full evidence envelope.

The bearer key is only ever sent to an https base URL, or to plain http
on a loopback host for local development. Request paths must stay
relative to /v1/ so a server-supplied value cannot redirect the key to
another origin.
"""

import json
import os
import re
from urllib.parse import unquote, urlparse

import httpx

MAX_RESPONSE_BYTES = 64 * 1024 * 1024
MAX_PAGES = 10000
_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
_TICKER = re.compile(r"[A-Za-z0-9.-]{1,24}")


def _check_ticker(ticker):
    if (
        not isinstance(ticker, str)
        or ticker in (".", "..")
        or not _TICKER.fullmatch(ticker)
        or not any(ch.isalnum() for ch in ticker)
    ):
        raise ValueError("ticker")
    return ticker


class DataClient:
    def __init__(self, base_url="http://127.0.0.1:8090"):
        if not isinstance(base_url, str) or not base_url.strip():
            raise ValueError("base_url")
        parsed = urlparse(base_url.strip())
        try:
            # Accessing .port raises on an out-of-range/invalid port.
            parsed.port
        except ValueError as exc:
            raise ValueError("base_url port") from exc
        host = (parsed.hostname or "").lower()
        scheme = parsed.scheme.lower()
        if (
            not host
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or not (scheme == "https" or (scheme == "http" and host in _LOOPBACK_HOSTS))
        ):
            raise ValueError(
                "base_url must be https, or http on a loopback host "
                "(127.0.0.1, localhost, ::1)"
            )
        self.base_url = base_url.strip().rstrip("/")

    def request(self, path, **params):
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty relative path")
        decoded = unquote(path)
        if (
            path.startswith(("/", "\\"))
            or "://" in path
            or "\\" in path
            or "?" in path
            or "#" in path
            or ":" in path.split("/", 1)[0]
            or any(segment in (".", "..") for segment in decoded.split("/"))
        ):
            raise ValueError("path must be relative, without '..' or a scheme")
        key = os.getenv("DATA_API_KEY")
        headers = {"Authorization": "Bearer " + key} if key else {}
        body = bytearray()
        with httpx.stream(
            "GET",
            self.base_url + "/v1/" + path,
            params=params,
            headers=headers,
            timeout=20,
            trust_env=False,
            follow_redirects=False,
        ) as response:
            response.raise_for_status()
            content_type = response.headers.get("content-type", "").lower()
            media_type = content_type.split(";", 1)[0].strip()
            if media_type != "application/json" and not media_type.endswith("+json"):
                raise ValueError("response is not JSON")
            declared = response.headers.get("content-length")
            if declared is not None:
                try:
                    if int(declared) > MAX_RESPONSE_BYTES:
                        raise ValueError("response exceeds 64 MiB cap")
                except ValueError as exc:
                    if "64 MiB" in str(exc):
                        raise
                    raise ValueError("invalid content-length") from exc
            for chunk in response.iter_bytes():
                body.extend(chunk)
                if len(body) > MAX_RESPONSE_BYTES:
                    raise ValueError("response exceeds 64 MiB cap")
        return json.loads(bytes(body))

    def company_facts(self, ticker):
        return self.request("issuers/" + _check_ticker(ticker) + "/facts")

    def bars(self, ticker):
        _check_ticker(ticker)
        if ticker != ticker.upper():
            raise ValueError("ticker")
        offset = 0
        digest = None
        total = None
        for _page_number in range(MAX_PAGES):
            page = self.request("data/prices/" + ticker, limit=500, offset=offset)
            if not isinstance(page, dict):
                raise RuntimeError("malformed page")
            data = page.get("data")
            page_total = page.get("total")
            if (
                not isinstance(data, list)
                or not isinstance(page_total, int)
                or isinstance(page_total, bool)
                or page_total < 0
                or not isinstance(page.get("source_sha256"), str)
            ):
                raise RuntimeError("malformed page")
            if total is None:
                total = page_total
            elif page_total != total:
                raise RuntimeError("snapshot changed, retry")
            if digest and page["source_sha256"] != digest:
                raise RuntimeError("snapshot changed, retry")
            digest = page["source_sha256"]
            if offset + len(data) > total:
                raise RuntimeError("page exceeds reported total")
            if not data and offset < total:
                raise RuntimeError("empty page before reported total")
            yield page
            offset += len(data)
            if offset >= total:
                return
        raise RuntimeError("too many pages")
