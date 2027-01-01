"""Backend-only example adapter. Preserve the full evidence envelope.

Import path (flat package, run from the repository root or with it on
sys.path): ``from client import DataClient``. Construct directly with
``DataClient(base_url, api_key=...)`` or from the environment with
``DataClient.from_env()`` (DATA_API_KEY, DATA_BASE_URL, DATA_HOST,
DATA_PORT; see from_env).

The bearer key is only ever sent to an https base URL, or to plain http
on a loopback host for local development. Request paths must stay
relative to /v1/ so a server-supplied value cannot redirect the key to
another origin.

Provider pinning: market reads require the caller to pin a provider
explicitly; there is no default and "combined" is only read when the
caller asks for it by name (or via the combined() helper, whose name
is the explicit opt-in). Incomplete partitions are rejected by the
server by default; include_incomplete=True opts into flagged rows.
Responses carry usage_scope (academic by default; research/internal
allowed), display_rights and valuation_eligible=false: no live,
valuation, display or redistribution use is granted.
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
# "twelvedata" is pinnable here ahead of the server-side provider
# registration (provenance.PROVIDERS); until that lands the server
# rejects it, which fails closed rather than silently substituting
# another provider.
PROVIDERS = ("archive", "massive", "apple", "dolt", "twelvedata", "combined")
USAGE_SCOPES_ALLOWED = ("academic", "research", "internal")


def _check_provider(provider):
    if provider not in PROVIDERS:
        raise ValueError(
            "provider must be pinned explicitly to one of: "
            + ", ".join(PROVIDERS)
        )
    return provider


def _check_cik(cik):
    if isinstance(cik, bool) or not str(cik).isdigit() or int(cik) == 0:
        raise ValueError("cik must be a positive integer")
    if len(str(cik)) > 10:
        raise ValueError("cik must be at most 10 digits")
    return str(cik).zfill(10)


def _params(**values):
    """Drop unset params; booleans only sent when true (server default)."""
    return {
        k: ("true" if v is True else v)
        for k, v in values.items()
        if v is not None and v is not False
    }


def _check_ticker(ticker):
    if (
        not isinstance(ticker, str)
        or ticker in (".", "..")
        or not _TICKER.fullmatch(ticker)
        or not any(ch.isalnum() for ch in ticker)
    ):
        raise ValueError("ticker")
    return ticker


def _config_module():
    import sys
    if "us_equity_data_api.config" in sys.modules:
        return sys.modules["us_equity_data_api.config"]
    try:
        from us_equity_data_api import config
    except ImportError:
        return None
    return config


def _load_config_env():
    """Load .env-style config into os.environ when config.py exists.

    Integration point: the config/entry slice owns config.py
    (load_dotenv / data_base_url). This client only probes for it
    defensively -- if the module is absent (older checkout) the
    process environment is used as-is; if it is present, the first
    available loader among load_env / load / load_dotenv /
    ensure_loaded is called with no arguments before any variable
    is read. A loader that raises propagates (fail closed) instead
    of silently reading a half-loaded environment.
    """
    config = _config_module()
    if config is None:
        return
    for name in ("load_env", "load", "load_dotenv", "ensure_loaded"):
        loader = getattr(config, name, None)
        if callable(loader):
            loader()
            return


class DataClient:
    def __init__(self, base_url="http://127.0.0.1:8090", api_key=None):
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
        if api_key is not None and (
            not isinstance(api_key, str) or not api_key.strip()
        ):
            # Name only: never echo a supplied key value in an error.
            raise ValueError("api_key must be a non-empty string")
        self._api_key = api_key.strip() if isinstance(api_key, str) else None

    @classmethod
    def from_env(cls, base_url=None, api_key=None, host=None, port=None,
                 env=None):
        """Build a client from the environment; arguments override it.

        Reads (after the optional config load, see _load_config_env):
        DATA_API_KEY (required -- a missing/blank value raises a
        name-only error), DATA_BASE_URL (wins over host/port), else
        DATA_HOST (default 127.0.0.1) and DATA_PORT (default 8090).
        ``env`` is a mapping for tests and replaces os.environ (the
        config load is skipped then, so tests stay hermetic).

        DATA_HOST is the server's bind host in serve.py/compose, so a
        bind-all value (0.0.0.0 / ::) is mapped to loopback for
        connecting. The constructor's transport rules still apply to
        the result: https anywhere, plain http only on loopback, so
        DATA_BASE_URL=http://<non-loopback> is refused, key unsent.
        """
        if env is None:
            _load_config_env()
            env = os.environ
        key = api_key if api_key is not None else env.get("DATA_API_KEY")
        if not isinstance(key, str) or not key.strip():
            raise ValueError(
                "DATA_API_KEY is not set; set it in the environment "
                "(or pass api_key=) before using DataClient.from_env()"
            )
        url = base_url if base_url is not None else env.get("DATA_BASE_URL")
        if (
            (url is None or (isinstance(url, str) and not url.strip()))
            and host is None
            and port is None
        ):
            # No explicit override: config.data_base_url is the
            # single source of truth for host/port/TLS derivation
            # when config.py is present; fall through to the local
            # derivation (same rules, minus TLS) when it is not.
            config = _config_module()
            derive = getattr(config, "data_base_url", None)
            if callable(derive):
                url = derive(env)
        if url is None or (isinstance(url, str) and not url.strip()):
            raw_host = host if host is not None else env.get("DATA_HOST")
            raw_host = str(raw_host).strip() if raw_host else "127.0.0.1"
            if raw_host in ("0.0.0.0", "::", "[::]"):
                raw_host = "127.0.0.1"
            raw_port = port if port is not None else env.get("DATA_PORT")
            if raw_port is None or (
                isinstance(raw_port, str) and not raw_port.strip()
            ):
                raw_port = 8090
            try:
                port_number = int(str(raw_port).strip())
            except ValueError:
                raise ValueError(
                    "DATA_PORT must be an integer port number"
                ) from None
            if not 1 <= port_number <= 65535:
                raise ValueError("DATA_PORT must be between 1 and 65535")
            bracketed = (
                raw_host
                if raw_host.startswith("[")
                else f"[{raw_host}]" if ":" in raw_host else raw_host
            )
            url = f"http://{bracketed}:{port_number}"
        return cls(url, api_key=key)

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
        # Constructor/from_env key wins; otherwise the historical
        # behaviour of reading DATA_API_KEY at request time.
        key = self._api_key or os.getenv("DATA_API_KEY")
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

    def company_filings(self, cik, form=None, limit=50, offset=0):
        """Normalized filings by CIK (stable identity, unlike ticker)."""
        return self.request(
            "companies/" + _check_cik(cik) + "/filings",
            **_params(form=form, limit=limit, offset=offset),
        )

    def market(self, ticker, provider, kind="prices", start=None, end=None,
               limit=200, offset=0, include_incomplete=False):
        """One page of market rows for a pinned provider (required).

        provider="combined" is an explicit merge; the response lists
        providers_included and each row keeps its own provider.
        Incomplete partitions raise (server 409) unless
        include_incomplete=True, which returns flagged rows.
        """
        _check_ticker(ticker)
        _check_provider(provider)
        if kind not in ("prices", "actions"):
            raise ValueError("kind must be prices or actions")
        page = self.request(
            f"stocks/{ticker}/market/{kind}",
            **_params(
                provider=provider,
                include_incomplete=include_incomplete,
                start=start,
                end=end,
                limit=limit,
                offset=offset,
            ),
        )
        if isinstance(page, dict):
            if page.get("provider") != provider:
                raise RuntimeError("provider echo mismatch")
            if page.get("complete") is False and not include_incomplete:
                raise RuntimeError(
                    "incomplete partitions served without opt-in"
                )
        return page

    def market_bars(self, ticker, provider, start=None, end=None,
                    include_incomplete=False):
        """Yield every price page for a pinned provider (required)."""
        offset = 0
        total = None
        for _page_number in range(MAX_PAGES):
            page = self.market(
                ticker,
                provider,
                kind="prices",
                start=start,
                end=end,
                limit=1000,
                offset=offset,
                include_incomplete=include_incomplete,
            )
            if not isinstance(page, dict) or not isinstance(
                page.get("data"), list
            ):
                raise RuntimeError("malformed page")
            if total is None:
                total = page.get("total")
            elif page.get("total") != total:
                raise RuntimeError("snapshot changed, retry")
            if not page["data"] and offset < (total or 0):
                raise RuntimeError("empty page before reported total")
            yield page
            offset += len(page["data"])
            if offset >= (total or 0):
                return
        raise RuntimeError("too many pages")

    def combined(self, ticker, kind, start, end, limit=100, offset=0,
                 include_incomplete=False):
        """Explicit combined comparison groups (combined by name)."""
        _check_ticker(ticker)
        if kind not in ("prices", "actions"):
            raise ValueError("kind must be prices or actions")
        return self.request(
            f"stocks/{ticker}/combined/{kind}",
            **_params(
                provider="combined",
                include_incomplete=include_incomplete,
                start=start,
                end=end,
                limit=limit,
                offset=offset,
            ),
        )

    def universe(self, session, provider, include_sources=False,
                 include_incomplete=False, limit=100, offset=0):
        """Session universe for a pinned provider (required)."""
        _check_provider(provider)
        return self.request(
            f"universe/{session}",
            **_params(
                provider=provider,
                include_sources=include_sources,
                include_incomplete=include_incomplete,
                limit=limit,
                offset=offset,
            ),
        )

    def bars(self, ticker):
        """Dataset-snapshot price pages (single stored snapshot).

        This is not a provider market read; use market()/market_bars()
        with an explicit pinned provider for provider data.
        """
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
