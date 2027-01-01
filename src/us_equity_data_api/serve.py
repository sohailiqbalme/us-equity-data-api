"""Serving entry point: uvicorn with a fail-closed bind policy.

The API speaks plain HTTP by default, so where it may bind is a
security decision, enforced here before the server starts:

  * Default bind is loopback only: DATA_HOST=127.0.0.1, DATA_PORT=8090.
    Plain HTTP on loopback is allowed (same-host consumer / proxy).
  * A non-loopback bind (0.0.0.0, ::, a LAN address, a hostname) is
    REFUSED unless one of these holds:
      - TLS is configured: DATA_TLS_CERT and DATA_TLS_KEY both point
        to readable, parseable, matching cert/key files, or
      - the operator explicitly acknowledges a TLS-terminating
        reverse proxy in front:
            DATA_REVERSE_PROXY_ACK=tls-terminating-reverse-proxy
        That acknowledgement means: a reverse proxy terminates TLS
        for remote clients, and this plain-HTTP port is NOT directly
        reachable from any untrusted network (for example a
        container port published on host loopback only, with the
        proxy on the host). Any other value does not count.
  * DATA_TLS_CERT without DATA_TLS_KEY (or the reverse), missing or
    unreadable files, and unparseable/mismatched cert+key are refused
    on any bind. A key file readable by group/other produces a
    warning (chmod 600 it); it is not silently accepted as fine.

On start, main() loads a .env file via config.load_dotenv (./.env,
then the package directory's .env; real environment variables win).
CLI flags override the environment: --host, --port, --tls-cert,
--tls-key, --reverse-proxy-ack (takes the same exact value),
--log-level. ``python serve.py --check-config`` validates and prints
the resolved configuration without starting the server.
``python serve.py --healthcheck`` probes GET /healthz on the
configured port (HTTPS when TLS is configured, loopback probe host)
and exits 0 only on HTTP 200; container healthchecks use it so they
keep working in both plain and TLS modes.

Configuration validation (validate_config) is pure and unit-testable:
it never binds a socket or starts uvicorn.
"""

import argparse
import ipaddress
import os
import ssl
import stat
import sys
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8090
REVERSE_PROXY_ACK_VALUE = "tls-terminating-reverse-proxy"
LOOPBACK_NAMES = {"localhost"}


class ServeConfigError(Exception):
    """Invalid/refused serving configuration; exit code 2."""


@dataclass
class ServeConfig:
    host: str
    port: int
    tls_cert: str | None = None
    tls_key: str | None = None
    reverse_proxy_ack: bool = False
    log_level: str = "info"
    warnings: list = field(default_factory=list)

    @property
    def tls(self):
        return bool(self.tls_cert and self.tls_key)

    @property
    def loopback(self):
        return is_loopback_host(self.host)


def is_loopback_host(host):
    """True only for literal loopback IPs and the name 'localhost'.

    Hostnames are never resolved here: a name that happens to resolve
    to loopback today is still treated as non-loopback, so the TLS /
    acknowledgement requirement cannot be bypassed by DNS.
    """
    text = str(host).strip().lower().strip("[]")
    if text in LOOPBACK_NAMES or text.endswith(".localhost"):
        return True
    try:
        return ipaddress.ip_address(text).is_loopback
    except ValueError:
        return False


def _validate_tls_files(cert, key, warnings):
    for label, raw in (("DATA_TLS_CERT", cert), ("DATA_TLS_KEY", key)):
        path = Path(raw)
        if not path.is_file():
            raise ServeConfigError(f"{label} file does not exist: {raw}")
        if not os.access(path, os.R_OK):
            raise ServeConfigError(f"{label} file is not readable: {raw}")
        if path.stat().st_size == 0:
            raise ServeConfigError(f"{label} file is empty: {raw}")
    key_mode = stat.S_IMODE(Path(key).stat().st_mode)
    if key_mode & 0o077:
        warnings.append(
            f"TLS key {key} has permissions {key_mode:04o}; "
            "restrict it to the service user (chmod 600)"
        )
    # Parse and pair-check now so a bad cert fails at startup with a
    # clear message instead of inside uvicorn's socket setup.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    try:
        context.load_cert_chain(certfile=cert, keyfile=key)
    except (ssl.SSLError, OSError, ValueError) as exc:
        raise ServeConfigError(
            f"TLS cert/key cannot be loaded (unparseable or mismatched pair): {exc}"
        ) from exc


def validate_config(host=None, port=None, tls_cert=None, tls_key=None,
                    reverse_proxy_ack=None, log_level=None, env=None):
    """Resolve CLI-over-env configuration and enforce the bind policy.

    Every argument left as None falls back to its environment
    variable (DATA_HOST, DATA_PORT, DATA_TLS_CERT, DATA_TLS_KEY,
    DATA_REVERSE_PROXY_ACK, DATA_LOG_LEVEL) and then to the default.
    Returns a ServeConfig (with .warnings); raises ServeConfigError
    for anything refused. Starts nothing.
    """
    env = os.environ if env is None else env

    def pick(value, name, default=None):
        if value is not None and str(value) != "":
            return value
        raw = env.get(name)
        if raw is not None and str(raw).strip() != "":
            return str(raw).strip()
        return default

    host = str(pick(host, "DATA_HOST", DEFAULT_HOST)).strip()
    if not host or any(c.isspace() for c in host):
        raise ServeConfigError(f"invalid host: {host!r}")

    raw_port = pick(port, "DATA_PORT", DEFAULT_PORT)
    try:
        port = int(raw_port)
    except (TypeError, ValueError) as exc:
        raise ServeConfigError(f"DATA_PORT/--port must be an integer: {raw_port!r}") from exc
    if not 1 <= port <= 65535:
        raise ServeConfigError(f"port out of range 1-65535: {port}")

    cert = pick(tls_cert, "DATA_TLS_CERT")
    key = pick(tls_key, "DATA_TLS_KEY")
    if bool(cert) != bool(key):
        raise ServeConfigError(
            "DATA_TLS_CERT and DATA_TLS_KEY must be set together "
            f"(got cert={'set' if cert else 'unset'}, key={'set' if key else 'unset'})"
        )

    ack_raw = pick(reverse_proxy_ack, "DATA_REVERSE_PROXY_ACK")
    ack = ack_raw == REVERSE_PROXY_ACK_VALUE
    if ack_raw is not None and not ack:
        raise ServeConfigError(
            "DATA_REVERSE_PROXY_ACK is set but is not the documented "
            f"acknowledgement value {REVERSE_PROXY_ACK_VALUE!r}; refusing "
            "to guess. Set it to that exact value only when a "
            "TLS-terminating reverse proxy fronts this plain-HTTP port "
            "and the port is not directly reachable from untrusted networks."
        )

    warnings = []
    if cert and key:
        _validate_tls_files(str(cert), str(key), warnings)
        if ack:
            warnings.append(
                "both TLS and DATA_REVERSE_PROXY_ACK are set; TLS wins "
                "and the acknowledgement is ignored"
            )
            ack = False

    config = ServeConfig(
        host=host,
        port=port,
        tls_cert=str(cert) if cert else None,
        tls_key=str(key) if key else None,
        reverse_proxy_ack=ack,
        log_level=str(pick(log_level, "DATA_LOG_LEVEL", "info")).strip().lower(),
        warnings=warnings,
    )

    if not config.loopback and not config.tls and not config.reverse_proxy_ack:
        raise ServeConfigError(
            f"refusing non-loopback plain-HTTP bind {host}:{port}. "
            "Either bind loopback (DATA_HOST=127.0.0.1, the default), "
            "configure TLS (DATA_TLS_CERT + DATA_TLS_KEY), or -- only "
            "when a TLS-terminating reverse proxy fronts this port and "
            "the port is not directly reachable from untrusted "
            f"networks -- set DATA_REVERSE_PROXY_ACK={REVERSE_PROXY_ACK_VALUE}."
        )
    if not config.loopback and config.reverse_proxy_ack:
        config.warnings.append(
            f"plain HTTP on non-loopback {host}:{port} under reverse-proxy "
            "acknowledgement: the proxy must terminate TLS and this port "
            "must not be directly reachable from untrusted networks"
        )
    return config


def serve_posture(config):
    """Machine-readable bind/TLS posture for ops checks and docs.

    Pure summary of an already-validated ServeConfig; in particular
    ``remote_plain_http_allowed`` is always False -- validate_config
    refuses that combination before a config can exist.
    """
    return {
        "host": config.host,
        "port": config.port,
        "loopback": config.loopback,
        "tls": config.tls,
        "reverse_proxy_ack": config.reverse_proxy_ack,
        "scheme": "https" if config.tls else "http",
        "remote_plain_http_allowed": False,
        "warnings": list(config.warnings),
    }


def uvicorn_kwargs(config):
    """Keyword arguments for uvicorn.run('us_equity_data_api.api.routes:app', **kwargs)."""
    kwargs = {"host": config.host, "port": config.port, "log_level": config.log_level}
    if config.tls:
        kwargs["ssl_certfile"] = config.tls_cert
        kwargs["ssl_keyfile"] = config.tls_key
    return kwargs


def healthcheck_url(config):
    """Loopback probe URL for /healthz under this configuration.

    Wildcard/loopback binds are probed via 127.0.0.1; a specific
    non-loopback bind address is probed directly (it may not answer
    on loopback). Scheme follows the TLS configuration.
    """
    host = config.host.strip("[]")
    try:
        address = ipaddress.ip_address(host)
        probe = "127.0.0.1" if (address.is_unspecified or address.is_loopback) else host
        if address.version == 6 and probe == host:
            probe = f"[{host}]"
    except ValueError:
        probe = "127.0.0.1" if is_loopback_host(host) else host
    scheme = "https" if config.tls else "http"
    return f"{scheme}://{probe}:{config.port}/healthz"


def run_healthcheck(config, opener=None):
    """GET /healthz; 0 only on HTTP 200, 1 otherwise.

    For HTTPS the certificate is not verified: this is a loopback
    liveness probe (the equivalent of curl -k on 127.0.0.1), not a
    trust decision about a remote server.
    """
    url = healthcheck_url(config)
    context = None
    if url.startswith("https://"):
        context = ssl._create_unverified_context()  # noqa: S323 - loopback probe
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(url, timeout=5, context=context) as response:
            return 0 if response.status == 200 else 1
    except Exception:  # noqa: BLE001 - any probe failure is "unhealthy"
        return 1


def build_parser():
    parser = argparse.ArgumentParser(
        description="Serve the API (uvicorn) with a fail-closed bind policy.",
        epilog=(
            "Environment: DATA_HOST (default 127.0.0.1), DATA_PORT "
            "(default 8090), DATA_TLS_CERT, DATA_TLS_KEY, "
            f"DATA_REVERSE_PROXY_ACK (exact value {REVERSE_PROXY_ACK_VALUE!r} "
            "acknowledges a TLS-terminating reverse proxy in front of a "
            "plain-HTTP non-loopback bind), DATA_LOG_LEVEL. "
            "Non-loopback plain HTTP without TLS or that acknowledgement "
            "is refused."
        ),
    )
    parser.add_argument("--host", help="bind host (default $DATA_HOST or 127.0.0.1)")
    parser.add_argument("--port", type=int, help="bind port (default $DATA_PORT or 8090)")
    parser.add_argument("--tls-cert", help="TLS certificate file (default $DATA_TLS_CERT)")
    parser.add_argument("--tls-key", help="TLS private key file (default $DATA_TLS_KEY)")
    parser.add_argument("--reverse-proxy-ack",
                        help=f"must be exactly {REVERSE_PROXY_ACK_VALUE!r} "
                             "(default $DATA_REVERSE_PROXY_ACK)")
    parser.add_argument("--log-level", help="uvicorn log level (default $DATA_LOG_LEVEL or info)")
    parser.add_argument("--check-config", action="store_true",
                        help="validate configuration, print it, and exit without serving")
    parser.add_argument("--healthcheck", action="store_true",
                        help="probe /healthz for the configured port/scheme and exit")
    return parser


def main(argv=None, env=None):
    if env is None:
        # Central .env load (config.py): ./.env, then package-dir
        # .env; real environment variables override file values. An
        # explicitly passed env (tests) is used exactly as given.
        try:
            # sec.load_env wraps config.load_dotenv and also
            # re-resolves the DB path if sec was already imported.
            from us_equity_data_api.collectors.sec import load_env

            load_env()
        except ImportError:
            pass
    args = build_parser().parse_args(argv)
    try:
        config = validate_config(
            host=args.host,
            port=args.port,
            tls_cert=args.tls_cert,
            tls_key=args.tls_key,
            reverse_proxy_ack=args.reverse_proxy_ack,
            log_level=args.log_level,
            env=env,
        )
    except ServeConfigError as exc:
        # A healthcheck against a misconfigured service is simply
        # unhealthy; still print why for the operator.
        print(f"error: {exc}", file=sys.stderr)
        return 1 if args.healthcheck else 2
    for warning in config.warnings:
        print(f"warning: {warning}", file=sys.stderr)
    if args.healthcheck:
        return run_healthcheck(config)
    scheme = "https" if config.tls else "http"
    mode = (
        "TLS" if config.tls
        else "plain HTTP, reverse-proxy acknowledged" if config.reverse_proxy_ack
        else "plain HTTP, loopback"
    )
    print(f"serving us_equity_data_api.api.routes:app on {scheme}://{config.host}:{config.port} ({mode})",
          file=sys.stderr)
    if args.check_config:
        return 0
    import uvicorn  # deferred: config validation needs no server deps

    uvicorn.run("us_equity_data_api.api.routes:app", **uvicorn_kwargs(config))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
