"""Central configuration: .env loading and name-only validation.

Stdlib only -- no new dependency. Every entry point calls
:func:`load_dotenv` once at startup: serve/cli directly, and every
collector/entry module (``collectors.sec``/``feeds``/``market``/
``dolt``/``twelvedata``/``archive``/``gaps``/``issuer``/
``universe``/``previous_session``/``massive``, refresh, scheduler,
accuracy, storage.backup, verification.*) via
``collectors.sec.load_env()``, which also re-resolves the database
path. A direct ``python -m us_equity_data_api.collectors.feeds
funds US`` therefore picks up ``.env`` exactly like serve does.
Modules given an explicit ``env`` mapping (tests) use it as given
and do not load the file. Child processes inherit the loaded
environment.

Rules that matter for secrets:

  * Real environment variables always override ``.env`` file values.
  * Nothing here ever prompts, and no error message, return value, or
    status helper ever includes a configured *value* -- only variable
    NAMES and booleans. ``api_key()`` is the one deliberate exception:
    it returns the key to the caller that needs it, and its errors
    still name only ``DATA_API_KEY``.
  * A missing ``.env`` file is not an error; validation of required
    names is a separate, explicit step (:func:`validate_config`).

``DATA_DB_PATH`` is an alias for ``DATA_DB``: when only the alias is
set, :func:`load_dotenv` mirrors it into ``DATA_DB`` so existing
collectors (which read ``DATA_DB``) see it, and
:func:`data_db_path` honours either name.
"""

import os
import re
from pathlib import Path

__all__ = [
    "ConfigError",
    "parse_dotenv",
    "load_dotenv",
    "validate_config",
    "configured_providers",
    "api_key",
    "get_data_api_key",
    "data_db_path",
    "data_host",
    "data_port",
    "data_base_url",
    "get_settings",
    "DEFAULT_HOST",
    "DEFAULT_PORT",
    "DEFAULT_DB",
    "MIN_API_KEY_LENGTH",
]

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8090
DEFAULT_DB = "market.sqlite"
MIN_API_KEY_LENGTH = 32

_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PACKAGE_DIR = Path(__file__).resolve().parent

# Provider -> the variable whose presence (non-blank) means "configured".
_PROVIDER_VARS = {
    "sec": "DATA_USER_AGENT",
    "massive": "MASSIVE_API_KEY",
    "twelvedata": "TWELVE_DATA_API_KEY",
    "news": "NEWS_API_KEY",
}


class ConfigError(ValueError):
    """Missing/invalid configuration. Messages name variables only."""


def _parse_value(raw):
    raw = raw.strip()
    if len(raw) >= 2 and raw[0] == "'" and raw[-1] == "'":
        return raw[1:-1]  # single quotes: literal, no escapes
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        body = raw[1:-1]
        escapes = {"n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"', "$": "$"}
        return re.sub(
            r"\\(.)",
            lambda m: escapes.get(m.group(1), "\\" + m.group(1)),
            body,
        )
    # Unquoted: an inline comment starts at whitespace + '#'.
    match = re.search(r"\s#", raw)
    if match:
        raw = raw[: match.start()]
    return raw.strip()


def parse_dotenv(text):
    """Parse .env text into a dict. Pure; touches no environment.

    Supports ``KEY=VALUE``, ``export KEY=VALUE``, blank lines, ``#``
    comment lines, single/double-quoted values, and inline comments
    after unquoted values. Lines that are not assignments are ignored.
    Later assignments of the same name win within the file.
    """
    values = {}
    for line in str(text).lstrip("\ufeff").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("export "):
            stripped = stripped[len("export "):].lstrip()
        name, sep, raw = stripped.partition("=")
        name = name.strip()
        if not sep or not _KEY_RE.match(name):
            continue
        values[name] = _parse_value(raw)
    return values


def _candidate_paths(path):
    if path is not None:
        return [Path(path)]
    # ./.env first, then the package directory's .env.
    return [Path.cwd() / ".env", _PACKAGE_DIR.parents[1] / ".env",
            _PACKAGE_DIR / ".env"]


def load_dotenv(path=None, environ=None):
    """Load the first existing .env file into ``environ``.

    Search order when ``path`` is None: ``./.env`` then the package
    directory's ``.env``. Variables already present in the real
    environment are never overwritten. Returns the list of variable
    NAMES actually set from the file (never values); an empty list
    when no file exists. Never prompts.
    """
    environ = os.environ if environ is None else environ
    for candidate in _candidate_paths(path):
        try:
            text = candidate.read_text(encoding="utf-8")
        except OSError:
            continue
        loaded = []
        for name, value in parse_dotenv(text).items():
            if name not in environ:
                environ[name] = value
                loaded.append(name)
        # DATA_DB_PATH alias: mirror into the canonical DATA_DB so
        # existing code reading DATA_DB honours the alias.
        if "DATA_DB" not in environ and str(environ.get("DATA_DB_PATH") or "").strip():
            environ["DATA_DB"] = environ["DATA_DB_PATH"]
            if "DATA_DB" not in loaded:
                loaded.append("DATA_DB")
        return loaded
    # No file found: still honour a DATA_DB_PATH already in the env.
    if "DATA_DB" not in environ and str(environ.get("DATA_DB_PATH") or "").strip():
        environ["DATA_DB"] = environ["DATA_DB_PATH"]
        return ["DATA_DB"]
    return []


def _is_set(env, name):
    return bool(str(env.get(name) or "").strip())


def validate_config(required=(), env=None):
    """Raise one ConfigError listing every missing required NAME.

    A name counts as missing when absent or blank. The error lists
    names only -- never values. Returns True when all are present.
    """
    env = os.environ if env is None else env
    missing = [name for name in required if not _is_set(env, name)]
    if missing:
        raise ConfigError(
            "missing required configuration: "
            + ", ".join(missing)
            + " (set them in the environment or in a .env file; "
            "see .env.example)"
        )
    return True


def configured_providers(env=None):
    """{provider: bool} by presence of its credential variable.

    Booleans only -- credential values are never exposed. Note this
    is presence, not validity or authorization: e.g. Massive also
    needs MASSIVE_AUTHORIZED=yes before collection runs.
    """
    env = os.environ if env is None else env
    result = {provider: _is_set(env, var)
              for provider, var in _PROVIDER_VARS.items()}
    # The .env.example placeholder contact is not a real configuration.
    if "example.com" in str(env.get("DATA_USER_AGENT") or ""):
        result["sec"] = False
    return result


def api_key(env=None):
    """DATA_API_KEY, enforcing the >=32 character rule.

    Errors name the variable only, never the (short/missing) value.
    """
    env = os.environ if env is None else env
    value = str(env.get("DATA_API_KEY") or "")
    if not value.strip():
        raise ConfigError(
            "missing required configuration: DATA_API_KEY "
            "(set it in the environment or in a .env file; see .env.example)"
        )
    if len(value) < MIN_API_KEY_LENGTH:
        raise ConfigError(
            f"DATA_API_KEY must be at least {MIN_API_KEY_LENGTH} characters"
        )
    return value


# Descriptive alias for callers that prefer it.
get_data_api_key = api_key


def data_db_path(env=None):
    """Database path: DATA_DB, else its DATA_DB_PATH alias, else default."""
    env = os.environ if env is None else env
    raw = str(env.get("DATA_DB") or "").strip() or str(
        env.get("DATA_DB_PATH") or ""
    ).strip()
    return Path(raw or DEFAULT_DB).expanduser()


def data_host(env=None):
    env = os.environ if env is None else env
    return str(env.get("DATA_HOST") or "").strip() or DEFAULT_HOST


def data_port(env=None):
    env = os.environ if env is None else env
    raw = str(env.get("DATA_PORT") or "").strip()
    if not raw:
        return DEFAULT_PORT
    try:
        port = int(raw)
    except ValueError:
        raise ConfigError("DATA_PORT must be an integer 1..65535") from None
    if not 1 <= port <= 65535:
        raise ConfigError("DATA_PORT must be an integer 1..65535")
    return port


def data_base_url(env=None):
    """Client base URL: DATA_BASE_URL, else derived from host/port/TLS.

    A wildcard bind host (0.0.0.0 / ::) derives to loopback, since a
    client cannot connect to a wildcard address.
    """
    env = os.environ if env is None else env
    explicit = str(env.get("DATA_BASE_URL") or "").strip()
    if explicit:
        return explicit.rstrip("/")
    host = data_host(env)
    if host in ("0.0.0.0", "::", "[::]"):
        host = "127.0.0.1"
    elif ":" in host and not host.startswith("["):
        host = f"[{host}]"
    scheme = (
        "https"
        if _is_set(env, "DATA_TLS_CERT") and _is_set(env, "DATA_TLS_KEY")
        else "http"
    )
    return f"{scheme}://{host}:{data_port(env)}"


def get_settings(env=None):
    """Resolved settings safe to print/log: no secret values.

    The API key itself is deliberately absent; ``api_key_configured``
    and ``providers`` carry booleans only.
    """
    env = os.environ if env is None else env
    key = str(env.get("DATA_API_KEY") or "")
    return {
        "db_path": str(data_db_path(env)),
        "host": data_host(env),
        "port": data_port(env),
        "base_url": data_base_url(env),
        "api_key_configured": len(key) >= MIN_API_KEY_LENGTH,
        "providers": configured_providers(env),
    }
