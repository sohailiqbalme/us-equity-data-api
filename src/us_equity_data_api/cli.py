"""Unified entry point: ``python -m us_equity_data_api <command>``.

Commands:

  serve [--host ...] [--port ...] [--check-config] [--healthcheck]
      Load .env, validate DATA_API_KEY (name-only errors; skipped
      for --healthcheck), then delegate to serve.py's logic with all
      extra arguments passed through unchanged.

  collect --source sec|peers|massive|twelvedata|all [extra args...]
      Load .env, validate the names that source requires (errors
      list NAMES only, never values), then run the existing
      collector as a child process inheriting the loaded
      environment:

        sec        ingest.py --directory <SYMBOLS> by default;
                   extra args replace that default and pass through
                   to ingest.py (e.g. ``collect --source sec MSFT``,
                   ``collect --source sec --year 2026``).
        peers      peers_universe.py: bulk-ingest SEC submissions
                   for stored-directory CIKs without one yet,
                   widening the same-SIC peers candidate universe
                   (directory CIKs with stored submissions + SIC).
                   Extra args pass through (e.g. ``--limit 500``,
                   ``--offset 500``, ``--refresh``, ``--dry-run``);
                   stored CIKs are skipped by default, so reruns
                   resume. ``--dry-run``/``--help``, a local
                   ``--bulk-zip PATH`` (without
                   ``--download-bulk-zip``) and
                   ``--lookup-cik``/``--lookup-symbol`` need no
                   DATA_USER_AGENT (no network); real runs validate
                   it by name only, like sec.
        massive    market.py --massive START END (grouped daily
                   path). Extra args: two dates, a full
                   ``--massive START END``, or nothing for the
                   default window (5 days ago .. yesterday).
        twelvedata twelvedata.py if present; otherwise a clear
                   not-configured / not-implemented message with
                   provider status (no network is attempted).
        all        refresh.py -- one full refresh cycle; extra
                   args pass through.

Direct collector modules load .env themselves on start too
(collectors.sec.load_env); this entry point loads it first and
children inherit the result either way.

Collector dict output is normalized at this boundary: any JSON
object a collector prints has its reject fields standardized to
exact-shape reject_records {source, record, field, reason} with
consistent reject_reasons/reject_reason_counts (legacy aggregated
reject_reason_records kept), whatever legacy shape the collector
emitted internally. Plain-text collector lines pass through
unchanged; stderr is inherited, never captured or rewritten.
"""

import argparse
import copy
import json
import os
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

from us_equity_data_api import config

_PACKAGE_DIR = Path(__file__).resolve().parent

# Names each source requires before any collector (or network) runs.
_REQUIRED = {
    "sec": ("DATA_USER_AGENT",),
    "peers": ("DATA_USER_AGENT",),
    "massive": ("MASSIVE_API_KEY", "MASSIVE_AUTHORIZED"),
    "twelvedata": ("TWELVE_DATA_API_KEY",),
    "all": ("DATA_USER_AGENT",),
}


_CHILD_MODULES = {
    "ingest.py": "us_equity_data_api.collectors.sec",
    "peers_universe.py": "us_equity_data_api.collectors.peers_universe",
    "market.py": "us_equity_data_api.collectors.market",
    "twelvedata.py": "us_equity_data_api.collectors.twelvedata",
    "refresh.py": "us_equity_data_api.refresh",
}


def normalize_reject_dict(obj, source=None):
    """Copy of a collector dict with reject fields standardized.

    Every reject record becomes exactly
    {source, record, field, reason}; reject_reasons and
    reject_reason_counts are counted from those records and the
    legacy aggregated reject_reason_records summary is kept
    consistent (provenance.REJECT_RECORD_SCHEMA). Legacy shapes
    (bare strings, {"reason": ...} dicts, aggregated
    {code, count, example, field}, tuples) are normalized, unsafe
    example/field values become null, and ``source`` is only a
    fallback origin label when the dict states none.
    """
    from us_equity_data_api.api import provenance

    result = copy.deepcopy(obj)
    return provenance.normalize_reject_surfaces(result, source)


def normalize_collector_output(text, source=None):
    """Normalize JSON dict segments in collector stdout text.

    A whole-output JSON dict, or a JSON dict printed after plain
    progress lines, gets standardized reject fields; segments
    without reject fields and all plain text pass through verbatim.
    """
    if not isinstance(text, str) or "reject" not in text:
        return text if isinstance(text, str) else ""
    decoder = json.JSONDecoder()
    out = []
    pos = 0
    while pos < len(text):
        line_end = text.find("\n", pos)
        if line_end == -1:
            line_end = len(text)
        line = text[pos:line_end]
        stripped = line.lstrip()
        if stripped[:1] in ("{", "["):
            start = pos + (len(line) - len(stripped))
            try:
                value, end = decoder.raw_decode(text, start)
            except ValueError:
                value, end = None, None
            if end is not None and isinstance(value, (dict, list)):
                segment = text[start:end]
                if "reject" in segment:
                    normalized = normalize_reject_dict(value, source)
                    out.append(json.dumps(
                        normalized, indent=2, sort_keys=True
                    ))
                else:
                    out.append(segment)
                pos = end
                continue
        out.append(line)
        if line_end < len(text):
            out.append("\n")
        pos = line_end + 1
    return "".join(out)


def _run_child(script, args, source_hint=None):
    """Run a collector module; propagate its exit code.

    Stdout is captured so JSON dict output can be normalized at
    this boundary (see normalize_collector_output); stderr is
    inherited unchanged.
    """
    command = [sys.executable, "-m", _CHILD_MODULES[script], *args]
    result = subprocess.run(
        command, stdout=subprocess.PIPE, text=True,
        encoding="utf-8", errors="replace"
    )
    output = getattr(result, "stdout", None)
    if isinstance(output, str) and output:
        sys.stdout.write(
            normalize_collector_output(output, source_hint)
        )
    return result.returncode


def _collect_sec(extra):
    if extra:
        return _run_child("ingest.py", extra, source_hint="sec")
    symbols = os.environ.get("SYMBOLS", "AAPL").split()
    return _run_child(
        "ingest.py", ["--directory", "--", *symbols],
        source_hint="sec",
    )


def _collect_peers(extra):
    return _run_child("peers_universe.py", extra, source_hint="peers")


def _collect_massive(extra):
    if not extra:
        today = date.today()
        extra = [
            "--massive",
            str(today - timedelta(days=5)),
            str(today - timedelta(days=1)),
        ]
    elif extra[0] != "--massive" and len(extra) == 2:
        extra = ["--massive", *extra]
    return _run_child("market.py", extra, source_hint="massive")


def _collect_twelvedata(extra):
    return _run_child("twelvedata.py", extra, source_hint="twelvedata")


def _peers_no_network(extra):
    """True when a peers run cannot touch the network.

    Dry-run/help, a local --bulk-zip ingest (without
    --download-bulk-zip, which fetches the archive), and
    --lookup-cik/--lookup-symbol (read-only index/stored lookup)
    need no DATA_USER_AGENT. Any --download-bulk-zip run does.
    """
    flags = {
        token.split("=", 1)[0]
        for token in extra
        if isinstance(token, str) and token.startswith("-")
    }
    if "--download-bulk-zip" in flags:
        return False
    return bool(flags & {
        "--dry-run", "--help", "-h",
        "--bulk-zip", "--lookup-cik", "--lookup-symbol",
    })


def _validate_source(source):
    """Name-only validation for one collect source. Raises ConfigError."""
    config.validate_config(required=_REQUIRED[source])
    if source == "massive" and os.environ.get("MASSIVE_AUTHORIZED") != "yes":
        raise config.ConfigError(
            "MASSIVE_AUTHORIZED must be set to yes before Massive "
            "collection runs (only assert this when your plan/licence "
            "allows the collection)"
        )


def build_parser():
    parser = argparse.ArgumentParser(
        prog="us_equity_data_api",
        description="US equity data API: serve the API or collect data.",
        epilog=(
            "Configuration comes from the environment or a .env file "
            "(see .env.example); real environment variables win. "
            "Validation errors list variable names only, never values."
        ),
    )
    sub = parser.add_subparsers(dest="command", metavar="command")
    sub.add_parser(
        "serve",
        help="serve the API (delegates to serve.py; extra args pass through)",
    )
    sub.add_parser(
        "collect",
        help="run a collector (extra args pass through to it)",
    )
    return parser


def _collect_parser():
    parser = argparse.ArgumentParser(
        prog="us_equity_data_api collect",
        description="Run a collector; extra arguments pass through to it.",
    )
    parser.add_argument(
        "--source", required=True,
        choices=("sec", "peers", "massive", "twelvedata", "all"),
        help="sec=ingest.py, peers=peers_universe.py bulk "
             "submissions ingest, massive=market.py grouped path, "
             "twelvedata=twelvedata.py if present, all=refresh.py cycle",
    )
    return parser


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = build_parser()
    if not argv:
        parser.print_help()
        return 2
    if argv[0] in ("-h", "--help"):
        parser.parse_args(argv)  # prints help, raises SystemExit(0)
    command, rest = argv[0], argv[1:]
    if command not in ("serve", "collect"):
        parser.error(f"unknown command: {command}")
    if command == "collect":
        # parse_known_args: --source is ours, everything else (flags
        # and symbols, in order) passes through to the collector.
        args, extra = _collect_parser().parse_known_args(rest)
        source = args.source
    else:
        source, extra = None, rest
    config.load_dotenv()
    if extra and extra[0] == "--":
        extra = extra[1:]
    try:
        if command == "serve":
            if not {"--healthcheck", "--help", "-h"} & set(extra):
                config.api_key()  # fail closed, name-only error
            from us_equity_data_api import serve as serve_module

            return serve_module.main(extra)
        # collect
        if source == "peers" and _peers_no_network(extra):
            # Plan/help, local bulk-zip ingest, or lookup only:
            # no network runs, so no credential is required; the
            # child still validates before any fetching.
            return _collect_peers(extra)
        _validate_source(source)
        if source == "sec":
            return _collect_sec(extra)
        if source == "peers":
            return _collect_peers(extra)
        if source == "massive":
            return _collect_massive(extra)
        if source == "twelvedata":
            return _collect_twelvedata(extra)
        return _run_child("refresh.py", extra)  # all
    except config.ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
