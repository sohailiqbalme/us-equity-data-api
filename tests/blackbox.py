"""Run against a disposable copy of the database. No application imports.

Child processes get a minimal environment built from scratch (PATH, HOME,
PYTHONPATH, a temporary DATA_DB, a disposable generated key, and a test SEC
contact) — never the parent environment, so production keys and provider
credentials such as MASSIVE_* cannot leak into test processes.
"""

import concurrent.futures
import os
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "src"))  # fresh-clone bootstrap

from us_equity_data_api.verification._common import safe_ref_url  # noqa: E402
CHECKS = 0


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def check(ok, name):
    global CHECKS
    if not ok:
        raise AssertionError(name)
    CHECKS += 1
    print("PASS", name, flush=True)


def stable(body):
    """Body copy without ticking fields, for equality across time/restarts.

    freshness.age_seconds legitimately increases between reads; everything
    else (data, evidence, freshness status/stale) must be identical.
    """
    import copy

    body = copy.deepcopy(body)
    if isinstance(body, dict) and isinstance(body.get("freshness"), dict):
        body["freshness"].pop("age_seconds", None)
    return body


def run(tmp):
    db = tmp / "test.sqlite"
    live = "--live" in sys.argv
    if live:
        from urllib.parse import quote

        source = Path(os.environ.get("DATA_DB", "market.sqlite")).resolve()
        os.close(os.open(db, os.O_EXCL | os.O_CREAT | os.O_WRONLY, 0o600))
        with (
            sqlite3.connect("file:" + quote(str(source)) + "?mode=ro", uri=True) as src,
            sqlite3.connect(db) as dst,
        ):
            src.backup(dst)
    port = free_port()
    key = secrets.token_hex(32)  # disposable, generated per run, never reused
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "PYTHONPATH": str(PROJECT / "src"),
        "PYTHONDONTWRITEBYTECODE": "1",
        "TMPDIR": str(tmp),
        "DATA_DB": str(db),
        "DATA_API_KEY": key,
        "DATA_USER_AGENT": "Blackbox Test blackbox@example.com",
        "REQUIRED_DATA": "prices:TEST",
        "MAX_AGE_SECONDS": "3600",
    }
    if os.environ.get("HOME"):
        env["HOME"] = os.environ["HOME"]
    client = httpx.Client(
        base_url=f"http://127.0.0.1:{port}",
        trust_env=False,
        timeout=20,
        headers={"Authorization": "Bearer " + key},
    )

    def start():
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "us_equity_data_api.api.routes:app",
                "--port",
                str(port),
                "--log-level",
                "error",
            ],
            env=env,
            cwd=PROJECT,
        )
        for _ in range(120):
            if proc.poll() is not None:
                raise RuntimeError(f"server exited during startup: {proc.returncode}")
            try:
                # 503 is a valid answer before any database exists; the
                # checks below assert the exact status for each state.
                if client.get("/healthz").status_code in (200, 503):
                    return proc
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        proc.kill()
        proc.wait(timeout=10)
        raise RuntimeError("failed startup")

    def stop(proc):
        if proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)

    def get(path, code=200):
        r = client.get(path)
        if r.status_code != code:
            raise AssertionError((path, r.status_code, r.text[:140]))
        return r.json()

    def load(kind, body, want=True):
        path = tmp / "import.csv"
        path.write_text(body)
        r = subprocess.run(
            [
                sys.executable,
                "-m",
                "us_equity_data_api.collectors.feeds",
                kind,
                "TEST",
                "--file",
                str(path),
                "--source",
                "https://example.org/test",
            ],
            env=env,
            cwd=PROJECT,
            check=False,
            capture_output=True,
        )
        if (r.returncode == 0) != want:
            raise AssertionError(r.stderr)

    proc = start()
    try:
        # Lifespan creates the schema once at startup, so a fresh service is
        # alive before any import; /healthz itself is readonly and creates
        # nothing (missing-database 503 is covered by unit tests).
        check(get("/healthz")["alive"], "liveness after startup")
        check(
            client.get(
                "/v1/catalog", headers={"Authorization": "Bearer bad"}
            ).status_code
            == 401,
            "invalid token",
        )
        check(
            httpx.get(
                str(client.base_url).rstrip("/") + "/openapi.json", trust_env=False
            ).status_code
            == 401,
            "anonymous schema blocked",
        )
        check(not get("/readyz", 503)["ready"], "missing required feed")
        header = "symbol,currency,date,open,high,low,close,volume\n"
        row = "TEST,USD,2025-01-02,10,14,9,11,240\n"
        load("prices", header + row)
        check(get("/healthz")["alive"], "healthz 200 after import")
        check(get("/readyz")["ready"], "ready after import")
        check(
            get("/v1/data/prices/NOPE", 404)["detail"]["code"] == "NOT_INGESTED",
            "missing price",
        )
        check(get("/v1/securities?limit=501", 422)["detail"], "page bound")
        check(client.post("/v1/catalog").status_code == 405, "no public writes")
        path = "/v1/data/prices/TEST"
        original = get(path)
        check(original["data"][0]["close"] == "11", "exact close")
        for name, bad in [
            ("duplicate", row * 2),
            ("negative", row.replace("11", "-2")),
            ("invalid range", row.replace("14", "8")),
            ("currency", row.replace("USD", "EUR")),
            ("symbol", row.replace("TEST", "FAIL")),
            ("nonfinite", row.replace("11", "NaN")),
        ]:
            load("prices", header + bad, False)
            check(stable(get(path)) == stable(original), name + " rejected, snapshot preserved")
        load("actions", "symbol,ex_date,type,value\nTEST,2025-01-02,split,2\n")
        check(
            get("/v1/data/actions/TEST")["data"][0]["type"] == "split",
            "corporate action",
        )
        stop(proc)
        proc = start()
        check(stable(get(path)) == stable(original), "restart persistence")
        with concurrent.futures.ThreadPoolExecutor(10) as pool:
            t = time.monotonic()
            results = list(pool.map(lambda _: stable(get(path)) == stable(original), range(100)))
            check(all(results), f"100 reads, 10 threads, {time.monotonic() - t:.3f}s")
        stop(proc)
        env["MAX_AGE_SECONDS"] = "0"
        proc = start()
        check(
            get("/readyz", 503)["missing_stale_or_failed"] == ["prices:TEST"],
            "expired snapshot disables readiness",
        )
        stop(proc)
        env["MAX_AGE_SECONDS"] = "3600"
        proc = start()
        check(get("/readyz")["ready"], "readiness recovered")
        check(
            get("/v1/stocks/TEST/market/prices?provider=massive", 403)["detail"]
            == "DISPLAY_RIGHTS_REQUIRED",
            "provider permission gate",
        )
        check(
            get("/v1/stocks/TEST/market/prices?provider=archive&start=2025-01-05&end=2025-01-02", 422)[
                "detail"
            ]
            == "INVALID_PERIOD",
            "reversed dates",
        )
        check(
            get("/v1/stocks/TEST/market/actions?provider=archive", 404)["detail"] == "NO_OBSERVATIONS",
            "no inferred corporate actions",
        )
        # Provider pinning: no silent default on market/universe reads.
        check(
            client.get("/v1/stocks/TEST/market/prices").status_code == 422,
            "market provider must be pinned",
        )
        check(
            client.get("/v1/universe/2025-01-02").status_code == 422,
            "universe provider must be pinned",
        )
        combined = get(
            "/v1/stocks/TEST/combined/prices"
            "?start=2025-01-01&end=2025-01-31"
        )
        check(
            combined["provider"] == "combined"
            and combined["providers_included"] == ["archive", "dolt", "apple"]
            and combined["usage_scope"] == "academic"
            and combined["usage_scopes_allowed"] == ["academic", "research", "internal"]
            and combined["valuation_eligible"] is False
            and combined["live_use_allowed"] is False
            and combined["missing_reason"],
            "combined semantics and licence scope explicit",
        )
        price_page = get(path)
        row0 = price_page["data"][0]
        check(
            row0["volume"] == "240"
            and isinstance(row0["volume"], str)
            and row0["currency"] == "USD"
            and row0["exchange_mic"] is None
            and row0["exchange_mic_missing_reason"]
            and price_page["source_url"]
            and price_page["freshness"]
            and price_page["completeness"]
            and price_page["content_sha256"]
            and price_page["display_rights"],
            "price row surfacing and provenance envelope",
        )
        check(
            get("/v1/companies/0000000001/filings", 404)["detail"]["code"]
            == "NOT_INGESTED",
            "CIK filings honest 404 when not ingested",
        )
        check(
            client.get("/v1/companies/not-a-cik/filings").status_code == 422,
            "CIK filings invalid CIK rejected",
        )
        stop(proc)
        del env["DATA_API_KEY"]
        proc = start()
        check(
            get("/v1/coverage", 503)["detail"] == "DATA_API_KEY_REQUIRED",
            "unconfigured authentication fails closed",
        )
        stop(proc)
        env["DATA_API_KEY"] = "too-short"
        proc = start()
        check(
            client.get("/v1/coverage").status_code == 503,
            "short DATA_API_KEY fails closed",
        )
        stop(proc)
        env["DATA_API_KEY"] = key
        proc = start()
        if "--audit" in sys.argv:
            summary = get("/v1/universe/2026-12-31?provider=archive&limit=1")["summary"]
            symbols = set()
            for offset in range(0, summary["listings"], 1000):
                page = get(f"/v1/universe/2026-12-31?provider=archive&limit=1000&offset={offset}")
                if page["summary"] != summary:
                    raise AssertionError("inconsistent coverage")
                symbols.update(r["symbol"] for r in page["rows"])
            check(
                len(symbols) == summary["distinct_symbols"]
                and {"AAPL", "MSFT", "CAT", "JPM"} <= symbols,
                "entire listing pagination",
            )
            check(
                summary["missing_session_prices"] + summary["price_on_date"]
                == summary["listings"],
                "coverage reconciliation",
            )
            a = get("/v1/stocks/AAPL/market/prices?provider=archive&start=2026-06-01&end=2026-06-30")
            check(
                "2026-06-22" in a["quarantined_dates"]
                and not any(r["date"] == "2026-06-22" for r in a["data"]),
                "invalid AAPL day quarantined",
            )
            check(
                not a["valuation_eligible"] and a["data"][0]["digest"],
                "research provenance",
            )
            check(
                get("/v1/stocks/MSFT/market/prices?provider=archive&start=2025-01-01")["data"][0]["open"]
                is None,
                "MSFT missing open",
            )
            check(
                {r["type"] for r in get("/v1/stocks/AAPL/market/actions?provider=archive")["data"]}
                == {"dividend", "split"},
                "historical actions",
            )
            check(
                get("/v1/data/signals/BOH")["data"][0]["source"] == "fed_replay",
                "NewsPulse replay",
            )
            for t in ["AAPL", "MSFT", "CAT", "JPM"]:
                check(
                    int(get("/v1/issuers/" + t + "/submissions")["data"]["cik"])
                    == int(get("/v1/issuers/" + t + "/facts")["data"]["cik"]),
                    t + " filing identity",
                )
        if "--combined" in sys.argv:
            summary = get("/v1/universe/2026-12-31?provider=combined&limit=1")[
                "summary"
            ]
            check(
                summary["price_on_date"] + summary["missing_session_prices"]
                == summary["listings"],
                "merged coverage totals",
            )
            checked = get("/v1/issuers/AAPL/evidence/Assets?unit=USD")["data"]
            check(
                all(r["traceable"] and r["filing"] and r["pointer"] for r in checked),
                "SEC observation links",
            )
            check(get(safe_ref_url(checked[0]["receipt"], str(client.base_url)))["verified"], "SEC digest receipt")
            check(
                get("/v1/evidence/absent", 404)["detail"] == "UNKNOWN_EVIDENCE",
                "unresolvable evidence",
            )
            resp = get(
                "/v1/stocks/AAPL/combined/prices?start=2026-12-31&end=2026-12-31"
            )
            check(
                resp["groups"][0]["observations"][0]["provider"] == "dolt",
                "latest AAPL price with source",
            )
            check(
                get(
                    "/v1/stocks/UNKNOWN/combined/prices?start=2026-12-31&end=2026-12-31"
                )["status"]
                == "unavailable",
                "missing price withheld",
            )
            check(
                get("/v1/data/notices/nasdaq?symbol=FLUX")["data"][0]["effective_date"]
                is None,
                "Nasdaq publication is not effective date",
            )
            check(
                get("/v1/stocks/AAPL/market/actions?provider=apple")["total"] > 0,
                "issuer notices",
            )
            check(
                get("/v1/session/2026-12-31/prices?limit=1")["total"]
                >= summary["price_on_date"],
                "price batch count",
            )
            check(
                get("/v1/session/2026-12-31/dividends?limit=1")["total"] > 0,
                "dividend batch",
            )
            check(
                get("/v1/session/2026-12-31/splits?limit=1")["total"] > 0, "split batch"
            )
        if "--gaps" in sys.argv:
            report = get("/v1/universe/2026-12-31/gaps?limit=1000")
            gaps = report["data"]
            check(len(gaps) == report["unpriced"] == 624, "all price gaps tested")
            check(
                sum(1 for r in gaps if r["positive_volume_observed"]) == 132,
                "positive off-exchange activity",
            )
            check(
                all(r["price"] is None for r in gaps),
                "volume cannot populate missing price",
            )
            check(get(safe_ref_url(gaps[0]["finra_receipt"], str(client.base_url)))["verified"], "FINRA source receipt")
            check(
                get("/v1/universe/2026-12-30/gaps", 409)["detail"]
                == "DIRECTORY_SESSION_MISMATCH",
                "mismatched directory date refused",
            )
        if live:
            check(get("/v1/securities?limit=1")["total"] > 5000, "SEC directory")
            check(get("/v1/issuers/AAPL")["data"]["cik"] == "0000320193", "Apple CIK")
            check(
                all(
                    r["form"] == "10-K"
                    for r in get("/v1/issuers/AAPL/filings?form=10-K")["data"]
                ),
                "filing filter",
            )
            check(
                get("/v1/issuers/AAPL/facts?concept=Assets")["data"]["units"]["USD"],
                "reported USD assets",
            )
            for group in ["income", "balance", "cash"]:
                check(get("/v1/stocks/AAPL/statements/" + group)["data"], group)
            for k in (
                "listings/nasdaq?symbol=AAPL",
                "listings/other",
                "funds/US",
                "macro/cpi",
                "news/fed",
                "treasury/2025",
            ):
                check(get("/v1/data/" + k)["total"] > 0, k)
            for k in ("insiders", "exposure", "holdings"):
                key = get("/v1/catalog?dataset=" + k)[0]["identity"]
                check(get("/v1/data/" + k + "/" + key)["total"] > 0, k)
            check(
                get("/v1/issuers/AAPL/facts?concept=UnreportedTag", 404)["detail"]
                == "CONCEPT_NOT_REPORTED",
                "no fabricated facts",
            )
    finally:
        stop(proc)
        client.close()
    print(f"{CHECKS} checks passed")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as d:
        run(Path(d))
