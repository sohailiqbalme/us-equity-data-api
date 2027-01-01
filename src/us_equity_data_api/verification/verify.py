"""Smoke test after ingesting AAPL and Treasury 2025.

Uses an in-process TestClient by default. If DATA_BASE_URL is set, talks to
that server instead; the URL must be https or loopback http (the API key is
never sent over plain http to a remote host). The key comes from the
DATA_API_KEY environment variable only.
"""

import os

from us_equity_data_api.verification._common import api_key_from_env, base_url_from_env, quote_segment


def main():
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    key = api_key_from_env()
    symbol = quote_segment("AAPL")
    paths = [
        "coverage",
        f"securities?q={symbol}",
        f"issuers/{symbol}",
        f"issuers/{symbol}/filings?form=10-K",
        f"issuers/{symbol}/facts?concept=Assets",
        f"issuers/{symbol}/facts",
        "treasury/2025",
    ]
    if os.getenv("DATA_BASE_URL"):
        import httpx

        client = httpx.Client(
            base_url=base_url_from_env(),
            headers={"Authorization": "Bearer " + key},
            trust_env=False,
            timeout=30,
        )
    else:
        from fastapi.testclient import TestClient

        from us_equity_data_api.api.routes import app

        client = TestClient(app, headers={"Authorization": "Bearer " + key})
    with client:
        for path in paths:
            resp = client.get("/v1/" + path)
            resp.raise_for_status()
            obj = resp.json()
            if path != "coverage":
                assert obj["data"] and len(obj["source_sha256"]) == 64
            print(path, resp.status_code, len(resp.content))
        client.get("/openapi.json").raise_for_status()


if __name__ == "__main__":
    main()
