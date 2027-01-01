# Base image digest verified 2027-01-01 via the Docker Hub registry API
# (GET https://registry-1.docker.io/v2/library/python/manifests/3.12-slim,
# docker-content-digest header). Update the digest deliberately, not by tag.
FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/* && useradd --uid 10001 -m service && mkdir /data && chown service /data
COPY requirements.lock ./
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
# Runtime modules only (scheduler + its integrity job included).
# Tests, blackbox.py and the other verify*.py scripts are not shipped.
COPY api.py ingest.py provenance.py market.py sources.py collect.py dolt.py grouped.py universe.py gaps.py issuer.py backfill.py refresh.py reconcile.py statement_facts.py client.py backup.py previous_session.py scheduler.py verify_sources.py ./
ENV DATA_DB=/data/market.sqlite PYTHONDONTWRITEBYTECODE=1
USER service
EXPOSE 8090
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8090/healthz || exit 1
CMD ["python","-m","uvicorn","api:app","--host","0.0.0.0","--port","8090"]
