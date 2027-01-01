# Base image digest verified 2027-01-01 via the Docker Hub registry API
# (GET https://registry-1.docker.io/v2/library/python/manifests/3.12-slim,
# docker-content-digest header). Update the digest deliberately, not by tag.
FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/* && useradd --uid 10001 -m service && mkdir /data && chown service /data
COPY requirements.lock ./
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
# Runtime modules only (scheduler + its integrity job, the serve.py
# entry point, and the read-only accuracy.py cross-check included).
# Tests, blackbox.py and the other verify*.py scripts are not shipped.
COPY api.py ingest.py provenance.py market.py sources.py collect.py dolt.py grouped.py universe.py gaps.py issuer.py backfill.py refresh.py reconcile.py statement_facts.py client.py backup.py previous_session.py scheduler.py verify_sources.py serve.py accuracy.py version.py config.py us_equity_data_api.py twelvedata.py ./
ENV DATA_DB=/data/market.sqlite PYTHONDONTWRITEBYTECODE=1 DATA_HOST=0.0.0.0 DATA_PORT=8090
USER service
EXPOSE 8090
# serve.py --healthcheck probes /healthz with the configured scheme
# (http, or https when DATA_TLS_CERT/DATA_TLS_KEY are set).
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "serve.py", "--healthcheck"]
# serve.py refuses a non-loopback plain-HTTP bind unless TLS is
# configured (DATA_TLS_CERT + DATA_TLS_KEY) or the operator sets
# DATA_REVERSE_PROXY_ACK=tls-terminating-reverse-proxy (compose.yaml
# does, because it publishes the port on host loopback only). A bare
# `docker run -p 8090:8090` therefore fails closed until the operator
# chooses TLS or the acknowledgement deliberately.
CMD ["python", "serve.py"]
