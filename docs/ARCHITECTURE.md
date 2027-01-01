# Architecture — US Equity Data API

Repository: https://github.com/sohailiqbalme/us-equity-data-api

## Principle: scrape once, serve repeatedly

Data acquisition and data delivery are completely separate. Background
collectors fetch from providers on a schedule, validate what they
receive, and store it with evidence. The HTTP API only ever serves
stored, verified data — **an API request never triggers scraping**, so
consumers never wait for a provider, and a provider outage never takes
the API down: the last verified data keeps being served, labelled with
its freshness status.

```mermaid
flowchart TD
    A[Multiple data providers] --> B[Background collection workers]
    B --> C[Validation and evidence]
    C --> D[(Central database<br/>SQLite, WAL)]
    D --> E[REST API<br/>freshness-labelled]
    E --> F[Any consuming application]
    E --> G[Research scripts]
    E --> H[Other projects]
```

- Collect independently in the background; store historical and current
  data permanently where the provider's terms permit (see NOTICE).
- Update only new or changed records; older-than-current partitions are
  rejected instead of overwriting newer data.
- Serve every request from the local store. Reads use a read-only
  connection and run no DDL.

## Collection workers

Independent provider jobs run concurrently (bounded, `REFRESH_PARALLEL`,
default 4); jobs for the same provider stay sequential so each
provider's rate limits and polite delays always hold. One worker
failing never stops the others, and every cycle records per-job results
in `refresh-status.json`.

| Worker | Responsibility | Provider discipline |
|---|---|---|
| Prices | Daily bars after market close | One session at a time, paged, count-checked |
| Financial statements | SEC submissions + Company Facts | SEC fair access: declared contact, modest rate |
| Corporate actions | Dividends, splits, issuer notices | Slow cadence, identity-checked |
| News | Fed feed, local signals | Short interval, small payloads |
| Insider transactions | SEC Forms 3/4/5 | Per-issuer, sequential |
| Institutional ownership | SEC 13F holdings, exposure | Per-manager, sequential |
| Macroeconomic data | BLS series, Treasury yields | Daily/weekly series, no hammering |
| Validation and evidence | Replay verification, integrity | Local only, copy-then-verify |

SQLite runs in WAL mode with a busy timeout so parallel writers and
API readers coexist; transactions stay short.

## Refresh schedule

`scheduler.py` runs the collectors as a daemon (or `--once`, or
`--list` to inspect the schedule without running anything). Each job
can be enabled/disabled and re-cadenced by environment variable, never
overlaps itself, backs off exponentially after failures, and persists
last/next run and status in `scheduler-status.json` next to the
database. `refresh.py` remains the one-shot manual cycle.

| Data | Refresh frequency |
|---|---|
| Stock prices | After US market close (weekdays, America/New_York, configurable) |
| News | Every 5 minutes |
| SEC filings check | Every 15 minutes (configured symbols; see limitation below) |
| Corporate actions | Every 6 hours |
| Company directory + listings | Daily |
| Financial statements | On new filings (detected by the filings check) |
| Historical data | Incremental daily update |
| Data integrity verification | Daily |

Limitation, stated plainly: there is no EDGAR current-filings feed
collector yet, so the 15-minute filings job re-checks the configured
symbols' submissions/facts rather than discovering new filers. Adding
a current-filings feed is the natural next collector.

## Freshness contract

Every stored record retains its source, retrieval/storage timestamps,
reporting period where applicable, validation/completeness status,
revision/digest, and evidence identifier.

- `GET /v1/status` lists every dataset/identity with last attempt,
  last success, age, and status (`fresh`, `stale`, `failed`, `never`)
  against per-dataset max-age defaults that match the schedule above
  (environment-overridable).
- Dataset and market responses carry a `freshness` block
  (`age_seconds`, `stale`, `max_age_seconds`, `last_success`).
- If a scraper fails, reads keep serving the last verified data with
  its correct stale/failed status. Stale is labelled, never hidden,
  and never silently presented as current.

## API performance targets

These are **engineering targets, not measured results or guarantees**:

| Request | Target response time |
|---|---:|
| Cached company information | Under 20 ms |
| Latest stored price | Under 30 ms |
| Financial statements | Under 100 ms |
| Historical prices | Under 200 ms |
| Complete company dataset | Under 500 ms |

Measured local numbers from the 0.6.0 benchmark (seeded temporary
database, this development machine, in-process HTTP client) are
recorded in RELEASE.md. They describe that machine and dataset only.

## Staged roadmap

**Stage 1 — this release (0.6.0):** parallel provider workers,
built-in scheduler, freshness-labelled serving, all on SQLite/WAL.
Zero-budget, single host, Docker Compose deployment.

**Stage 2 — only when a trigger is met, not before:**

| Addition | Trigger to adopt it |
|---|---|
| PostgreSQL | Multiple writer hosts, or measured SQLite writer contention that WAL + busy timeout cannot absorb |
| Valkey/Redis cache | Measured API latency dominated by repeated identical reads that the in-process verified-read cache cannot serve |
| Parquet archives | Historical raw store outgrows comfortable SQLite size, or columnar analytics over history becomes a real workload |

Adding Stage 2 components before their trigger is met would add
failure modes and operating cost with no user benefit at this scale.
The API contract (freshness, evidence, completeness) is designed to
survive that migration unchanged.

## Non-goals

- No scraping on request, ever.
- No investment advice, price prediction, or buy/sell signals.
- No redistribution of provider data beyond each provider's terms
  (see NOTICE); each operator collects their own data with their own
  credentials and contact details.

0.7.0 contract hardening: pinned providers, incomplete-partition rejection by default, typed price rows with identity/adjustment/missing-reason fields, licence/provenance envelope on every response, CIK-keyed filings, TLS-or-loopback serving, accuracy cross-check tooling. Stage 2 triggers unchanged.
