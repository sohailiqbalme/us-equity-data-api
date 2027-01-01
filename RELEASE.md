# US Equity Data API 0.8.0 | 1 January 2027

Repository: https://github.com/sohailiqbalme/us-equity-data-api

Decision: research use only, for any self-hosting user. Full US production coverage failed.
0.6.0 is an architecture release: acquisition and delivery are
separated completely (parallel background workers, built-in scheduler,
freshness-labelled serving; see ARCHITECTURE.md). It does not add
coverage or providers, and the coverage numbers below remain the 0.4.1
measurements from the 2026-12-31 session. The 0.5.0 security/sharing
summary follows the 0.6.0 notes. Breaking changes: none to existing
response fields (see CHANGELOG.md).

## What changed in 0.6.0 (summary)

- Parallel collection in `refresh.py` (bounded concurrency across
  providers, sequential within a provider, failure isolation,
  per-job status) and SQLite WAL + busy timeout for writer/reader
  coexistence.
- `scheduler.py` daemon with the ARCHITECTURE.md refresh table
  (news 5m, filings check 15m on configured symbols, actions/feeds 6h,
  directory daily, prices after US market close America/New_York,
  historical + integrity daily), backoff, persisted state, clean
  shutdown. Limitation: no EDGAR current-filings feed collector yet.
- `GET /v1/status` and per-response `freshness` blocks; failed
  collectors leave last verified data serving, labelled stale/failed.
- Docker image ships the scheduler; Compose has an opt-in `scheduler`
  profile. Docker/CI runtime remains unverified on the development
  machine (no Docker engine); first CI run must confirm.

## Measured local API latency (0.6.0 benchmark)

Seeded temporary database (5,000-row directory, 1,000-filing
submissions, 517 KB Company Facts, 894 daily bars), real uvicorn on
loopback, median of 30 requests after warm-up, on the development
machine. These are measurements of that machine and dataset, not
guarantees; targets are from ARCHITECTURE.md.

| Request | Target | Measured median | Measured p95 |
|---|---:|---:|---:|
| Cached company information | <20 ms | 12.3 ms | 13.8 ms |
| Latest stored price | <30 ms | 5.7 ms | 6.4 ms |
| Financial statements | <100 ms | 23.3 ms | 25.7 ms |
| Historical prices (limit 1000, ~800 KB) | <200 ms | 95.7 ms | 123.3 ms |
| Complete company dataset (facts, ~483 KB) | <500 ms | 73.7 ms | 83.2 ms |
| `GET /v1/status` | — | 2.5 ms | 2.9 ms |

All five targets were met on this machine with this dataset. Larger
real Company Facts documents and a busier host will be slower;
whole-document endpoints remain the expensive ones.

## What changed in 0.5.0 (summary)

- Work per request is bounded (SQL pagination, offset/date caps, rate
  limits); `/healthz` is DDL-free and returns 503 when the database is
  missing; read paths are read-only.
- Rights gates apply on every read path, including a dataset allowlist on
  `/v1/data/{dataset}/{key}`; source hosts are validated per dataset at
  ingest.
- `DATA_API_KEY` must be at least 32 characters; clients and verify
  scripts refuse non-loopback plain-http base URLs and check same-origin
  on server-supplied receipt URLs.
- Provenance: normalizer `us-data/0.5.0`, `retrieved_at` may be null with
  a separate `stored_at`, incomplete partitions are flagged, and evidence
  is labelled as internal consistency, not origin authentication.
- `verify_sources.py` is copy-then-verify by default; writing
  `verified_batches` to the live database requires explicit `--certify`.
- Supply chain: hash-pinned `requirements.lock`, digest-pinned Docker
  base image, SHA-pinned GitHub Actions, explicit runtime-only image
  contents, hardened Compose service.
- `evidence/` removed (see below); LICENSE (MIT, code only) and NOTICE
  (data sources and terms) added.

## Evidence files: removed from the repository

Earlier packages included an `evidence/` directory of derived provider
data (manifests, gap inventories, session verification files). That data
must not be redistributed, so 0.5.0 removes the directory from the
repository. The measurements below were produced in the 0.4.1 session of
2026-12-31 and are retained privately by the author; they are summarised
here so the limits stay visible, but the underlying files are not shipped
and cannot be re-inspected from this repository. Re-running the collectors
today will not necessarily reproduce the 2026-12-31 fixtures, because
providers change historical data.

## Results for the December 31, 2026 session (0.4.1 measurements)

Both non-test exchange directories were read and all 13,257 distinct ACT
symbols checked. These include 5,887 ETFs as well as units, warrants,
rights and other non-common securities. This denominator excludes OTC
securities and historical delistings. A ticker match cannot establish
ownership history or resolve a share-class change.

| Measure | Result |
|---|---:|
| Matched daily prices | 12,633 of 13,257, or 95.29% |
| Missing daily prices | 624, including 8 ETFs |
| Other provider rows outside this universe | 14 |
| December dividend observations | 5,250, including 5,195 with listed symbols |
| December splits | 139, including 128 with listed symbols |
| Apple issuer actions | 98 across its history |
| Historical archive | 156,785 price and 7,417 event rows |
| Original non-market snapshots replayed | 21 |
| Market batches replayed | 754 |
| Distinct source receipts inspected over HTTP | 774 |

DoltHub supplied every matched December 31 price. The other sources add
history, issuer notices and independent reference data. They did not
independently validate the day's closes. The matched price count measures
presence, not price accuracy or permission to distribute. Price accuracy
was not validated. The historical archive stopped on July 6, 2026. Never
carry it forward.

The December action queries returned records through December 24 for
dividends and December 23 for splits. No conclusion about missing events
can be drawn from a quiet day. Ten Nasdaq announcements were collected
separately. Their publication timestamps do not establish effective dates.
Multiple sources can describe the same action. Do not sum figures from the
different feeds.

The gap set contained 518 Q, 82 N, 14 A, 9 P and 1 Z listings. See the
symbol directory definitions for the exchange codes. Missing means no
matching session row. It does not establish a suspension, no trading, zero
price or a specific provider failure.

## Checks performed (0.4.1 session)

27 unit checks and 68 subprocess HTTP checks passed in the 0.4.1 session;
the 24 offline checks are a subset of the 68. The expanded run used a
backup after its SQLite integrity check, and the gap checks required the
`--gaps` flag. Two separate-process HTTP sweeps walked the merged universe
and the historical archive: the first checked each current row's page
digest against its source receipt, the second walked all 154 historical
symbol routes. These checks validate retrieval, evidence consistency and
data invariants. They do not certify official market accuracy. The sample
is one current session, a December corporate-action window and a
historical archive. 0.5.0 adds tests for the audit fixes; see CHANGELOG.md.

Source snapshots were downloaded through individual requests and replayed
locally. The DoltHub pages came from the master branch, with counts checked
and exact page bodies retained locally. The observed repository head is not
proof that every page belongs to a single immutable commit. The scheduled
collector compares head revisions before and after acquisition. A
continuous unattended run was not tested. The package omits local
databases and raw third-party payloads. New downloads can differ.

A downstream statement parser produced 44 AAPL, 24 MSFT, 4 JPM and 30 CAT
statement objects from the running service. This does not certify all SEC
facts, financial formulas, UI evidence or assistant answers. A previous
news-feed test used a replayed Federal Reserve feed; it does not claim
live news coverage.

## Release blockers

- Reconcile the 624 unmatched rows and establish a point-in-time security
  master. Verify over multiple sessions, holidays, trading halts, IPOs and
  delistings.
- Confirm full corporate-action coverage, currency, adjustment basis, price
  accuracy and rights for the intended audience. The Massive connector
  requires authorized access and remains contract-tested only. No
  application display rights were assumed.
- Complete all-issuer financial backfills, amended reports, sector
  datasets, fund holdings, market benchmarks and full downstream deployment
  tests. No forecast source is enabled.
- Test Docker, remote CI, scheduling, monitoring, recovery, network
  protection and capacity in the deployment environment. Local backup
  verification does not certify a production service.

## Independent checks for the 624 price gaps (0.4.1 session)

The December 31 FINRA file reported positive volume for 132 unpriced
listings. Of these, 127 matched exactly and 5 matched only via unique
case-sensitive aliases in the exchange directory. The remaining 492 had no
match in this file. FINRA data covers only part of market activity. A
missing entry cannot prove zero trading. No volume was converted to a
price.

The December 30 comparison found a daily record for 182 of the 624. Of
those, 45 also had positive December 31 FINRA volume. The union contains
269 symbols. Neither check provided positive evidence for 355. Prior prices
cannot fill December 31 gaps. Test totals refer to local checks, including
the restored database, rather than production certification.

0.7.0 contract-hardening: see CHANGELOG 0.7.0 (provider pinning, incomplete-partition rejection, typed volume are breaking). Live accuracy checking and optional Massive feed are out of scope for this academic release by maintainer decision; Docker/CI unverified until workflow runs.
