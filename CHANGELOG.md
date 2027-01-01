# Changelog — US Equity Data API

Repository: https://github.com/sohailiqbalme/us-equity-data-api

## 1.4.0 — 2027-01-01

GOJO fix loop round 4, against 1.3.0 re-run (90.49% from 87.54%,
95% not met; bundle 224/243, contract 8/9, statements 655/741,
peers 24/90). Academic gate unchanged.

- Statements: `InterestExpenseNonoperating` and dividend aliases
  added generically, tiered with scope provenance, fail-closed
  ambiguity; portions (operating/nonoperating interest,
  common/preferred/minority dividends) summed only same
  filing/period/unit or scope-labelled, never as totals.
  Audit additions: net income diluted-available, cash including
  discontinued operations / due from banks, debt-and-capital-lease
  and IFRS borrowings, other-PP&E/productive-asset capex.
- Peers widening implemented + faster ingest: lightweight
  `sic_index` table, SEC submissions bulk-zip streaming ingest
  (local file or scoped 2 GiB download cap for that exact URL
  only), parallel bounded per-CIK workers under a shared rate
  limiter (default 8/s, hard max 10/s aggregate), resumable,
  batch commits, peers lookup index-first with stored fallback.
- Corporate actions marking truthful: collected-empty is
  complete with stated reason, not-collected incomplete,
  per-type splits/dividends completeness, bundle/endpoint agree.
- Contract item 3: exact reject records
  `{source, record, field, reason}` standardized everywhere
  including collector CLI dicts and collector sources, counts
  derived from records, schema documented and on `/v1/status`.

## 1.3.0 — 2027-01-01

GOJO fix loop round 3, against frozen denominators (overall
87.54% effective, 95% not met; statements 634/740, peers 21/90,
bundle 194/243, contract 7/9). Academic gate unchanged.

- Statements: 35 generic aliases added across banks/insurers/
  retail/energy/tech (us-gaap/ifrs-full/dei, no issuer overrides);
  latest-FY selection by period end (comparative prior-year and
  Q4/YTD rows never fill annual slots, 52/53-week and transition
  stubs handled), unit-kind discipline (foreign currency labelled,
  never converted/mixed), summed aliases only same
  filing/period/unit with components, alternative scope priority
  with `also_reported`, ambiguous totals fail closed, provenance
  on every fill.
- Peers: new directory-driven bulk submissions collector
  `collect --source peers` (`--dry-run` plan, `--limit`/
  `--max-companies`, `--offset`, `--refresh`, `--delay-seconds`
  floor 0.1s on top of existing download pacing, resumable by
  skipping stored submissions, failure isolation with
  `{code,count,example}` records, candidate-universe definition
  and before/after counts printed). Bundle peers use the widened
  stored universe as before.
- Bundle: facts section complete = snapshot present with
  completeness stated; slot gaps in `gap_reasons` /
  `data.statement_gaps`, `slots_complete` stricter reading kept;
  every section `section_status` consistent with completeness,
  incomplete/unavailable always reasoned, unreadable facts degrade
  to unavailable instead of failing the bundle.
- Contract: standardized reject-reason records
  (`reject_reason_records: [{code,count,example?,field?}]`
  alongside legacy codes/counts, schema on `/v1/status`, unsafe
  examples dropped) across API surfaces; notices/source-unavailable
  failures recorded and surfaced in `/v1/status` and
  `/v1/data/...` responses, not only collector exit.

## 1.2.0 — 2027-01-01

GOJO fix loop round 2, against the readable manifest categories
(identity 300, statements latest FY, filings/evidence 120, prices
330 latest completed session, partitions two-layer, peers 90,
bundle 240+3, contract). Academic gate unchanged.

- Statements: canonical slot registry with tiered generic aliases
  (us-gaap/ifrs-full/dei + exact extension names), summed aliases
  only where no total reported (labelled derived with components),
  conflicting aliases fail closed as ambiguous, latest-FY gate,
  cost AMBIGUOUS/NOT_REPORTED never fills, current assets/liabilities
  explicit N/A for SIC 6000-6999 financials, dividends/repurchase/
  long-term debt conditional N/A, dei shares outstanding served.
  Every slot carries concept/taxonomy/scope/fill provenance.
- Identity: share class extracted only where stated (listing
  Security Name "Class X"/"Series X Preferred", explicit class-title
  fields), source + evidence recorded, never from symbol.
  identity_complete now true when currency/MIC stated and share
  class stated or explicitly unstated with reason;
  incomplete_for_valuation stays true while any identity field is
  unstated. Rule change: explained-unstated class no longer blocks
  academic identity completeness or partition completeness.
- Bundle: complete = all 8 sections present with completeness
  stated; data_complete is the stricter all-sections reading;
  by-design incomplete sections stay false with truthful reasons.
- Peers: same-SIC candidates from stored submissions universe
  (unranked, capped with counts, universe scope stated); widening
  needs submissions ingested for more CIKs.
- CI workflow tests skip with reason when the workflow file is
  absent (owner manual-add), assert content when present.

- Funds: individually bad records quarantined with reason codes,
  rest served flagged incomplete (`reject_reasons` /
  `reject_reason_counts`, counts sum to `rejected`); schema-level
  invalidity and all-quarantined still fail closed with reasons.
- Every collector/entry module loads `.env` on start via the config
  loader (real environment wins), including re-resolving `DATA_DB`;
  collector-first imports no longer crash on a circular import.
- Empty/no-row universe session is incomplete with
  `missing_reason="empty_session_no_price_rows"` (or
  `empty_universe_no_listings`), never `complete=true`.
- Source HTTP errors (e.g. notices 403) are
  `source_unavailable_http_<code>`: stated job status, non-zero
  exit, status surface states the reason; never empty success.
- Reject reasons/counts on ingest, partition, universe, receipt,
  archive-report and status surfaces; two-layer completeness
  (verification vs partition, partitions vs session coverage,
  snapshot integrity vs quarantine) stated separately.

## 1.1.0 — 2027-01-01

GOJO fix loop: evidence-validation and incomplete-partition audits,
field inventory for manifest freezing. Academic gate unchanged
(`valuation_eligible=false`, `live_use_allowed=false`); one exact
decimal `volume`, no integer raw volume.

### Breaking / shape changes

- Partitions with rejected rows, and identity-downgraded partitions on
  re-put/recertify, stay incomplete: 409 by default where previously
  served `complete=true`. Receipt `complete` aggregates all partitions
  for a digest. Gaps completeness can be false with zero unpriced.
- Universe 409 `detail.incomplete_partitions` is a list of partition
  dicts (was int count; top-level count preserved).
- Price rows always carry `provider` (null + reason when unstated)
  and canonical `adjustment_basis` (never null/`"unspecified"`).
- `twelvedata` is now a pinnable HTTP provider (OpenAPI enum).
- Evidence parsers accept more legitimate payloads (BLS unpublished
  `-` values as null+reason, FINRA facility lists and zero-row files,
  listing symbology suffixes, duplicate-row dedupe); blank
  otherlisted `Exchange` is null, never relabelled Nasdaq. Stored
  snapshots built from padded/lowercase `Test Issue` files or
  duplicate listing headers may replay-mismatch until re-ingested.

### Added

- `docs/FIELD-INVENTORY.md`: per-dataset field inventory with types,
  sources, null+reason rules and valuation-dependence marks.

## 1.0.0 — 2027-01-01

Proper package structure: src layout, no scattered root modules.
Behaviour, routes, config and academic scope unchanged.

### Breaking changes

- Import paths move into the `us_equity_data_api` package (below).
  Thin deprecated shims remain at root for `client.py`, `serve.py`,
  `scheduler.py`, `refresh.py`, `ingest.py`, `collect.py` only.
- Commands use module form, e.g. `python -m us_equity_data_api serve`,
  `us-equity-data-api collect --source sec`, tests in `tests/`
  (`python -m unittest discover -s tests`, `python tests/blackbox.py`).
- Docs move to `docs/` (ARCHITECTURE/RELEASE/EVIDENCE/ROADMAP).

| Old | New |
| --- | --- |
| `api.py`, `provenance.py` | `us_equity_data_api.api.routes`, `.api.provenance` |
| `ingest.py`, `collect.py`, `grouped.py` | `collectors.sec`, `collectors.feeds`, `collectors.massive` |
| `market/backfill/dolt/twelvedata/issuer/gaps/universe.py` | `collectors.*` (archive for backfill) |
| `backup.py` | `storage.backup` |
| `verify*.py`, `_verify_common.py` | `verification.*` |
| `config/version/client/scheduler/serve/refresh/accuracy.py` | `us_equity_data_api.*` |
| `from client import DataClient` | `from us_equity_data_api import DataClient` |

## 0.9.0 — 2027-01-01

Universal configuration: one `.env` once, exact fractional volume,
universal client, Twelve Data adapter. Academic purposes, not
production: live_use_allowed=false and valuation_eligible=false
until data rights change.

### Breaking changes

- `volume` on every price row changes type from JSON integer to exact
  decimal string (canonical: no exponent, no trailing fractional
  zeros; `"240"`, `"32543793.168332"`). Fractional provider volumes
  are preserved digit-for-digit, never rounded; negative,
  non-numeric, NaN/Infinity and absurd magnitudes are rejected.
  Consumers must parse volume as Decimal/string, not int. Legacy
  stored integer volumes serve as canonical strings; identity
  backfill migrates them in storage. Normalizer bumped to
  `us-data/0.9.0`; legacy manual-CSV imports whose volume was
  non-canonical (e.g. `240.0`) may fail provenance replay and should
  be re-imported.
- Configuration moves to one `.env` file (see `.env.example`);
  environment variables still override file values.

### Added

- `.env.example` documenting every variable (fake values only),
  stdlib `.env` auto-load on server/entry-point start, name-only
  missing-config errors, `configured_providers` booleans and
  `row_counts` in `/v1/status` and scheduler health (never values).
- `python -m us_equity_data_api serve|collect --source
  sec|massive|twelvedata|all` entry points reading the same `.env`.
- `DataClient.from_env()` universal client (args override env).
- Twelve Data daily collector (`provider=twelvedata`, pinned-only):
  own key from `TWELVE_DATA_API_KEY`, free-tier pacing, provenance,
  adjustment basis unknown, academic scope. Not live-verified; no
  persisted cross-run daily counter (per-run 800-symbol cap).

## 0.8.0 — 2027-01-01

Complete-instructions program: CI/version truth, identity backfill,
CIK-first contract, fresh-price/coverage, adjustment/actions, accuracy
(blocked live), company bundle, operations, academic licence scope.
Academic purposes, not production: live_use_allowed=false and
valuation_eligible=false until data rights change.

### Breaking changes

- `usage_scope` now defaults to `academic` (was `research`), and
  `usage_scopes_allowed` is ordered
  `["academic", "research", "internal"]`. Operators may select
  `research` or `internal` with `DATA_USAGE_SCOPE`; any other value
  falls back to `academic`. `display_rights` stays per source and
  `valuation_eligible=false` / `live_use_allowed=false` are unchanged.
- Ambiguous symbol/share class now returns 409 AMBIGUOUS_SYMBOL with
  candidates instead of serving a silent pick; multi-instrument CIK
  price/action requests without ?symbol=/?instrument_id= return 409
  AMBIGUOUS_INSTRUMENT. Unknown symbol returns 404 UNKNOWN_SYMBOL.
- Partitions containing identity-unenrichable rows are recertified
  incomplete (excluded from complete partitions) after identity
  backfill; share class is null+reason until a source states it.

### Added

- CIK-first routes: GET /v1/companies/{cik}/facts|submissions|profile|
  prices|corporate-actions|bundle plus paginated GET /v1/companies
  (/v1/directory). Symbol routes include resolved CIK + instrument_id.
  Bundle sections each carry completeness/freshness/provenance/
  missing_reason; sector/industry peers inputs only, no ranking;
  macro references with units/frequency/vintage or null+reason.
- Identity join on every price read path and
  `backfill.py --identity [--dry-run] [--report PATH]`: currency/MIC/
  instrument/share-class/CIK only where source states them, conflicts
  recorded, never relabelled, unenrichable rows flagged
  identity_complete=false and listed with missing_reason.
- Fresh-price hardening on existing permitted sources only (no new
  scraper; supervisor permission does not override source terms):
  retry/backoff, rate-limit pacing, idempotent upsert, append-only
  price_revisions with history query, PRICE_STALE_THRESHOLD_DAYS
  (default 4), coverage report explaining 100% of missing symbols
  with reason taxonomy (missing never zero/suspended).
- Adjustment validation: validate_adjusted_series contradictions
  rejected with report, unknown basis never mapped to adjusted,
  corporate-actions accessor per CIK/instrument with provenance.
- GET /v1/scheduler/health: per-collector last/next run,
  success/failure, stale sources, licence envelope.

- `version.py` is the single version source (`__version__`); README
  (corrected from the stale 0.6.0), CHANGELOG and package version are
  asserted to agree by a unit test.
- CI workflow (`.github/workflows/test.yml`): full unit suite
  (offline, no network in unit tests) plus offline blackbox on push
  and pull request, pinned Python 3.12, hash-pinned dependencies
  (`pip install --require-hashes -r requirements.lock`). The workflow
  file must be added manually by the repository owner -- the GitHub
  App cannot push workflow files (403); see README.
- `scheduler.scheduler_health(env=None, state_path=None, now=None,
  states=None)`: per-collector last/next run, success/failure and
  stale sources as a JSON-ready dict for the scheduler health route
  (route wiring is coordinator integration; signature documented in
  the docstring). `Scheduler.health()` / `Scheduler.log_event()`
  added; `structured_log_line()` / `redact_for_log()` emit JSON log
  lines with secrets and PII (keys, tokens, bearer values, emails)
  redacted.
- `backup.restore()` / `backup.verify_backup()` and
  `python backup.py --restore [--overwrite] [--sha256 HEX] BACKUP
  DEST`: verified SQLite restore (integrity + optional digest,
  0600 destination, existing destination refused unless
  `--overwrite`, failed restore never destroys the previous file),
  covered by a round-trip test.
- `accuracy.py`: blocked live runs can now publish an honest report
  (`--json-out` / `--md-out` with `--live-sec`): verdict `BLOCKED`,
  exact blocker, numeric fields null -- never zero, never PASS.
  `python accuracy.py --report-template` prints the publishable
  report skeleton. Live accuracy remains BLOCKED for this release:
  no `DATA_USER_AGENT` contact email was provided, so no live sample
  was run and no accuracy number is claimed (see README).
- `serve.serve_posture(config)`: machine-readable loopback/TLS/
  reverse-proxy posture summary; remote plain HTTP remains refused.
- NOTICE: per-source permission basis, including the price sources
  (DoltHub research candidates, securities-js archive CC BY 4.0 with
  mixed upstream origins, Massive only under the operator's own
  authorization), and the statement that supervisor/institutional
  permission to collect does not override source terms.

### Changed

- TODO (coordinator): changed behaviour from the other slices.

### Fixed

- TODO (coordinator): fixes from the other slices.


## 0.7.0 — 2027-01-01

Contract-hardening release (10-issue fix list). Breaking changes:
`provider` is now required on market/universe reads (422 if omitted);
incomplete partitions are rejected with 409 unless
`include_incomplete=true`; price `volume` is an integer, not a string.

- Missing prices carry `missing_reason`
  (not_in_source/stale_source/no_rows_in_range/unknown) and explicit
  `source_last_available_date`; missing is never zero or suspended.
- Price rows carry currency (+basis/reason), exchange MIC,
  share class (null+reason when unstated, never inferred), and a
  documented local instrument ID (not FIGI/ISIN/CUSIP).
- `adjustment_basis` raw/adjusted/unknown stamped from source
  metadata, never inferred; corporate-actions validation flags
  split/dividend inconsistencies without correcting data.
- `accuracy.py` cross-checks stored data against an independent
  reference file (JSON+Markdown error report, tolerances, templates);
  live SEC mode refuses without a real `DATA_USER_AGENT` contact.
- Typed rows: `open` required or null + `open_null_reason`; integer
  `volume` validated at ingest.
- `provider=combined` only when explicitly requested, with
  `providers_included` and per-row provider; no cross-provider dedup.
- Licence fields on responses: `usage_scope` (research default;
  academic/internal allowed), `display_rights` per source,
  `valuation_eligible=false`, `live_use_allowed=false`.
- `serve.py`: loopback default; non-loopback plain HTTP refused
  unless TLS cert/key configured or reverse-proxy acknowledgement set.
- New CIK-keyed filings contract `GET /v1/companies/{cik}/filings`
  alongside symbol-keyed routes.
- Provenance envelope on every data response: source URL(s),
  retrieved_at, freshness, completeness, content hash, missing reason.


### Fixed

- Filing history truncation: `filings.files` archived submissions
  pages are now followed at ingest (each page stored verbatim as a
  `submissions-archive` snapshot, identity bound to the issuer CIK),
  merged with `filings.recent` deduplicated by accession number, and
  served by `/v1/issuers/{symbol}/filings` with
  `history_complete` / `archive_pages_missing` labelling when a page
  was never ingested. Archive references are validated (own-CIK name,
  no duplicates, sane ranges/counts) before collection follows them;
  duplicate pages never duplicate rows, non-empty recent values are
  never overwritten by an archive page, and amendments are kept
  alongside originals rather than replacing them. Filing collection
  (`collect.py` insiders/holdings/exposure) scans the full merged
  history and reports missing archive pages as failures.
- Competing cost concepts: new generic `statement_facts` selection
  decides canonical `cost_of_revenue` per annual period from
  `CostOfRevenue` / `CostOfGoodsAndServicesSold` candidates by
  entity, exact period and unit, filing completeness (a partial
  amendment never replaces a fuller original), and reconciliation
  (`revenue - cost = gross profit` in the same filing). It never
  selects by magnitude, tag preference, or issuer. Distinct values
  that cannot be separated fail closed as `AMBIGUOUS` with no
  selected value; rejected candidates keep their reasons, and
  order-of-magnitude reconciliation misses are flagged
  `SUSPECTED_SCALE_ERROR` (flagged, never rescaled). The income
  statement response carries these decisions under `selections`
  alongside the verbatim raw concepts.
- Company Facts validation now rejects malformed accession numbers,
  non-date period/filed stamps, inverted periods, and empty forms at
  ingest instead of storing them for downstream consumers to trip on.

## 0.6.0 — 2027-01-01

Architecture release: data acquisition and data delivery are separated
completely. Background workers scrape once; the API serves stored,
verified, freshness-labelled data repeatedly and never scrapes on
request. See ARCHITECTURE.md for the design, worker/schedule tables,
performance targets, and the staged roadmap.

### Added

- Parallel collection: `refresh.py` runs independent provider jobs
  concurrently (bounded by `REFRESH_PARALLEL`, default 4, validated
  1..16), sequential within a provider so rate limits hold. One job
  failing or timing out never stops the others; `refresh-status.json`
  records per-job group and duration, still written atomically.
- Built-in scheduler (`scheduler.py`): daemon loop, `--once`, and
  `--list`/`--dry-run`. News 5m, SEC filings check 15m (configured
  symbols; no EDGAR current-filings collector yet), corporate actions
  and feeds 6h, directory/listings daily, prices after US market close
  (weekdays, America/New_York, `SCHEDULER_MARKET_CLOSE`, default
  16:30 ET), historical incremental and integrity verification daily.
  Per-job enable/cadence environment overrides, no self-overlap,
  exponential failure backoff, persisted state in
  `scheduler-status.json`, graceful SIGTERM/SIGINT, single-daemon lock.
- Freshness-labelled serving: authenticated `GET /v1/status` (per
  dataset/identity last attempt, last success, age, and
  fresh/stale/failed/never status; market batch summary; Massive
  display-rights hiding preserved) and a `freshness` block on dataset
  and market responses. Per-dataset max-age defaults match the
  schedule and are environment-overridable
  (`FRESHNESS_MAX_AGE_<DATASET>`, `FRESHNESS_MAX_AGE_SECONDS`). A
  failed collector never breaks reads: last verified data is served
  labelled stale/failed.
- `ARCHITECTURE.md`: scrape-once-serve-repeatedly design, worker and
  refresh tables, performance targets (labelled as targets), evidence
  and freshness contract, and Stage 2 triggers for
  PostgreSQL/Valkey/Parquet (adopt only when multi-writer/multi-host,
  measured cache need, or archive size demands it).
- Docker image now ships `scheduler.py` and `verify_sources.py`;
  Compose gains an opt-in `scheduler` profile service sharing the
  store volume.

### Changed

- SQLite runs in WAL mode with `busy_timeout=30000` and
  `synchronous=NORMAL` so parallel writers and API readers coexist;
  schema creation is race-safe on a fresh database.
- Verified-read cache no longer deep-copies whole documents on a hit
  (body hash binds the content; JSON is re-parsed), and ticker
  resolution uses a digest-keyed index. Local benchmark medians are
  recorded in RELEASE.md.
- Normalizer stays `us-data/0.5.0`: parsing/normalization did not
  change in this release, so stored evidence stamps remain accurate.

### Breaking changes

- None to existing response fields: `freshness` is additive, and
  `/v1/status` is a new endpoint. `refresh-status.json` per-job entries
  gain `group` and `duration_seconds`, and a spawn failure is recorded
  as returncode `"error"` instead of crashing the cycle.

## 0.5.0 — 2027-01-01

Security and sharing release. Fixes the twelve Medium findings (S-01..S-12)
of the 0.4.1 security audit (2027-01-01) and prepares the package for use by
other people: code licence, data-rights notice, and no redistributed
provider data.

### Audit fixes

- S-01: authenticated work is bounded — SQL pagination, capped date ranges
  and offsets, rate/concurrency limits, and no whole-document re-verification
  on every read.
- S-02: `/healthz` is DDL-free and reports 503 when the database is missing
  instead of creating it; read paths use a read-only connection; the
  database file is created with restrictive permissions.
- S-03: display-rights gates apply on every read path — dataset allowlist on
  `/v1/data/{dataset}/{key}`, source-based rights checks including receipts,
  and parsed-hostname comparison instead of substring matching.
- S-04: provenance is bound to the actual bytes — source host validated per
  dataset at ingest, actual revision/digest and normalizer version
  (`us-data/0.5.0`) stored, older-than-current partitions rejected, and
  evidence labelled honestly as internal consistency, not origin
  authentication.
- S-05: key hygiene — `DATA_API_KEY` must be at least 32 characters,
  throttling added, clients and verify scripts refuse non-loopback plain
  `http://` base URLs, and server-supplied receipt/ref URLs get a
  same-origin check before any authenticated request follows them.
- S-06: supply chain pinned — `requirements.lock` carries SHA-256 hashes
  (install with `--require-hashes`), the Docker base image is digest-pinned,
  GitHub Actions are pinned to commit SHAs, and `requirements.txt` pins
  `lxml==6.2.1` to match the lock.
- S-07: parser and memory limits — streamed downloads with byte counters,
  file/row/node caps, quadratic scans fixed, and retention bounds.
- S-08: stored values validated — URL scheme/host allowlists, symbol/name/
  currency checks, magnitude bounds, spreadsheet-formula escaping in CSV
  output, and identity binding inside documents (BLS series, archive symbol,
  filing CIK).
- S-09: completeness and atomicity — incomplete partitions are flagged
  instead of silently certified, multi-partition refreshes are atomic or
  clearly marked partial, total-count checks on paginated feeds, and
  per-partition certification checks.
- S-10: `verify_sources.py` is copy-then-verify by default and never writes
  the live database; writing `verified_batches` to the live database now
  requires the explicit `--certify` flag.
- S-11: the production image copies an explicit list of runtime modules
  only — no tests, blackbox, or verify scripts.
- S-12: licensing — MIT `LICENSE` for the code, `NOTICE` covering every data
  source and its terms, and the `evidence/` directory of derived provider
  data removed from the repository (see breaking changes).

### Breaking changes

- Universal naming: market rows carry `valuation_eligible` (always
  `false` for research-candidate prices). The package is consumer-neutral:
  any application can integrate over the HTTP API.

- `DATA_API_KEY` shorter than 32 characters is refused; generate a fresh key
  (see README.md) instead of reusing a short one.
- `/healthz` returns 503 when the database file is missing (it no longer
  creates the database as a side effect).
- Ingest validates the source host per dataset; snapshots whose source URL
  does not match the expected host are rejected.
- `/v1/data/{dataset}/{key}` enforces a dataset allowlist and rights checks;
  previously readable unlisted datasets now return an error.
- Pagination `offset` and market date ranges are capped; oversized requests
  return 422 instead of scanning unbounded data.
- Rate limits apply to authenticated routes; clients must back off on 429.
- `evidence/` is removed from the repository. It contained derived provider
  data that must not be redistributed; the 0.4.1 measurements it supported
  are summarised in RELEASE.md and retained privately by the author.
- `retrieved_at` may now be `null` when the true retrieval time is unknown;
  a separate `stored_at` records when the snapshot was written locally.
- `all_observations` (internal provenance helper) changed signature; it is
  not a public API, but anything importing it must be updated.
- Incomplete partitions are flagged in responses instead of being presented
  as certified complete data.

## 0.4.1 — 2027-01-01

Private research package as audited: SEC EDGAR, Treasury, BLS, Federal
Reserve, Nasdaq Trader, FINRA, DoltHub, securities-js archive, Apple issuer
notices, optional Massive grouped feed, and optional local NewsPulse
signals, served from SQLite behind a single bearer key. Measured on the
2026-12-31 session: 12,633 of 13,257 listed symbols matched a daily price
(95.29%), 624 missing; historical archive stopped 2026-07-06. No code
licence or data-rights notice; not ready for public or production use.
