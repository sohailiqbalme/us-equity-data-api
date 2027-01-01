# US Equity Data API

A small, self-hosted API that collects US equity reference and market data
from public sources into a local SQLite database and serves it over HTTP
with provenance (source, retrieval/storage time, and SHA-256 digest) on
every response.

- Repository: https://github.com/sohailiqbalme/us-equity-data-api
- Version: 1.4.0 (single source: `src/us_equity_data_api/version.py`; see [CHANGELOG.md](CHANGELOG.md))
- Licence: MIT for the code (see [LICENSE](LICENSE)); data rights are
  separate and covered in [NOTICE](NOTICE)
- Scope: academic use by default (`usage_scope=academic`;
  `DATA_USAGE_SCOPE` may select `research` or `internal` -- see
  Data rights). **Not investment advice, not an official market
  record, and not a production data service.**
- Architecture: acquisition and delivery are separate — background
  workers scrape once, the API serves stored verified data repeatedly
  and never scrapes on request. See [ARCHITECTURE.md](docs/ARCHITECTURE.md).

## What it is / is not

It **is**:

- A collector + local store + read-only HTTP API for one private host.
  Sources include SEC EDGAR (company submissions, Company Facts, ticker
  directory, insider/institutional filings), US Treasury yields, BLS macro
  series, Federal Reserve feeds, Nasdaq Trader symbol directories and
  notices, FINRA short-sale volume files, DoltHub daily price/action
  candidates, the securities-js historical archive, Apple issuer dividend
  notices, an optional Massive grouped daily feed (your own account and
  authorization required), and optional local NewsPulse signals.
- Provenance-first: stored raw source bytes are kept by digest, responses
  identify their origin and completeness, and incomplete partitions are
  flagged instead of presented as complete. Provenance proves internal
  consistency (the served data replays from the stored bytes), **not**
  origin authentication — it cannot prove a source really sent those bytes.

It **is not**:

- A source of licensed, display-ready market prices. DoltHub and archive
  prices are research candidates only (see [NOTICE](NOTICE)).
- Complete or accuracy-validated. Measured limits are below.
- A multi-user or internet-facing service. It has one shared bearer key,
  speaks plain HTTP, and is designed for loopback / a private host.
- Investment advice or a trading system. It returns data with evidence;
  any analysis or decision is yours.

This repository ships code, tests, and documentation only — **no database
and no collected provider data**. You collect your own data, under each
source's terms, with your own SEC contact email and your own generated API
key. Do not redistribute data you collect unless the source's terms allow
it.

## Requirements

- Python 3.12, SQLite, and `curl` on Linux or macOS, **or** Docker with
  Compose.
- A real contact email for SEC requests (SEC fair-access policy requires a
  declared contact for automated access).

## Install (local)

```sh
git clone https://github.com/sohailiqbalme/us-equity-data-api.git
cd us-equity-data-api
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --require-hashes -r requirements.lock
python -m pip install --no-deps .
```

`requirements.lock` pins exact versions with SHA-256 hashes;
`--require-hashes` makes pip refuse any artifact that does not match.

## Configure once: one `.env` file

Copy the example once, fill in your own values, and every entry point
(server, collectors, client) reads it automatically — no interactive
prompts, ever. Real environment variables override `.env` values.

```sh
cp .env.example .env
# edit .env: DATA_API_KEY (generate: python3 -c "import secrets; print(secrets.token_hex(32))"),
# DATA_USER_AGENT="Your Project Name you@example.com"  (your real email, SEC fair access)
# optional: MASSIVE_API_KEY, TWELVE_DATA_API_KEY (your own accounts)
python -m us_equity_data_api serve            # API on DATA_HOST:DATA_PORT (loopback default)
python -m us_equity_data_api collect --source sec|massive|twelvedata|peers|all
```

`.env.example` documents every variable with fake values only; `.env`
is git-ignored and must never be committed or shared. Missing required
configuration fails at startup with one error listing the missing
variable **names** only, never values. Optional providers without keys
stay disabled and report `configured_providers: false` in
`GET /v1/status` (booleans only, never key values).

Consuming code uses the universal client, configured from the same
environment:

```python
from client import DataClient
client = DataClient.from_env()   # DATA_API_KEY / DATA_BASE_URL / DATA_HOST / DATA_PORT
```

Constructor arguments override the environment for tests. Provider
pinning and fail-closed identity/incomplete behaviour are preserved.

## First collect

A fresh install has no data; collect some before serving. These commands
use public data and need no provider API keys (your `DATA_USER_AGENT` must
be set for SEC requests):

```sh
python -m us_equity_data_api.collectors.sec AAPL --year 2025          # SEC directory, submissions, facts, Treasury
python -m us_equity_data_api.collectors.feeds listings nasdaq          # Nasdaq symbol directory
python -m us_equity_data_api.collectors.feeds listings other           # other-exchange symbol directory
python -m us_equity_data_api.collectors.feeds notices nasdaq           # Nasdaq corporate-action notices
python -m us_equity_data_api.collectors.feeds feeds                    # Treasury/BLS/Fed and other fixed feeds
python -m us_equity_data_api.collectors.issuer                           # issuer notices (Apple dividend history)
python -m us_equity_data_api.collectors.dolt                             # latest completed DoltHub session
python -m us_equity_data_api.verification.sources_check                   # verify stored bytes (copy-then-verify)
python -m us_equity_data_api.collectors.universe 2026-12-31 combined coverage.csv   # coverage report for a session
```

Notes:

- `python -m us_equity_data_api.collectors.dolt YYYY-MM-DD` fetches one named session plus month-to-date
  action records and replaces that month partition. The provider can lag;
  compare observation dates with the expected session yourself. Running a
  past date replaces later month data, so use a separate `DATA_DB` if you
  need to preserve it.
- `verify_sources.py` verifies a **copy** of the database and never writes
  the live one. When upgrading a 0.3 database, back it up first, then run
  `python -m us_equity_data_api.verification.sources_check --certify` to register the old batches as
  verified in the live database (that flag is the explicit write path).
- Use `provider=combined` for merged coverage/market results; the default
  provider on older routes remains `archive` for compatibility. The
  combined view returns source candidates without choosing a price.

More collectors:

```sh
python -m us_equity_data_api.collectors.sec MSFT JPM CAT --year 2025 --year 2026
python -m us_equity_data_api.collectors.feeds funds US
python -m us_equity_data_api.collectors.feeds macro cpi            # also: core-cpi, unemployment
python -m us_equity_data_api.collectors.feeds news fed
python -m us_equity_data_api.collectors.feeds insiders 320193 --limit 3    # issuer CIK
python -m us_equity_data_api.collectors.feeds exposure 320193              # issuer CIK
python -m us_equity_data_api.collectors.feeds holdings 1067983             # manager CIK
python -m us_equity_data_api.collectors.feeds signals AAPL                 # needs local NewsPulse on port 8080
```

Recent submissions may rotate; unknown or ambiguous documents fail closed.
Discover keys with `/v1/catalog?dataset=holdings` and read rows with
`/v1/data/holdings/{key}`. Other examples: `/v1/data/listings/nasdaq?symbol=AAPL`,
`/v1/data/macro/cpi`, `/v1/stocks/AAPL/statements/income` (also `balance`,
`cash`). Keep filings, issuer payment dates, and ex-dates separate — a
notice publication time is not an effective date.

### Historical archive and market data

```sh
python -m us_equity_data_api.collectors.archive 2017 2018 2019 2020 2021 2022 2023 2024 2025 2026
python -m us_equity_data_api.collectors.universe 2026-12-31 archive coverage.csv
python -m us_equity_data_api.collectors.market AAPL MSFT --year 2025 --year 2026
python -m us_equity_data_api.storage.backup verified-backup.sqlite
```

Backfill uses a single public ZIP from securities-js (or
`python -m us_equity_data_api.collectors.archive --zip PATH YEARS...` for an existing download). Exit
code 2 means some files were missing or invalid; valid partitions remain
available — review the log before drawing conclusions. Read
`/v1/universe/2026-12-31` for the coverage summary and
`/v1/stocks/AAPL/market/prices?start=2025-01-01&end=2025-12-31` or
`/v1/stocks/AAPL/market/actions` for rows (page with `offset`/`limit`;
both are capped). A CIK identifies an issuer, not a share class; never
merge prices across share classes, and never carry the archive forward —
it stopped on 2026-07-06.

Archive credit: securities-js/market-data,
https://github.com/securities-js/market-data, under CC BY 4.0
(https://creativecommons.org/licenses/by/4.0/). See [NOTICE](NOTICE) for
the full data-rights picture.

### Manual CSV imports

Import a permitted complete historical CSV per ticker; each successful
import replaces the current series. Provide a public citation URL without
secrets. Prices are raw daily USD bars; split value means new shares per
old share; dividend value means USD per share.

```text
symbol,currency,date,open,high,low,close,volume
symbol,ex_date,type,value
```

```sh
python -m us_equity_data_api.collectors.feeds prices AAPL --file bars.csv --source "$PRICE_SOURCE_URL"
python -m us_equity_data_api.collectors.feeds actions AAPL --file actions.csv --source "$ACTION_SOURCE_URL"
```

Read them back at `/v1/data/prices/AAPL` and `/v1/data/actions/AAPL`.
Never treat missing prices as zero or assume bars are adjusted.

### Optional Massive feed

Only with your own Massive account and authorization: set
`MASSIVE_API_KEY` and `MASSIVE_AUTHORIZED=yes` in the collector
environment, then `python -m us_equity_data_api.collectors.market --massive 2026-12-28 2026-12-31` for
completed days (requests are spaced 12.2 s apart; weekends are skipped,
holidays are yours to check). Serving with `provider=massive` additionally
requires your own display permission recorded as
`MASSIVE_DISPLAY_AUTHORIZED=yes`. These flags record your assertion; they
cannot grant rights. Verify endpoint entitlements before use.

## Run the API (loopback)

```sh
export REQUIRED_DATA="directory:US,submissions:0000320193,facts:0000320193"
python -m us_equity_data_api.serve   # loopback by default; see TLS below
```

Keep the server and the consuming backend on the same private host. Every
route except `GET /healthz` requires the bearer key:

```sh
curl -fsS -H "Authorization: Bearer $DATA_API_KEY" http://127.0.0.1:8090/readyz
curl -fsS -H "Authorization: Bearer $DATA_API_KEY" http://127.0.0.1:8090/v1/catalog
```

Behaviour to know:

- Without a valid `DATA_API_KEY` (missing or under 32 characters) the
  service fails closed with HTTP 503 on authenticated routes.
- `/healthz` is public liveness, but returns **503 until a database
  exists** — collect data first; it never creates the database.
- `/readyz` checks fetch status and age for `REQUIRED_DATA` only. A recent
  fetch can contain old observations; check reporting/publication dates
  separately.
- Rate limits apply; back off on HTTP 429.
- `GET /v1/status` lists every dataset/identity with last attempt, last
  success, age, and `fresh`/`stale`/`failed`/`never` status. Dataset
  and market responses carry a `freshness` block. If a collector fails,
  reads keep serving the last verified data, labelled stale/failed.
- The bundled `openapi.json` describes the routes; live `/docs` and
  `/openapi.json` are behind authentication.

## Docker Compose

```sh
export DATA_API_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export DATA_USER_AGENT="Your Project Name you@example.com"
docker compose up -d --build
docker compose exec api python -m us_equity_data_api.refresh    # first collect inside the container
curl -fsS http://127.0.0.1:8090/healthz
```

An optional background collector daemon is available behind a Compose
profile (disabled by default): `docker compose --profile scheduler up -d`
runs `scheduler.py` sharing the store volume with the API.

Compose publishes the port on loopback only, runs with a read-only root
filesystem, no capabilities, and resource limits; the database lives on
the `store` volume at `/data`. The container cannot reach a host NewsPulse
via loopback — run that adapter natively. `/healthz` stays 503 until the
first collect creates the database, so the container reports unhealthy
until then; that is expected on a fresh volume.

## Refresh scheduling

Two ways to keep data current; both keep acquisition separate from
delivery, so API reads never wait for scraping.

**Built-in scheduler (recommended for a continuously updated store):**

```sh
python -m us_equity_data_api.scheduler --list   # show jobs, cadence, last/next run; runs nothing
python -m us_equity_data_api.scheduler --once   # run due jobs once and exit
python -m us_equity_data_api.scheduler          # daemon loop (SIGTERM/SIGINT stop cleanly)
```

Default schedule: news every 5 minutes, SEC filings check every
15 minutes (configured symbols), corporate actions and feeds every
6 hours, directory/listings daily, prices after US market close
(weekdays, America/New_York, `SCHEDULER_MARKET_CLOSE` configurable,
default 16:30 ET), historical incremental and integrity verification
daily. Each job can be disabled with `SCHEDULER_<JOB>=no` and
re-cadenced with `SCHEDULER_<JOB>_INTERVAL_SECONDS`; jobs never overlap
themselves, failures back off exponentially, and state persists in
`scheduler-status.json` next to the database. There is no EDGAR
current-filings feed collector yet, so the filings job re-checks the
configured symbols — statements update when their filings change.

**One-shot cycle (cron/systemd timer friendly):**

```sh
python -m us_equity_data_api.refresh
```

Independent provider jobs run concurrently (bounded by
`REFRESH_PARALLEL`, default 4); jobs for the same provider stay
sequential so provider rate limits hold, and one job failing never
stops the others. It locks one cycle per database, records per-job
results in `refresh-status.json`, and returns nonzero on failures.
`SYMBOLS` defaults to `AAPL`; space-separated `ISSUER_CIKS`,
`MANAGER_CIKS`, and `NEWS_SYMBOLS` enable optional collectors.
Scheduled refresh enables DoltHub by default (`DOLT_DAILY=no` disables
it), `APPLE_NOTICES=yes` enables the issuer feed, and `ARCHIVE_BULK=yes`
or `ARCHIVE_SYMBOLS="AAPL MSFT"` enables archive updates (previous and
current calendar years plus event snapshots). Failed network fetches
retain prior data and update job status, so the API keeps serving the
last verified data with a stale/failed freshness label. Plan disk
capacity before large imports — raw source bytes are retained by
digest.

Back up with `python -m us_equity_data_api.storage.backup PATH` (SQLite online backup, source opened
read-only, destination created `0600`, SHA-256 printed). Restore with
`python -m us_equity_data_api.storage.backup --restore BACKUP DEST` (add `--sha256 HEX` with the
digest printed at backup time, and `--overwrite` only to replace an
existing destination; the restored copy is integrity-checked before it
replaces anything). Backups are not encrypted; protect them like the
database. Scheduler health data (last/next run per collector,
success/failure, stale sources) is available to code as
`scheduler.scheduler_health()`; the HTTP health route wiring is
documented in that function's docstring.

## Verify and test

```sh
python -m unittest discover -s tests -v        # unit tests (offline)
python tests/blackbox.py           # offline end-to-end checks, disposable DB and key
python -m us_equity_data_api.verification.verify             # smoke test after ingesting AAPL + Treasury 2025
python -m us_equity_data_api.verification.sources_check     # replay stored bytes against a copy of the DB
```

With the service running and the same key in your environment:

```sh
python -m us_equity_data_api.verification.combined 2026-12-31 new-evidence   # session sweep + gap inventory
python -m us_equity_data_api.verification.market_check                             # 2026 year-end archive sweep
```

CI: `.github/workflows/test.yml` runs the full unit suite (offline --
no network in unit tests; live paths are mocked and the SEC live check
refuses without a real contact) plus the offline blackbox on push and
pull request, on pinned Python 3.12 with hash-pinned dependencies
(`pip install --require-hashes -r requirements.lock`). **The workflow
file must be added/updated manually by the repository owner** (GitHub
UI, or a token with the workflows permission): the GitHub App used for
automated pushes cannot push workflow files and gets a 403, so a green
local suite does not by itself mean CI is running. Until the owner
adds it, the two workflow-content tests skip with that reason (so the
pushed-repo suite stays green); when the file is present they assert
its content as before.

Accuracy status (1.4.0): **no live result published; live accuracy
checking is out of scope for this academic release.** The cross-check
tool (`python -m us_equity_data_api.accuracy`) works offline against an independent
reference file and writes a JSON/Markdown error report; its offline
mode is exercised against synthetic test fixtures, which are not
accuracy evidence, so no sample size or error statistic is claimed.
Report skeleton: `python -m us_equity_data_api.accuracy --report-template`; reference
file templates: `python -m us_equity_data_api.accuracy --template csv|json`. Operators
who choose to run a live check set their own `DATA_USER_AGENT` in
their own environment (never committed), per SEC fair-access rules.

`DATA_BASE_URL` can point the verify scripts at another address, but they
refuse plain `http://` to non-loopback hosts and only follow
server-supplied receipt URLs that stay on the same origin under `/v1/`.
`python tests/blackbox.py --live` runs the extended checks against a copy of
your collected database (populate AAPL, Treasury 2025, feeds, insiders,
exposure, and holdings first); `--live --audit --combined --gaps` adds the
historical, combined, and FINRA gap checks and needs those inputs present
— in particular the gap checks only run with `--gaps`, and they assert the
measured 2026-12-31 baseline, so a later provider refresh may not
reproduce them. Gap investigation commands:

```sh
python -m us_equity_data_api.collectors.gaps 2026-12-31 --folder diagnostics
python -m us_equity_data_api.collectors.previous_session 2026-12-31 2026-12-30 diagnostics
```

(substitute the actual previous trading session, accounting for closures;
`/v1/universe/2026-12-31/gaps?limit=1000` returns 409 on a directory-date
mismatch).

## Measured limits (read before trusting any number)

From the 0.4.1 session of 2026-12-31 (summarised in
[RELEASE.md](docs/RELEASE.md); the underlying derived-data evidence files are
not redistributed with this repository):

- **95.29% matched**: 12,633 of 13,257 listed symbols had a daily price
  for 2026-12-31; **624 were missing** (including 8 ETFs). The denominator
  includes ETFs, units, warrants, and rights, and excludes OTC securities
  and historical delistings.
- The historical archive **stopped on 2026-07-06**. Never carry it forward
  or treat its last row as current.
- **Presence is not accuracy.** A matched price means a row exists; price
  accuracy against an official source was **not validated**, adjustment
  basis and corporate-action completeness are unconfirmed, and multiple
  sources can describe the same action — do not sum figures across feeds.
- Missing means no matching session row. It does not establish a
  suspension, no trading, a zero price, or a specific provider failure.
- Full US production coverage failed; this is a research tool. See
  [RELEASE.md](docs/RELEASE.md) for release blockers and [EVIDENCE.md](docs/EVIDENCE.md)
  for the evidence contract, and [ROADMAP.md](docs/ROADMAP.md) for integration
  guidance.

## Data rights (summary)

The MIT licence covers the code only and grants no data rights. Each
source keeps its own terms: SEC EDGAR, US Treasury, BLS, Federal Reserve,
Nasdaq Trader, FINRA, DoltHub `post-no-preference/stocks` (research
candidates only; provenance and redistribution rights unconfirmed),
securities-js/market-data (CC BY 4.0, credit required, mixed upstream
origins), Apple's investor-relations page, Massive (only with your own
authorization and display rights), and local NewsPulse signals. Collect
your own data with your own SEC contact and your own generated key; do
not redistribute collected provider data. Supervisor or
institutional permission to collect data for a project does **not**
override any source's own terms, rate limits or display rights.
`display_rights` is per source, and `valuation_eligible=false` /
`live_use_allowed=false` on every response until rights change.
Full details: [NOTICE](NOTICE).

## Security notes

- Bind loopback (or a private interface) only. The API is plain HTTP with
  a single shared bearer key — there are no per-user accounts, scopes, or
  revocation. If remote access is unavoidable, put a TLS-terminating
  reverse proxy in front, restrict who can reach it, and treat the key
  like a password.
- Generate the key with `secrets.token_hex(32)` (above); minimum length is
  32 characters. Rotate it by changing the environment on server and
  client together. Never commit it, paste it into issues, or copy an
  example key.
- Clients and verify scripts refuse non-loopback `http://` base URLs so
  the key is not sent in clear text to a remote host.
- Protect the database and backups: they contain collected provider data.
  Keep them out of Git (`.gitignore` covers the common patterns) and off
  shared drives.
- Environment variables are visible via `docker inspect` and `/proc` to
  anyone with host access; that is another reason to keep the host private.

## Scope and disclosure

This is a universal, self-hosted research tool: anyone can run it for
their own US equity research and analysis, and any consuming application
can integrate with it over the HTTP API. It was developed, audited and
fixed with AI assistance. Nothing it returns is investment advice, and
its output must not be presented as an official market record.

## Source references

- SEC EDGAR APIs: https://www.sec.gov/search-filings/edgar-application-programming-interfaces
- SEC fair access: https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data
- Nasdaq Trader symbol directories: https://www.nasdaqtrader.com/trader.aspx?id=symboldirdefs
- Treasury XML feed: https://home.treasury.gov/treasury-daily-interest-rate-xml-feed
- BLS developers: https://www.bls.gov/developers/
- Federal Reserve feeds: https://www.federalreserve.gov/feeds/press_all.xml
- DoltHub database: https://www.dolthub.com/repositories/post-no-preference/stocks
- Historical archive: https://github.com/securities-js/market-data (CC BY 4.0)

## Contract notes (1.4.0)

- Market/universe reads require a pinned `provider` parameter;
  `provider=combined` is explicit-only and lists `providers_included`.
  Incomplete partitions return 409 unless `include_incomplete=true`.
- Price rows are typed: exact decimal-string `volume` (fractional
  volumes such as Massive's are preserved digit-for-digit, never
  rounded; integer volumes read `"240"`), `open` or null +
  `open_null_reason`, currency/exchange MIC/instrument ID (null +
  reason when unstated), `adjustment_basis` raw/adjusted/unknown,
  `missing_reason` and `source_last_available_date` for gaps.
- Every data response carries provenance (source URL, retrieved_at,
  freshness, completeness, content hash) and licence fields
  (`usage_scope`, `display_rights`, `valuation_eligible=false`,
  `live_use_allowed=false`). `usage_scope` defaults to `academic`
  (changed from `research` in 0.8.0; `DATA_USAGE_SCOPE` may select
  `research` or `internal`). Academic/research/internal use only;
  no live use until display rights are granted per source.
- Filings: `GET /v1/companies/{cik}/filings` is the clean CIK-keyed
  contract; symbol-keyed routes remain for compatibility.
- Peers inputs: the bundle's `sector_industry.peers_inputs` includes
  `same_industry_candidates` — exact same-SIC companies found in the
  stored submissions snapshots, joined to the directory, sorted by
  CIK with no ranking or scoring. The directory carries no SIC, so
  candidates cover only the ingested universe, not all listed
  companies; `candidate_universe` in the response states that scope
  with counts (including directory companies with no stored
  submissions, which cannot be classified). To widen the candidate
  set, ingest submissions for more CIKs with the resumable,
  directory-driven bulk collector:
  `python -m us_equity_data_api collect --source peers --dry-run`
  (plan only), then `--limit 500` batches (stored submissions are
  skipped, so rerunning resumes; `--offset`, `--refresh`,
  `--delay-seconds` >= 0.1). Candidate universe = directory CIKs
  with a stored submissions snapshot carrying an SIC code; the
  command prints that definition with before/after counts. A full
  ~10k-CIK universe takes hours at SEC fair-access pacing — batch
  it. See `docs/FIELD-INVENTORY.md` §8.
- Serving: `python -m us_equity_data_api.serve` binds loopback. Remote serving requires
  TLS (`DATA_TLS_CERT` + `DATA_TLS_KEY`) or a TLS-terminating reverse
  proxy acknowledged via
  `DATA_REVERSE_PROXY_ACK=tls-terminating-reverse-proxy`;
  non-loopback plain HTTP is refused.
- Accuracy: `python -m us_equity_data_api.accuracy --help` cross-checks stored data
  against an independent reference file and writes an error report;
  live SEC checks are out of scope for this academic release; see
  "Accuracy status" under Verify and test.
- Prices by CIK (manifest category 4, 330 fields): prices are as of
  the latest completed session, not an intraday or carried-forward
  quote. A CIK identifies an issuer, not an instrument: when a CIK
  has several instruments, `symbol=` (or `instrument_id=`) is
  **required** on `GET /v1/companies/{cik}/prices` — without a
  selector the API returns 409 `AMBIGUOUS_INSTRUMENT` with the
  candidates and never picks one silently. The same rule is in the
  bundled `openapi.json` description for that route. Manifest
  scoring categories are recorded in `docs/FIELD-INVENTORY.md` §18.
- `sources_check` disk space: verification copies the whole database
  to a private temporary file (SQLite backup API) and verifies the
  copy, so the temp filesystem needs free space of at least roughly
  the database size, plus headroom for the verification writes into
  the copy. If the default temp directory is small or a tmpfs, point
  `TMPDIR` at a filesystem with room, e.g.
  `TMPDIR=/path/with/space python -m us_equity_data_api.verification.sources_check`.
  The copy is removed when the run finishes; the live database is
  not written unless `--certify` is given.
- Normalizer version and re-ingest: the current normalizer is
  `us-data/0.9.0` (`NORMALIZER` in
  `src/us_equity_data_api/collectors/sec.py`), stamped into every
  snapshot/batch at ingest; responses report the stored value, and
  pre-migration rows report `us-data/legacy`. Provenance replay
  re-parses the stored raw bytes with the current code, so after a
  validation/parser change, previously stored data can fail replay
  (a replay exception or a row mismatch in `sources_check` / a
  verified read). That failure is fail-closed by design — do not
  edit stored bytes to make it pass. Re-ingest the affected
  dataset/partition from its source under the new code (and a bumped
  normalizer version when normalization/validation semantics
  change); until then the affected data may fail verification or be
  withheld rather than served as verified.

- Reject reasons (1.3.0): every reject surface carries the triple
  `reject_reasons` (sorted codes), `reject_reason_counts`
  (`{code: count}`) and `reject_reason_records`
  (`[{code, count, example?, field?}]`, safe locators only, never
  raw payloads/secrets); schema also on `GET /v1/status` as
  `reject_reason_record_schema`.
- Source unavailable (1.3.0): a failed collector attempt (e.g.
  notices HTTP 403) is recorded and surfaces in the API —
  `source_unavailable` on `/v1/status` entries and top level, and
  on `/v1/data/{dataset}/{key}` (404 with
  `error_code=SOURCE_UNAVAILABLE` when nothing is stored; stale
  snapshots served flagged incomplete). Never a silent empty.
- Bundle facts (1.3.0): the facts section is complete when the
  snapshot is present with completeness stated; unreported or
  ambiguous statement slots are listed in `gap_reasons` /
  `data.statement_gaps` with `data.slots_complete=false`, not
  hidden and not fabricated. `data_complete` remains the stricter
  all-sections reading.
- Statements (1.3.0): wider generic alias registry (banks,
  insurers, retail, energy, tech; us-gaap/ifrs-full/dei),
  latest-FY period selection by period end (comparatives and
  Q4/YTD never mistaken for the annual period), unit-kind
  discipline, summed aliases only within one filing/period/unit,
  ambiguous totals fail closed, slot provenance preserved.
- Statements (1.4.0): `InterestExpenseNonoperating` /
  `InterestExpenseOperating` (portions, scope-labelled; summed
  only same filing/period/unit) and dividend aliases
  (`DividendsPaid`, `CashDividendsPaid`, IFRS `DividendsPaid`,
  `PaymentsOfOrdinaryDividends`, common/preferred/minority
  portions summed or scope-labelled, `DividendsCash` declared
  last) added generically; portions never pose as totals,
  ambiguous totals fail closed.
- Peers (1.4.0): lightweight `sic_index` (cik/symbol/sic/name)
  widening via SEC submissions bulk zip
  (`collect --source peers --bulk-zip PATH`, local file, no
  contact email needed; `--download-bulk-zip` fetches it) or
  `--fast` parallel per-CIK ingest (bounded workers, shared
  rate limiter default 8/s, hard max 10/s aggregate, resumable,
  fresh rows skipped). Bundle peers read the SIC index first,
  stored submissions as fallback; `--lookup-cik/--lookup-symbol`
  read-only. No full submissions stored by the new paths.
- Corporate actions (1.4.0): empty from a collected,
  certified-complete source is complete with
  `empty_reason="no_actions_reported_by_source"` (per-type
  `action_type_completeness`); not collected stays incomplete
  with reason; splits-only/dividends-only marks the other type
  not collected. Bundle and endpoints agree.
- Reject records (1.4.0, contract item 3): every reject surface
  carries exact `reject_records`
  (`[{source, record, field, reason}]`, safe truncated locators,
  unsafe values null) with `reject_reasons` /
  `reject_reason_counts` counted from the records; legacy
  `reject_reason_records` retained consistent. Schema on
  `GET /v1/status` as `reject_record_schema`.
