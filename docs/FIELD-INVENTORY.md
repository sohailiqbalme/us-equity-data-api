# Field inventory — US Equity Data API 1.4.0

Per-dataset / per-endpoint inventory of every field this package serves,
derived from the code at version 1.4.0 (`src/us_equity_data_api/version.py`),
including the additive same-SIC peers-inputs expansion (§8), which is
not yet in a numbered release
and the pinned `openapi.json` (32 paths, 32 `GET` operations, no response
schemas — `components.schemas` contains only `HTTPValidationError` /
`ValidationError`, so response field names below come from the handlers,
not from OpenAPI). Purpose: a fixed denominator against which a
completeness manifest (e.g. a 95% field-coverage target) can be frozen.

Sources read for this inventory (all paths relative to the repo root):

- `src/us_equity_data_api/api/routes.py` — all HTTP handlers, envelope,
  identity join, bundle, catalog/status/coverage.
- `src/us_equity_data_api/api/provenance.py` — licence fields, completeness
  block, snapshot/market record construction, price-field surfacing.
- `src/us_equity_data_api/collectors/*.py` — stored row shapes per source
  (`sec.py`, `sources.py`, `market.py`, `dolt.py`, `massive.py`,
  `issuer.py`, `twelvedata.py`, `feeds.py`, `gaps.py`, `universe.py`,
  `reconcile.py`, `statement_facts.py`).
- `src/us_equity_data_api/client.py` — client-side provider list and helpers
  (it adds no fields; it returns server JSON unchanged).
- `src/us_equity_data_api/scheduler.py` — `scheduler_health()` body shape.
- `openapi.json` — endpoint/parameter list only.

## 0. Scope, gate, and how to freeze a denominator

### 0.1 Academic gate (applies to every row of every table below)

This is a universal academic package. Every data response carries
`valuation_eligible=false` and `live_use_allowed=false`
(`provenance.licence_fields()`), `usage_scope` defaulting to `"academic"`
(allowed: `academic`, `research`, `internal`), and a `usage_boundary`
string stating no live-trading, valuation, display, or redistribution use
is granted. No field in this inventory is served as valuation-ready, and
nothing here should be read as making a field valuation-eligible.

### 0.2 Field classes

Each field is classified in the **Class** column:

| Class | Meaning |
|---|---|
| `input` | Value reported by the source (possibly re-typed, e.g. decimal string), served as evidence. |
| `identity` | Identity-join value (directory/listings) attached to a row; stated row values win, gaps stay null with a reason. |
| `derived` | Calculability / derived field computed by this package (completeness, freshness, counts, selections, reconciliation, local IDs, URLs built from stated parts). |
| `envelope` | Provenance / freshness / licence / pagination wrapper field. |

The **Valuation** column marks valuation-dependence:

| Mark | Meaning |
|---|---|
| `—` | No valuation dependence; ordinary academic input/derived field. |
| `input*` | Source input that a valuation would also consume, but which is served and meaningful academically; **not** an N/A candidate by itself. |
| `N/A-candidate` | Field whose stated purpose is valuation readiness / valuation calculability (valuation gate, peers inputs, discount-rate reference metadata, price-basis usability). Under the academic gate (`valuation_eligible=false`) these are the fields a manifest may legitimately mark not-applicable instead of counting them as missing. |

The full N/A-candidate list is collected in §15. Note the asymmetry:
`incomplete_for_valuation=true` is the package honestly reporting that a
row is *not* valuation-complete; counting its underlying identity gaps
again as valuation failures would double-count under the gate.

### 0.3 Null + reason convention

The package's convention is *explicit null plus a sibling reason field*,
never a silent omission and never an invented value:

- `<field>_missing_reason`, `<field>_reason`, `missing_reason`,
  `identity_missing_reason`, `open_null_reason`,
  `retrieved_at_missing_reason`, `source_last_available_missing_reason`,
  `period_missing_reason`, etc. Reason is `null` when the value is present
  (in most, not all, surfaces — exceptions are noted per table).
- `missing_reason` at response/row level is `null` when nothing is missing
  on that surface, otherwise a machine-readable string (often
  `prefix:comma-joined-names` or `;`-joined `field:reason` pairs).
- Some source-passthrough fields (§4, §5.3, §10, §11) have **no** reason
  sibling: the source document is served verbatim, so an absent key is
  simply absent. Those are marked `passthrough` in the Null column.

### 0.4 Completeness / freshness flags and 409 semantics (summary)

- `completeness` block (everywhere): `{complete, status,
  incomplete_partitions, reason}` where `complete` is `true` / `false` /
  `null` (not asserted), `status` is `complete` / `incomplete` /
  `unknown`, `incomplete_partitions` is a list (possibly empty), `reason`
  is a string or `null` (`provenance.completeness_fields()`).
- `freshness` block: `{status, age_seconds, stale, max_age_seconds,
  last_success}` with `status ∈ fresh|stale|failed|never` (or the
  `unknown` variant `{status:"unknown", age_seconds:null, stale:null,
  max_age_seconds:null, last_success:null, reason}`), plus a top-level
  `stale` mirror (`true`/`false`/`null`). Freshness labels data; a stale
  or failed refresh never blocks serving the last verified snapshot.
- **409 `INCOMPLETE_PARTITIONS`**: market/universe/session/combined reads
  withhold rows by default when any contributing partition is incomplete
  or unverified. Body: `{detail:{code, message, incomplete_partitions,
  hint}}`. `include_incomplete=true` opts into the rows, flagged
  `complete=false` with `incomplete_partitions` listed. Completeness is
  computed over the whole query, not just the returned page.
- **409 `AMBIGUOUS_SYMBOL` / `AMBIGUOUS_INSTRUMENT`**: a symbol/CIK mapping
  to more than one instrument is never silently picked; body carries
  `candidates`. **409 `MIXED_VINTAGE` / `DIRECTORY_SESSION_MISMATCH`** on
  the gaps route. Other errors: 401 bearer, 403 `DISPLAY_RIGHTS_REQUIRED`
  (Massive without display authorization), 404 not-ingested/unknown,
  422 validation, 429 rate limit, 503 database/evidence mismatch.
- Identity completeness is separate from partition completeness:
  `identity_complete` (currency + exchange MIC + share class all stated)
  and its negation `incomplete_for_valuation`, with
  `identity_missing_fields[]` / `identity_missing_reason`.

### 0.5 Counting rule used in this document

Field counts in §16 count **distinct named fields listed in each table**
(one row = one field), excluding: (a) the shared envelope (§1), counted
once; (b) open-ended passthrough key sets (SEC submissions/facts whole
documents, raw filing columns, funds header fields, macro row keys,
exposure dimension names), which are unbounded by construction and listed
as such; (c) repeated appearances of the same field on mirror routes
(symbol vs CIK), counted once per dataset. A manifest freezing a
denominator should use the same exclusions, or passthrough documents will
make the denominator move whenever the source adds a key.

### 0.6 Endpoint map (from `openapi.json`)

| Endpoint | Dataset / section |
|---|---|
| `GET /healthz`, `GET /readyz` | §13.1 |
| `GET /v1/status`, `GET /v1/scheduler/health`, `GET /v1/coverage`, `GET /v1/catalog` | §13.2–§13.5 |
| `GET /v1/companies`, `GET /v1/directory` (same handler), `GET /v1/securities` | §2 |
| `GET /v1/issuers/{symbol}`, `GET /v1/companies/{cik}/profile` | §3 |
| `GET /v1/issuers/{symbol}/facts`, `GET /v1/companies/{cik}/facts`, `GET /v1/issuers/{symbol}/evidence/{concept}` | §4 |
| `GET /v1/stocks/{symbol}/statements/{statement}`, `GET /v1/companies/{cik}/statements/{statement}` | §4.3 |
| `GET /v1/issuers/{symbol}/submissions`, `GET /v1/companies/{cik}/submissions` | §5.3 |
| `GET /v1/issuers/{symbol}/filings`, `GET /v1/companies/{cik}/filings` | §5.1–§5.2 |
| `GET /v1/stocks/{symbol}/market/{kind}` (`prices`\|`actions`), `GET /v1/companies/{cik}/prices`, `GET /v1/session/{session}/{kind}` (`prices`\|`dividends`\|`splits`) | §6 (prices), §7 (actions) |
| `GET /v1/stocks/{symbol}/corporate-actions`, `GET /v1/companies/{cik}/corporate-actions` | §7 |
| `GET /v1/stocks/{symbol}/combined/{kind}` | §6.4 / §7.3 (reconcile groups) |
| `GET /v1/companies/{cik}/bundle` | §8 |
| `GET /v1/treasury/{year}` | §9.1 |
| `GET /v1/data/{dataset}/{key}` | §12 (generic snapshot rows; datasets in §9–§11) |
| `GET /v1/universe/{session}`, `GET /v1/universe/{session}/gaps` | §11.4–§11.5 |
| `GET /v1/evidence/{digest}` | §13.6 |

Provider pinning: market reads require an explicit `provider` query
parameter; the HTTP enum is
`archive | massive | apple | dolt | twelvedata | combined`
(`routes.ProviderParam`; `twelvedata` pinnable since 1.1.0).
`combined` is an explicit merge of `archive, dolt, apple` (plus
`massive` only when `MASSIVE_DISPLAY_AUTHORIZED=yes`; `twelvedata`
is pinned-only, never in `combined`); rows are never deduplicated
across providers and each row keeps its own `provider`.

## 1. Shared envelope: provenance / freshness / licence

Present on data responses via `routes._envelope()` / `_enrich_doc()` and
`provenance.licence_fields()`. Snapshot documents (§4, §5, §9–§12) carry
the `verified_read()` shape; market responses carry the `_envelope()`
shape. Fields marked † appear on snapshot documents only; ‡ on
`_envelope()` responses only.

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `source` † | string (URL) | stored snapshot source | never null on a served snapshot | envelope | — |
| `source_url` | string \| null | same as `source`; null when multiple sources | null ⇒ see `sources[]`; some routes add `source_url_missing_reason` | envelope | — |
| `sources` | string[] | all contributing source URLs, sorted | `[]` when none recorded | envelope | — |
| `retrieved_at` | string (ISO 8601) \| null | when bytes were obtained; null for local-file / pre-migration rows | null + `retrieved_at_missing_reason="retrieval_time_not_recorded"` | envelope | — |
| `retrieved_at_missing_reason` | string \| null | derived | null when `retrieved_at` present | envelope | — |
| `stored_at` † | string (ISO 8601) | save time of the snapshot | never null on a served snapshot | envelope | — |
| `source_last_available` | string \| null | stored-at / last observation date / last price date, per route | null + `source_last_available_missing_reason="not_recorded_by_source"` ‡ | envelope | — |
| `source_last_available_missing_reason` ‡ | string \| null | derived | null when present | envelope | — |
| `source_revision` † | string \| null | source revision (e.g. Dolt commit, `file-sha256:…`) when recorded | null, no reason sibling | envelope | — |
| `source_sha256` † | string (hex) | SHA-256 of stored raw bytes | never null on a served snapshot | envelope | — |
| `content_sha256` | string \| null | snapshot digest, or fingerprint of the returned page/sections | null only when no digest exists; scope in `content_hash_scope` ‡ | envelope | — |
| `content_hash_scope` ‡ | string | what `content_sha256` covers (e.g. `"returned rows page"`) | absent when hash is a source digest | envelope | — |
| `missing_reason` | string \| null | route-level gap summary | null = nothing missing on this surface | envelope | — |
| `freshness` | object | §0.4 freshness block | subfields nullable as in §0.4 | envelope | — |
| `stale` | bool \| null | mirror of `freshness.stale` | null when freshness unknown | envelope | — |
| `completeness` | object | §0.4 completeness block | `complete:null` = not asserted, with `reason` | envelope | — |
| `usage_scope` | string enum | `academic` (default) \| `research` \| `internal` | never null; config cannot widen beyond the allowed list | envelope | — |
| `usage_scopes_allowed` | string[] | `["academic","research","internal"]` | never null | envelope | — |
| `display_rights` | string enum | `not_granted_by_this_api` \| `permission_required` \| `operator_authorized` (Massive only) | never null | envelope | — |
| `valuation_eligible` | bool | always `false` | never null, never true | envelope | N/A-candidate (the gate itself) |
| `live_use_allowed` | bool | always `false` | never null, never true | envelope | — |
| `usage_boundary` | string | fixed no-live-use boundary text | never null | envelope | — |
| `evidence` † | object | `{dataset, identity, source_receipt, normalizer, full_snapshot_sha256, source_replayed, verification, rights, usage_scope, display_rights, valuation_eligible}`; dataset routes add `returned_rows:[{id, filtered_index}]` | never null on a served snapshot | envelope | — |
| `identity_provenance` | object | `{sources, source_url, retrieved_at, content_sha256, digests, missing, missing_reason}` for the directory+listings join | `missing` maps `dataset:key` → `not_ingested`/`database_unavailable` | envelope | — |

Pagination fields where a route pages: `total` (int, whole filtered set),
`limit` (int), `offset` (int). Page-size caps differ per route
(500 snapshot/directory rows, 1000 market/universe rows).

### 1.1 Resolved-identity block (symbol/CIK routes)

`routes._identity_fields()` / `_cik_identity_fields()`:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `symbol` | string \| null | resolved ticker (upper-case) | null when CIK has several/no tickers | identity | — |
| `cik` | string (10-digit) \| null | SEC directory | null + `cik_missing_reason` | identity | — |
| `cik_missing_reason` | string \| null | derived | null when `cik` present | identity | — |
| `instrument_id` | string \| null | local ID `local:SYMBOL@MIC#SHARE_CLASS` (not FIGI/ISIN/CUSIP) | null + `instrument_id_missing_reason` (e.g. `exchange_mic_unknown`, `multiple_instruments_for_cik`) | derived | N/A-candidate |
| `instrument_id_missing_reason` | string \| null | derived | null when present | derived | — |
| `exchange_mic` | string (ISO 10383) \| null | directory exchange name / listing code mapped to MIC | null when unstated/unrecognized (reason on row surfaces, §2.2) | identity | input* |
| `currency` | string (ISO 4217) \| null | stated, or `USD` implied by a known US listing MIC | null when neither stated nor implied | identity | input* |
| `share_class` | string \| null | stated by directory/listing only, never inferred from symbol | null + `share_class_reason` | identity | input* |
| `share_class_reason` | string \| null | derived | null when present | identity | — |
| `identity_complete` | bool | currency + MIC + share class all stated | never null | derived | N/A-candidate |
| `incomplete_for_valuation` | bool | `not identity_complete` | never null | derived | N/A-candidate |
| `identity_missing_fields` | string[] | subset of `cik, currency, exchange_mic, share_class, instrument_id` | `[]` when complete | derived | — |
| `identity_missing_reason` | string \| null | `identity_incomplete:<fields>` | null when no field missing | derived | — |
| `tickers` (CIK routes) | string[] | directory tickers for the CIK | `[]` when none | identity | — |
| `instrument_candidates` (CIK routes) | object[] | candidate instruments (§2.2 row shape) | `[]` when none | identity | — |

Note: when no instrument resolves, the block shrinks to
`symbol, cik, cik_missing_reason, instrument_id,
instrument_id_missing_reason, identity_complete,
identity_missing_reason` (no `exchange_mic`/`currency`/`share_class`
keys). A manifest must not count those absent keys as missing fields.

## 2. Directory / companies / securities / listings identity

### 2.1 Stored directory row (`directory:US`, SEC company tickers exchange file)

Parsed by `sec._parse_directory()`; the source `fields` set must be
exactly `{cik, name, ticker, exchange}` or ingest is rejected.

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `cik` | int (>0) | SEC directory | never null (ingest-validated) | input | — |
| `name` | string | SEC directory | never null/empty | input | — |
| `ticker` | string | SEC directory | never null/empty | input | — |
| `exchange` | string \| null | SEC directory exchange name | null allowed, no reason sibling (passthrough) | input | input* |

### 2.2 Candidate instrument (directory + listings join)

Built by `routes._raw_candidate()` + `_finalize_candidate()` from
directory rows and Nasdaq Trader listings (`listings:nasdaq`,
`listings:other`; stored listing row: `symbol, name, exchange_code, etf,
source_created` — §11.1). Served inside `tickers[]` on
`/v1/companies`, `instrument_candidates`, `identity_candidates`, and 409
`candidates`.

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `symbol` | string | ticker/symbol, upper-case | never null | identity | — |
| `ticker` | string | same value as `symbol` | never null | identity | — |
| `cik` | string (10-digit) \| null | directory (sole-CIK rule may attribute it to listings) | null + `cik_reason="issuer_cik_not_stated_by_source"` | identity | — |
| `cik_reason` | string \| null | derived | null when present | identity | — |
| `name` | string \| null | directory/listing name | null, no reason sibling | input | — |
| `exchange` | string \| null | exchange name (directory) or code (listings) | null, no reason sibling | input | input* |
| `exchange_mic` | string \| null | MIC mapped from `exchange` (known codes/names only) | null + `exchange_mic_reason` | derived | input* |
| `exchange_mic_reason` | string \| null | derived | null when present; else `exchange_not_stated_or_unrecognized_in_directory_or_listings` | derived | — |
| `currency` | string \| null | stated, else `USD` if MIC is a known US MIC | null + `currency_reason="not_reported_by_source"` | identity | input* |
| `currency_basis` | string \| null | `stated_by_listing_or_directory` \| `us_listing_exchange` | null when currency null | derived | — |
| `currency_reason` | string \| null | derived | null when present | identity | — |
| `share_class` | string \| null | stated only | null + `share_class_reason` | identity | input* |
| `share_class_reason` | string \| null | derived | null when present; else `not_stated_by_source_not_inferred_from_symbol` | identity | — |
| `etf` | bool \| null | listings ETF flag; directory rows carry no flag | null when only directory-sourced, no reason sibling | input | — |
| `sources` | string[] | source URLs contributing to the candidate | `[]` possible | envelope | — |
| `source_datasets` | string[] | e.g. `directory:US`, `listings:nasdaq` | `[]` possible | envelope | — |
| `instrument_id` | string \| null | local ID, only when MIC known | null + `instrument_id_missing_reason="exchange_mic_unknown"` | derived | N/A-candidate |
| `instrument_id_basis` | string | fixed text `local:symbol+exchange_mic+share_class; not FIGI/ISIN/CUSIP` | never null | derived | — |
| `instrument_id_missing_reason` | string \| null | derived | null when present | derived | — |
| `identity_complete` | bool | currency+MIC+share class stated | never null | derived | N/A-candidate |
| `incomplete_for_valuation` | bool | negation of the above | never null | derived | N/A-candidate |
| `identity_missing_fields` | string[] | missing among `cik, currency, exchange_mic, share_class, instrument_id` | `[]` when complete | derived | — |
| `identity_missing_reason` | string \| null | `identity_incomplete:<fields>` | null when none missing | derived | — |
| `missing_reason` | string \| null | mirror of `identity_missing_reason` | null when none missing | derived | — |

### 2.3 Company row (`GET /v1/companies`, `GET /v1/directory`)

Grouped by CIK; envelope (§1) + `data[]`, `total`, `limit`, `offset`,
`identity_provenance`. Per company:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `cik` | string (10-digit) | directory | never null | identity | — |
| `name` | string \| null | sole directory name for the CIK | null + `name_missing_reason="multiple_or_no_names_in_directory"` | input | — |
| `names` | string[] | all distinct directory names | `[]` possible | input | — |
| `name_missing_reason` | string \| null | derived | null when exactly one name | derived | — |
| `tickers` | object[] | candidate instruments (§2.2) | may be `[]` | identity | — |
| `ticker_symbols` | string[] | distinct tickers | never empty for a listed company | identity | — |
| `exchanges` | string[] | distinct candidate exchanges | `[]` possible | identity | input* |
| `exchange_mics` | string[] | distinct candidate MICs | `[]` possible | derived | input* |
| `currencies` | string[] | distinct candidate currencies | `[]` possible | identity | input* |
| `identity_complete` | bool | all candidates identity-complete (and ≥1 candidate) | never null | derived | N/A-candidate |
| `incomplete_for_valuation` | bool | negation | never null | derived | N/A-candidate |
| `identity_missing_fields` | string[] | union over candidates | `[]` when complete | derived | — |
| `missing_reason` | string \| null | `identity_incomplete:<fields>` | null when complete | derived | — |
| `completeness` | object | §0.4 block over identity completeness | `complete` bool here, never null | derived | — |

### 2.4 Securities row (`GET /v1/securities`)

Directory row (§2.1) plus join fields; snapshot envelope (§1) +
`total`, `identity_provenance`, `evidence.returned_rows[]`.

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `cik10` | string \| null | zero-padded `cik` | null only if stored `cik` unparseable | derived | — |
| `exchange_mic` | string \| null | chosen candidate | null when ambiguous/unresolved | identity | input* |
| `currency` | string \| null | chosen candidate | null when ambiguous/unresolved | identity | input* |
| `share_class` | string \| null | chosen candidate | null + `share_class_reason` | identity | input* |
| `share_class_reason` | string \| null | candidate / fixed not-stated text | null when share class present | identity | — |
| `instrument_id` | string \| null | chosen candidate | null when ambiguous/unresolved, no reason sibling here | derived | N/A-candidate |
| `identity_complete` | bool | candidate / `false` when unresolved | never null | derived | N/A-candidate |
| `identity_missing_reason` | string \| null | candidate, or `ambiguous_symbol_multiple_instruments` / `instrument_not_resolved` | null when complete | derived | — |
| `identity_candidates` | object[] | present only when ambiguous/unresolved | absent otherwise | identity | — |

## 3. Profile (`GET /v1/issuers/{symbol}`, `GET /v1/companies/{cik}/profile`, bundle §8)

`data` is a fixed projection of the SEC submissions document
(`routes._profile_doc()`); envelope (§1) + identity block (§1.1). Bundle
profile adds `entityType` (§8).

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `name` | string \| null | SEC submissions | null when absent in source, no reason sibling (projection uses `data.get`) | input | — |
| `cik` | string \| int \| null | SEC submissions (as stored) | null when absent, no reason sibling; top-level `cik` is always the 10-digit key | input | — |
| `sic` | string \| null | SEC submissions SIC code | null when absent, no reason sibling | input | input* |
| `sicDescription` | string \| null | SEC submissions | null when absent, no reason sibling | input | input* |
| `tickers` | string[] \| null | SEC submissions | null when absent, no reason sibling | input | — |
| `exchanges` | string[] \| null | SEC submissions | null when absent, no reason sibling | input | input* |
| `fiscalYearEnd` | string \| null | SEC submissions (MMDD as stored) | null when absent, no reason sibling | input | input* |
| `formerNames` | object[] \| null | SEC submissions (entries passthrough, shape not validated) | null when absent, no reason sibling | input | — |
| `entityType` | string \| null | SEC submissions (bundle profile only) | null when absent, no reason sibling | input | — |

## 4. Facts / statements (SEC Company Facts)

### 4.1 Whole-document facts (`GET …/facts` without `concept`)

`data` is the stored SEC Company Facts document **verbatim**
(`sec._validate_facts()` validates structure but does not project it).
Known/validated structure; any further keys are passthrough and
**unverified** (see §17):

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `data.cik` | int \| string | SEC Company Facts; must match requested CIK | never null (ingest-validated) | input | — |
| `data.entityName` | string | SEC Company Facts (read by bundle summary) | passthrough; presence not ingest-validated — unverified | input | — |
| `data.facts` | object | taxonomy → concept → `{units: {unit: [value rows]}}` | never null/empty (ingest-validated) | input | — |
| concept `units` | object | unit name → value rows | never null (ingest-validated) | input | — |
| value `val` | number \| null | reported value | null allowed, no reason sibling (passthrough) | input | input* |
| value `accn` | string \| null | accession `NNNNNNNNNN-NN-NNNNNN` | null allowed, no reason sibling | input | — |
| value `form` | string \| null | filing form | null allowed, no reason sibling | input | — |
| value `start` | string (date) \| null | period start (duration facts) | absent/null for instant facts, no reason sibling | input | input* |
| value `end` | string (date) \| null | period end / instant date | null allowed, no reason sibling | input | input* |
| value `filed` | string (date) \| null | filing date | null allowed, no reason sibling | input | — |
| value other keys (e.g. `fy`, `fp`, `frame`) | any | SEC passthrough | **unverified**: not validated or read by this package; do not freeze a denominator on them | input | — |
| concept other keys (e.g. `label`, `description`) | any | SEC passthrough | **unverified**, as above | input | — |

With `?concept=&taxonomy=` (default taxonomy `us-gaap`), `data` is the
single concept object (`{units: …}` plus passthrough keys) and the
response adds `taxonomy` (string) and `concept` (string); an unreported
concept is 404 `CONCEPT_NOT_REPORTED`, not a null field. Envelope (§1) +
identity block (§1.1) on both shapes. Facts are consolidated and
undimensioned by construction of the feed (per `statement_facts.py`);
segment/dimensioned values do not appear — that absence is a source
property, not a missing field.

### 4.2 Fact evidence (`GET /v1/issuers/{symbol}/evidence/{concept}?taxonomy=&unit=`)

`provenance.sec_facts()`; envelope fields are the snapshot shape (§1)
plus `concept`, `taxonomy`, identity block, `identity_provenance`,
`freshness`, `stale`. Per item in `data[]`:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `fact` | object | the value row verbatim (§4.1 value fields) | never null | input | input* |
| `unit` | string | requested unit | never null | input | — |
| `pointer` | string | JSON pointer `/facts/{taxonomy}/{tag}/units/{unit}/{i}` | never null | derived | — |
| `receipt` | string \| null | `/v1/evidence/{digest}` pointer | null only if snapshot lacks one | envelope | — |
| `id` | string (hex) | fingerprint of dataset/identity/normalizer/digest/pointer/row | never null | derived | — |
| `filing` | string (URL) \| null | SEC filing index URL built from CIK + accession | null when accession/CIK invalid, no reason sibling | derived | — |
| `traceable` | bool | valid accession + filing URL + valid `filed`/`end` + numeric `val` | never null; untraceable count drives `completeness` | derived | — |

Response `completeness.complete=false` when any item is untraceable;
`missing_reason="concept_reported_with_no_values"` when `data` is empty.

### 4.3 Statements (`GET …/statements/{income|balance|cash}`)

`data` maps each *reported* concept from the fixed list below to its
verbatim concept object (§4.1); unreported concepts are listed in
`missing`, not served as nulls. Envelope (§1) + identity block +
`scope` (fixed string), `missing` (string[]), and for `income` only,
`selections` (§4.4). `completeness.complete=false` when `missing` is
non-empty; no reported concepts at all is 404 `NO_MATCHING_CONCEPTS`;
unknown statement name is 404 `UNKNOWN_STATEMENT`.

Fixed concept lists (`routes.STATEMENT_CONCEPTS`, all `us-gaap`):

- `income` (12): `Revenues`,
  `RevenueFromContractWithCustomerExcludingAssessedTax`, `SalesRevenueNet`,
  `CostOfRevenue`, `CostOfGoodsAndServicesSold`, `GrossProfit`,
  `OperatingIncomeLoss`, `NetIncomeLoss`, `EarningsPerShareDiluted`,
  `IncomeTaxExpenseBenefit`, `InterestExpense`,
  `ResearchAndDevelopmentExpense`.
- `balance` (10): `Assets`, `Liabilities`, `AssetsCurrent`,
  `LiabilitiesCurrent`, `StockholdersEquity`,
  `CashAndCashEquivalentsAtCarryingValue`, `LongTermDebt`,
  `InventoryNet`, `AccountsReceivableNetCurrent`,
  `RetainedEarningsAccumulatedDeficit`.
- `cash` (7): `NetCashProvidedByUsedInOperatingActivities`,
  `NetCashProvidedByUsedInFinancingActivities`,
  `NetCashProvidedByUsedInInvestingActivities`,
  `PaymentsToAcquirePropertyPlantAndEquipment`,
  `DepreciationDepletionAndAmortization`, `PaymentsOfDividends`,
  `PaymentsForRepurchaseOfCommonStock`.

These 29 concept names are the only statement fields with a fixed
denominator; each concept's inner value rows follow §4.1. Note there is
no shares-outstanding / share-count concept in the fixed lists — a
valuation needing share count cannot get it from the statements surface
(it may exist in whole-document facts passthrough, unverified).

### 4.4 Cost-of-revenue selections (`selections.cost_of_revenue[]`, income only)

`statement_facts.annual_cost_of_revenue_selections()`: one entry per
annual (10-K family) period, unit `USD`, candidates `CostOfRevenue` /
`CostOfGoodsAndServicesSold`, decided by reconciliation
(revenue − cost = gross profit), fail-closed. This is a calculability
surface: `selected=null` with `status="AMBIGUOUS"` is an honest
non-answer, not a missing input.

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `field` | string | fixed `"cost_of_revenue"` | never null | derived | — |
| `period` | object `{start, end}` (dates) | candidate fact period | never null | derived | — |
| `unit` | string | fixed `"USD"` | never null | derived | — |
| `status` | string enum | `SELECTED` \| `AMBIGUOUS` \| `NOT_REPORTED` | never null | derived | — |
| `selected` | object \| null | chosen candidate (below) | null when `AMBIGUOUS`/`NOT_REPORTED`; see `reason` | derived | input* |
| `selected.concept` | string | chosen concept name | — | derived | — |
| `selected.value` | number | reported value, never rescaled | — | input | input* |
| `selected.accession` | string | filing accession | — | input | — |
| `selected.form` | string | filing form | — | input | — |
| `selected.filed` | string (date) \| null | filing date | null when source row lacks it | input | — |
| `selected.flags` | string[] | e.g. `SUSPECTED_SCALE_ERROR` on rejected candidates | `[]` when none | derived | — |
| `candidates[]` | object[] | every candidate considered: `concept, value, accession, form, filed, disposition, reasons[], flags[]` | `[]` when `NOT_REPORTED` | derived | — |
| candidate `disposition` | string enum | `selected` \| `corroborating` \| `rejected` (`considered` only transiently) | never null | derived | — |
| `reason` | string | present only on some `AMBIGUOUS` outcomes (entity mismatch/unverifiable, competing values) | absent otherwise — not a null field | derived | — |

## 5. Filings / submissions

### 5.1 Normalized filing row (`GET /v1/companies/{cik}/filings`)

`routes._normalized_filing()` over the merged recent + archive-pages
table (deduplicated by accession; amendments kept alongside originals).

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `cik` | string (10-digit) \| null | requested CIK | null only if no CIK key (not reachable via HTTP) | identity | — |
| `accession` | string \| null | `accessionNumber` | null when absent/non-string, no reason sibling | input | — |
| `form` | string \| null | `form` | null when absent/non-string, no reason sibling | input | — |
| `filed_at` | string \| null | `filingDate` passthrough | null when column absent, no reason sibling | input | — |
| `accepted_at` | string \| null | `acceptanceDateTime` passthrough | null when column absent, no reason sibling | input | — |
| `period` | string (date) \| null | `reportDate` | null + `period_missing_reason="report_date_not_reported_by_source"` | input | input* |
| `period_missing_reason` | string \| null | derived | null when `period` present | derived | — |
| `primary_document` | string \| null | `primaryDocument` | null when absent/empty, no reason sibling | input | — |
| `primary_document_url` | string (URL) \| null | built SEC Archives URL | null + `primary_document_url_missing_reason` | derived | — |
| `primary_document_url_missing_reason` | string \| null | `primary_document_not_reported_by_source` \| `primary_document_path_not_safe_to_link` | null when URL built; also null when accession/CIK missing but document present (gap, §17) | derived | — |
| `filing_index_url` | string (URL) \| null | built SEC index URL | null when accession/CIK missing, no reason sibling | derived | — |
| `is_amendment` | bool | form ends `/A` | never null (`false` when form null) | derived | — |
| `items` | string \| null | `items` passthrough | null when column absent, no reason sibling | input | — |
| `size` | number \| null | `size` passthrough (type not validated) | null when column absent, no reason sibling | input | — |
| `is_xbrl` | bool \| int \| null | `isXBRL` passthrough (type not validated) | null when column absent, no reason sibling | input | — |
| `is_inline_xbrl` | bool \| int \| null | `isInlineXBRL` passthrough (type not validated) | null when column absent, no reason sibling | input | — |
| `missing_reason` | string \| null | fixed `null` on normalized rows | always null here | derived | — |

Response-level (both filing routes): envelope (§1) + identity block +
`scope` (string), `cik`, `form_filter` (string \| null), `total`,
`limit`, `offset`, `archive_pages_expected` (int),
`archive_pages_loaded` (int), `archive_pages_missing` (string[]),
`history_complete` (bool). Missing archive pages set
`completeness.complete=false` and `history_complete=false`; rows are
still served, flagged — this route does **not** 409 on incomplete
history. A form filter matching nothing is 200, `total=0`,
`missing_reason="no_filings_matching_form"`.

### 5.2 Symbol filing row (`GET /v1/issuers/{symbol}/filings`)

Backward-compatible superset: every raw SEC column of the merged table
(column names are whatever the source document carries — passthrough,
unbounded, §17; validated columns are `accessionNumber`, `form`, and
the ones read in §5.1) **plus** all §5.1 normalized fields (normalized
values win on name collision) **plus**:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `filing_url` | string (URL) \| null | alias of `filing_index_url` | null when index URL null, no reason sibling | derived | — |

### 5.3 Whole submissions document (`GET …/submissions`)

`data` is the stored SEC submissions document **verbatim**
(`sec._validate_submissions()` validates `filings.recent` as a columnar
table and `filings.files` archive references; the rest is passthrough).
Known/read keys: profile keys (§3), `filings.recent` (columnar object:
column name → array; `accessionNumber` and `form` required and
validated, other columns passthrough), `filings.files[]` entries
`{name, filingCount, filingFrom, filingTo}` (validated when present).
All other top-level keys are **unverified passthrough** — do not freeze
a denominator on them. Envelope (§1) + identity block.
`submissions-archive` snapshots (one archive page = bare columnar
table) are served only via `/v1/data/submissions-archive/{key}` (§12)
and merged into §5.1; they have no dedicated route.

## 6. Prices

Served by `GET /v1/stocks/{symbol}/market/prices?provider=…`,
`GET /v1/companies/{cik}/prices?provider=…`,
`GET /v1/session/{session}/prices` (dolt partition only),
`GET /v1/stocks/{symbol}/combined/prices` (rows inside reconcile
groups, §6.4), and snapshot rows via `GET /v1/data/prices/{symbol}`
(§12, local-file CSV bars — same identity join, fewer stored fields,
see §6.3). Stored rows are built by `market.bar()`; read-time identity
join is `routes._enrich_price_row()` over
`provenance.market_record()`.

**One volume only:** there is exactly one volume field, `volume`, an
exact decimal string (below). There is no `volume_integral`, share-volume
vs dollar-volume split, or second volume on price rows. (FINRA rows,
§11.3, have their own `volume` + `volume_integral`; that is a different
dataset.) Prices/amounts are exact decimal strings, never binary floats.

### 6.1 Price row

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `symbol` | string | provider row | never null on a served market row | input | — |
| `date` | string (ISO date) | session date | never null | input | — |
| `open` | string (decimal) \| null | provider bar | null only with `open_null_reason` + `missing` containing `"open"` | input | input* |
| `open_null_reason` | string \| null | `not_stated_by_source` / `open_not_reported_by_source` / `open_missing_reason_not_reported` (legacy) | null when `open` present; absent entirely if stored row had no `open` key and route strips it | derived | — |
| `missing` | string[] | `["open"]` or `[]` | never null on typed rows; legacy rows may lack it (then `missing_reason` derivation differs) | derived | — |
| `high` | string (decimal >0) | provider bar | never null on typed rows | input | input* |
| `low` | string (decimal >0) | provider bar | never null on typed rows | input | input* |
| `close` | string (decimal >0) | provider bar | never null on typed rows | input | input* |
| `volume` | string (canonical exact decimal) | provider bar; fractional volume preserved digit-for-digit (e.g. Massive `32543793.168332`), integer volume as `"240"` never `240`/`"240.0"`, zero as `"0"`, never rounded, max 1e15 | never null on typed rows; an invalid legacy volume is served untouched (type unverified) rather than failing the read | input | input* |
| `basis` | string \| null | legacy source wording verbatim (`unspecified`, `unverified`, `unadjusted`, `unknown`, …) | may be absent on snapshot CSV bars (§6.3); no reason sibling | input | N/A-candidate |
| `adjustment_basis` | string enum | `raw` \| `adjusted` \| `unknown`, from source metadata only, never inferred from price moves | never null on a served price row since 1.1.0 (`surface_price_fields` canonicalises a stated/legacy basis, else stamps the provider metadata basis, else `unknown`; never `"unspecified"`) | derived | N/A-candidate |
| `adjustment_basis_source` | string | why that basis (per-provider text, §6.2) | always present on a served price row | derived | N/A-candidate |
| `adjustment_basis_missing_reason` | string | not served on price rows since 1.1.0 (surfacing removes it); only bundle corporate-action summary entries carry it (`"not_a_price_row"`, §8) | absent on price rows | derived | — |
| `currency` | string (ISO 4217) \| null | stated by source/listing, else `USD` implied by known US MIC | null + `currency_reason` and `currency_missing_reason` (same value) | identity | input* |
| `currency_basis` | string \| null | `stated_by_source` \| `stated_by_listing` \| `us_listing_exchange` | null when currency null | derived | — |
| `currency_reason` | string \| null | e.g. `not_reported_by_source`, `not_stated_by_source_and_no_us_listing_known` | null when present | identity | — |
| `currency_missing_reason` | string \| null | mirror of `currency_reason` when null (from `surface_price_fields`) | absent when currency present | identity | — |
| `exchange_mic` | string (ISO 10383) \| null | stated MIC or mapped exchange code/name | null + `exchange_mic_reason` and `exchange_mic_missing_reason` | identity | input* |
| `exchange_mic_reason` | string \| null | `exchange_not_stated_by_source` \| `unrecognized_exchange_code_or_name` \| `exchange_not_stated_or_unrecognized_in_directory_or_listings` \| `ambiguous_symbol_multiple_instruments` \| `not_reported_by_source` | null when present | identity | — |
| `exchange_mic_missing_reason` | string \| null | mirror of `exchange_mic_reason` when null | absent when MIC present | identity | — |
| `share_class` | string \| null | stated only, never inferred from symbol | null + `share_class_reason` / `share_class_missing_reason` | identity | input* |
| `share_class_reason` | string \| null | `not_stated_by_source_not_inferred_from_symbol` | null when present | identity | — |
| `share_class_missing_reason` | string \| null | mirror of `share_class_reason` | always set by the join (null when present) | identity | — |
| `instrument_id` | string \| null | local ID `local:SYMBOL@MIC#SHARE_CLASS`; stated ID kept when join adds nothing | null + `instrument_id_missing_reason="exchange_mic_unknown"`; never an `UNKNOWN` placeholder when MIC unknown and no stated ID | derived | N/A-candidate |
| `instrument_id_basis` | string | fixed local-ID basis text | never null after join | derived | — |
| `instrument_id_missing_reason` | string \| null | derived | null when present | derived | — |
| `cik` | string (10-digit) \| null | stated or directory join | null + `cik_reason` = `cik_missing_reason` | identity | — |
| `cik_reason` | string \| null | `issuer_cik_not_stated_by_source` \| `ambiguous_symbol_multiple_instruments` \| `symbol_not_stated_by_source` | null when present | identity | — |
| `cik_missing_reason` | string \| null | mirror of `cik_reason` | null when present | identity | — |
| `identity_complete` | bool | currency+MIC+share class stated | never null after join | derived | N/A-candidate |
| `incomplete_for_valuation` | bool | negation | never null after join | derived | N/A-candidate |
| `identity_missing_fields` | string[] | missing among currency/MIC/share class, plus `cik`/`instrument_id` appended by the route join | `[]` when complete | derived | — |
| `identity_missing_reasons` | object | field → reason, for currency/MIC/share class only | `{}` when complete; may be absent on legacy rows before enrichment | derived | — |
| `identity_missing_reason` | string \| null | `;`-joined `field:reason` plus cik/instrument/ambiguity/enrichment-failure parts | null when fully identified | derived | — |
| `identity_candidate_count` | int | candidate instruments for the symbol | never null after join | derived | — |
| `identity_candidates` | object[] | §2.2 candidates; present only when ambiguous | absent otherwise | identity | — |
| `identity_sources` | string[] | source URLs behind the identity join | never null after join | envelope | — |
| `identity_conflicts` | object[] `{field, stated, listing}` | stated row value disagrees with listing (stated wins) | absent when no conflict | derived | — |
| `missing_reason` | string \| null | source-stated reason, else `missing_fields:<list>`, else identity gap when currency/MIC/CIK missing or ambiguous | null when nothing material missing (share-class-only gap reports via identity fields, not here) | derived | — |
| `provider` | string enum \| null | row's own provider: `archive` \| `dolt` \| `apple` \| `massive` \| `twelvedata` (HTTP-pinnable since 1.1.0) | always present since 1.1.0; null + `provider_missing_reason` when no source states one (e.g. §12 snapshot bars), never invented | envelope | — |
| `provider_missing_reason` | string \| null | derived | null when `provider` present; else `provider_not_stated_by_source` (or a source-stated reason) | envelope | — |
| `source` / `source_url` | string (URL) | batch source URL | never null on market rows | envelope | — |
| `digest` / `content_sha256` | string (hex) | batch raw-bytes digest | never null on market rows | envelope | — |
| `retrieved_at` / `stored_at` | string (ISO 8601) | batch observed/stored stamp (same value on market rows) | never null on market rows | envelope | — |
| `source_revision` | string \| null | batch source revision (e.g. Dolt commit) | null when not recorded, no reason sibling | envelope | — |
| `source_last_available` | string \| null | surfaced from `source_last_available_date` when present on stored row | absent on most rows (response-level field carries it) | envelope | — |
| `complete` | bool | partition completeness; present only when recorded | absent when not recorded (then `completeness.complete=null`) | derived | — |
| `completeness` | object | §0.4 block for the row's partition | always present on market rows | derived | — |
| `evidence` | object | `{receipt, locator:{symbol,date,kind,partition[,row,page,id]}, normalizer, id, verification, rights, usage_scope, display_rights, valuation_eligible[, complete]}` | never null on market rows | envelope | — |
| licence fields | — | `usage_scope, usage_scopes_allowed, display_rights, valuation_eligible, live_use_allowed, usage_boundary` (§1) | never null | envelope | see §1 |
| `activity` | string enum | dolt rows only: `zero_volume` \| `reported_volume` | absent for other providers | derived | — |
| `source_page` / `source_row` / `page_sha256` | int / int / string | dolt row locator within stored pages | absent for other providers | envelope | — |
| `display_rights`/`valuation_eligible`/`live_use_allowed` (stored) | — | twelvedata stored rows stamp these on the row itself; read layer re-stamps from licence fields | — | envelope | see §1 |

There is no adjusted-close field, no `adj_close`, and no split/dividend
adjustment applied to served prices: `adjustment_basis` only *states*
the basis. `unknown` basis (archive, dolt, twelvedata) means the source
states none — such a series must not be treated as adjusted
(`market.validate_adjusted_series` returns `cannot_validate`).

### 6.2 Provider basis table (`market.PROVIDER_ADJUSTMENT_BASIS`)

| Provider | `adjustment_basis` | Basis source (served text, abridged) | Price rows? |
|---|---|---|---|
| `archive` | `unknown` | archive price JSON states no adjustment basis | yes |
| `dolt` | `unknown` | dolt ohlcv rows carry no adjustment-basis field | yes |
| `apple` | `unknown` | corporate actions only, no price rows | no |
| `twelvedata` | `unknown` | time_series response states no adjustment basis | HTTP-pinnable since 1.1.0 |
| `massive` | `raw` | grouped request `adjusted=false`, response flag verified false | yes, display-gated |

A stated row basis contradicting provider metadata is rejected at
ingest/enrichment, never silently relabelled.

### 6.3 Snapshot CSV bars (`GET /v1/data/prices/{symbol}`)

Stored by `sources.bars()` from an operator local file (citation URL
unverified, `retrieved_at=null`, `source_revision="file-sha256:…"`).
Stored fields only: `symbol` (string), `currency` (fixed `"USD"`),
`date` (ISO date), `open`/`high`/`low`/`close` (decimal strings as
written in the file), `volume` (canonical exact decimal string). The
route then applies the same identity join as §6.1 (identity fields,
`provider:null` + `provider_missing_reason`, `adjustment_basis:
"unknown"` with its source text since no basis is stated,
`missing_reason`, `identity_*`), but rows have **no** stated
`provider` value, `basis`, `missing`, batch
`evidence`/`digest`/`complete` fields; the
snapshot envelope (§1) applies instead. Response adds
`identity_complete`, `identity_incomplete_count`, `identity_provenance`,
and `source_last_available` = max bar date.

### 6.4 Market response wrapper + combined groups

Wrapper (`_market_response`, also corporate-actions routes): envelope
(§1) + identity block (§1.1) + `provider`, `providers_included`
(string[]), `provider_semantics` (string), `include_incomplete` (bool,
echo), `providers` (string[], providers present in page),
`attributions` (string[]), `attribution` (string), `symbol`, `kind`
(`prices`\|`actions`), `total`, `limit`, `offset`, `complete` (bool),
`incomplete_partitions` (object[] `{provider, kind, partition,
rejected, reason}`), `last_observation` (date \| null), `as_of` (date),
`quarantined_dates` (string[], archive rejects in range),
`identity_complete` (bool, page-level), `identity_incomplete_count`
(int), `identity_provenance`, `data[]` (§6.1/§7.1 rows).
`404 NO_OBSERVATIONS` when the pinned provider has no rows in range —
an empty price history is an error, not an empty list (combined route
differs: 200 with `status="unavailable"`).

Combined (`GET /v1/stocks/{symbol}/combined/{kind}`, start+end
required, ≤3660 days): wrapper as above minus
`last_observation`/`as_of`/`quarantined_dates`, plus `status`
(`observed`\|`unavailable`), `reason` (string \| null), `group_count`
(int), `rule` (fixed compare-v1 text), `groups[]` instead of `data[]`.
Each group (`reconcile.reconcile`, grouped by date+type, values compared
without basis conversion):

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `date` | string (ISO date) | observation date | never null | derived | — |
| `type` | string enum | `price` \| `split` \| `dividend` | never null | derived | — |
| `status` | string enum | `single_source` \| `different_basis` \| `conflict` \| `multiple_same_provider` \| `matching_reported_values` | never null | derived | — |
| `value_conflict` | bool | compared values differ (close / split ratio / dividend amount) | never null | derived | — |
| `providers` | string[] | providers in group | never null | derived | — |
| `observations` | object[] | full §6.1/§7.1 rows, per provider, never merged | never null | input | — |
| `id` | string (hex) | fingerprint of status + evidence ids | never null | derived | — |

Session route (`GET /v1/session/{session}/{kind}`) wrapper: envelope +
`provider` (fixed display string), `provider_id="dolt"`,
`providers_included=["dolt"]`, `provider_semantics`,
`include_incomplete`, `period` (date or `YYYY-MM`), `scope`
(`day`\|`calendar month snapshot`), `total`, `limit`, `offset`,
`complete`, `incomplete_partitions`, `receipt`, `normalized_sha256`,
`verification` (string), identity summary, `data[]`.

## 7. Corporate actions

Served by `GET /v1/stocks/{symbol}/corporate-actions`,
`GET /v1/companies/{cik}/corporate-actions`,
`GET /v1/stocks/{symbol}/market/actions`,
`GET /v1/session/{session}/dividends|splits`, combined groups (§6.4),
and snapshot rows via `GET /v1/data/actions/{symbol}` (§7.2). Stored
kinds `actions`/`splits`/`dividends` are read together; each row's
`type` says what it is. Date basis differs by provider and is stated
per row (`date_basis`) — ex-date vs payable vs declared dates are never
silently equated.

### 7.1 Action row (market partitions)

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `symbol` | string | provider row | never null | input | — |
| `date` | string (ISO date) | event date on the stated `date_basis` | never null | input | input* |
| `type` | string enum | `split` \| `dividend` | never null on typed rows | input | — |
| `date_basis` | string | `ex_date` (dolt), `archive event date`, `payable` / `issuer split date` (apple); absent on massive rows | absent for massive, no reason sibling | input | input* |
| `numerator` | string (decimal >0) | split ratio numerator (splits only) | absent on dividends | input | input* |
| `denominator` | string (decimal >0) | split ratio denominator (splits only) | absent on dividends | input | input* |
| `amount` | string (decimal >0) | dividend cash amount (dividends only) | absent on splits | input | input* |
| `currency` | string \| null | dividend currency as stated; **splits carry no currency fields at all** (join may still add identity currency — see below) | null + `currency_reason="not_stated_by_source"` on dividends; massive dividends require stated currency | input | input* |
| `currency_basis` | string \| null | `stated_by_source` when stated | null when currency null; absent on splits as stored | derived | — |
| `currency_reason` | string \| null | derived | null when currency present; absent on splits as stored | identity | — |
| `declared` / `record` | string (ISO date) | apple issuer rows only | absent for other providers | input | — |
| `source_id` | string \| int | massive event id | absent for other providers | input | — |
| `source_row` | int | apple/dolt row locator | absent otherwise | envelope | — |
| `source_page` / `page_sha256` | int / string | dolt locator | absent otherwise | envelope | — |
| identity fields | — | `exchange_mic, exchange_mic_reason, share_class, share_class_reason, share_class_missing_reason, instrument_id, instrument_id_basis, instrument_id_missing_reason, cik, cik_reason, cik_missing_reason, identity_complete, incomplete_for_valuation, identity_missing_fields, identity_missing_reasons, identity_missing_reason, identity_candidate_count, identity_candidates (ambiguous only), identity_sources` — same types/null rules as §6.1; dividend currency is never stamped from the listing, split currency fields are not invented by `action_identity` (route join may fill `currency` from candidate only where the stored row lacks it — verify per row, §17) | as §6.1 | identity/derived | as §6.1 |
| `missing_reason` | string \| null | identity gap when MIC/CIK missing or ambiguous | null otherwise | derived | — |
| market-record fields | — | `provider, source, source_url, digest, content_sha256, retrieved_at, stored_at, source_revision, complete (when recorded), completeness, evidence, licence fields` — as §6.1 | as §6.1 | envelope | see §1 |

No dividend yield, payout ratio, split-adjusted price, or
total-return field is served. Validation of actions against prices
(`market.validate_corporate_actions`) is **not** served on these routes;
it exists only in the library function `market.corporate_actions()`
(not wired to HTTP — §17) and in bundle summaries indirectly via
completeness.

### 7.2 Snapshot CSV actions (`GET /v1/data/actions/{symbol}`)

Stored by `sources._actions()` from an operator local file. Stored
fields only: `symbol`, `ex_date` (ISO date — note: `ex_date`, not
`date`), `type` (`split` \| `dividend_usd` — note the stored type
vocabulary differs from §7.1), `value` (decimal string: split ratio or
dividend USD amount, as written). Route applies the §7.1 identity join;
no `provider`/batch-evidence fields; snapshot envelope (§1) +
identity summary. A manifest must treat this as a separate row shape,
not merge it with §7.1.

## 8. Company bundle (`GET /v1/companies/{cik}/bundle?provider=`)

Top level: `cik` (10-digit string), `tickers` (string[]),
`instrument_candidates` (§2.2[]), `provider` (string \| null, echo of
optional pin), `sections` (object, below), `incomplete_sections`
(string[]), envelope (§1), `identity_provenance`. 404 only when nothing
at all is stored for the CIK; a missing section is flagged, never
invented, and never 409s the bundle.

Every section has the same wrapper (`routes._bundle_section()`):
`data`, `completeness` (§0.4), `freshness` (§0.4), `stale`
(bool \| null), `provenance` `{source_url, sources, retrieved_at,
retrieved_at_missing_reason, content_sha256, missing_reason,
source_last_available, + licence fields}`, `missing_reason`,
`source_last_available`. Section `data` shapes:

| Section | `data` fields | Null / missing rule |
|---|---|---|
| `profile` | §3 fields + `entityType`; fallback when submissions missing: `{name, names, cik, tickers, name_source}` from directory | section incomplete when `name`/`tickers` missing or submissions not ingested (`missing_reason` states which) |
| `listings` | `{tickers: string[], instruments: §2.2[]}` | incomplete when no instrument or any identity-incomplete |
| `facts` | `{entity_name, taxonomies:{<taxonomy>:{concept_count, value_count, units[]}}, total_value_count, latest_filed, latest_period_end, statements:{income\|balance\|cash:{concepts_present[], concepts_missing[], complete}}}` | `entity_name`/`latest_*` null when absent, no reason siblings; missing snapshot ⇒ `{taxonomies:{}, statements:{}}`, incomplete |
| `filings` | `{total, by_form:{<form>:count}, latest_filed_at, history_complete, archive_pages_expected, archive_pages_missing[]}` | `latest_filed_at` null when no filings; missing snapshot ⇒ `{total:0, by_form:{}}`, incomplete |
| `prices` | market summary (below) | as below |
| `corporate_actions` | market summary (below) | as below |
| `sector_industry` | `{sector, sector_missing_reason, industry, industry_missing_reason, peers_inputs}` (below) | always incomplete (sector never stored) |
| `macro` | `{references: [...]}` (§9.3) | incomplete unless every reference has `series_ids` |

Market summary `data` (`routes._bundle_market_summary`, per
symbol/provider, never merged): `provider` (string \| null),
`provider_semantics` (string), `providers_included` (string[]),
`by_symbol_provider[]` each `{symbol, provider,
provider_missing_reason, kind, count, first_date, last_date,
source_last_available, source_last_available_date, retrieved_at,
sources[], missing_reason, complete, incomplete_partitions[]}`
plus, for prices only, `adjustment_basis` + `adjustment_basis_source`
and price-freshness fields `{as_of, age_days, stale_threshold_days,
stale, stale_reason}`; corporate-action entries instead carry
`adjustment_basis:null` + `adjustment_basis_missing_reason:
"not_a_price_row"`;
`incomplete_partitions[]` `{provider, kind, partition, rejected}`,
`unverified_partitions[]` `{provider, kind, partition}`,
`source_last_available_date` (date \| null), `stale` (bool \| null).
These are counts/ranges only — the bundle serves no price or action
rows. Without a provider pin, summaries list every stored provider
separately (Massive hidden without display rights).

Sector/industry `data`: `sector` is **always null** with
`sector_missing_reason="sector_not_stated_in_stored_snapshot_not_derived_from_sic"`;
`industry` is `{classification_system:"SEC SIC", code, description,
source, source_url, version:null, version_missing_reason}` or null +
`industry_missing_reason="sic_not_stated_in_stored_submissions"`;
`peers_inputs` is `{cik, tickers, sector:null, industry_code,
industry_description, classification_system, classification_source,
classification_version:null, note, candidate_universe,
same_industry_candidates[], same_industry_candidate_count,
same_industry_candidates_returned,
same_industry_candidates_truncated,
same_industry_candidates_missing_reason}` — identity inputs plus
same-SIC peer candidates, no ranking or scoring.

**Candidate universe scope (read before counting peers).** The SEC
directory (`directory:US`) carries no SIC, so the only companies
that can be classified are those with a stored submissions
snapshot. `same_industry_candidates` is therefore scoped to the
*ingested* universe, not the listed universe: a company whose
submissions were never ingested cannot appear, however many listed
companies share the SIC. Widening the candidate set is an ingest
decision (collect submissions for more CIKs), not a serving
decision. Each candidate is an exact SIC match (normalised
zero-padded 4-digit comparison; the stored code is served as
stored), self excluded, sorted by CIK (deterministic order, not a
ranking), capped at 200 returned with
`same_industry_candidate_count` giving the full match count and
`same_industry_candidates_truncated` flagging the cap. Candidate
fields: `cik, name, tickers[], exchanges[], industry_code,
industry_description, classification_system:"SEC SIC",
classification_source, classification_retrieved_at,
classification_stored_at` (from the candidate's own submissions
snapshot) plus the directory join `in_directory,
directory_tickers[], directory_names[], directory_exchanges[]`
(empty/`false` when the candidate is not in the directory — never
invented). `candidate_universe` states the scope with counts:
`{basis:"stored_submissions_snapshots_joined_to_directory",
scope_note, stored_submissions_count, scanned_count,
with_sic_count, without_sic_count, unreadable_count,
directory_company_count,
directory_companies_without_stored_submissions_count,
missing_reason}`. A stored snapshot that fails verified read is
counted in `unreadable_count` and skipped (universe
`missing_reason="some_stored_submissions_unreadable_universe_incomplete"`),
never guessed at and never fatal to the bundle.
`same_industry_candidates_missing_reason` is
`"industry_code_not_stored_for_company_cannot_match_peers"` when
the company itself has no stored SIC (no scan is run),
`"no_same_sic_company_in_stored_submissions_universe"` when the
scan ran and matched nothing, else null. Section provenance
`sources` includes the returned candidates' classification
sources.

| Bundle field | Class | Valuation |
|---|---|---|
| section wrappers, counts, ranges, `by_form`, `concepts_present/missing` | derived | — |
| `sector`, `sector_missing_reason`, `peers_inputs.*`, `classification_version`, industry `version` | derived (honest nulls) | N/A-candidate |
| `industry.code/description` (SEC SIC) | input | input* |

## 9. Macro / treasury / news

All served as snapshot rows via `GET /v1/data/{dataset}/{key}` (§12);
treasury also via `GET /v1/treasury/{year}`. Bundle macro references
(§9.3) are metadata about these snapshots, not the series values.

### 9.1 Treasury (`treasury:{year}`, daily yield curve XML)

`sec._parse_treasury()`. Per row:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `date` | string (ISO date) | Treasury `NEW_DATE` | never null; rows sorted, unique, within requested year | input | — |
| `rates_percent` | object tenor → number | `BC_*` fields, key = tenor suffix (e.g. `3MONTH`, `10YEAR` as stored), value = percent as float | never empty; a tenor absent that day is simply absent (no null, no reason) | input | input* |

Tenor key set is source-defined (unbounded in principle); freeze only
on `date` + `rates_percent` presence, or enumerate tenors from a named
snapshot. Rates are JSON numbers (floats), unlike price decimal strings.

### 9.2 BLS macro (`macro:cpi`, `macro:core-cpi`, `macro:unemployment`)

`sources._macro()` over BLS public API v2. Series: `CUUR0000SA0`,
`CUUR0000SA0L1E`, `LNS14000000` respectively. Per row: `series`
(string, BLS series ID, added by parser) plus every key of the BLS data
row, cleaned: string values trimmed (empty → null), numbers kept,
`footnotes` kept as list of cleaned objects, anything else rejected.
Known BLS keys (`year`, `period`, `periodName`, `value`, `footnotes`)
are **not** enumerated in code — only `year` (`YYYY`), `period`
(`[A-Z]NN`), and `value` (decimal-validated when present) are checked.
Treat other keys as unverified passthrough (§17). No units field is
stored: bundle references honestly report `units:null` +
`units_missing_reason="units_not_stated_in_stored_rows"`.

### 9.3 Bundle macro references (`sections.macro.data.references[]`)

One entry each for Treasury, BLS, Federal Reserve (from stored
snapshots only). Fields: `source_name`, `dataset`, `identity`
(string \| null), `series_ids` (string[] \| null),
`series_id_missing_reason`, `units` (string \| null; `"percent"` for
treasury, else null), `units_basis` / `units_missing_reason`,
`frequency` (`daily`\|`monthly`\|null), `frequency_missing_reason`,
`vintage` (timestamp \| null), `vintage_basis`, `source_revision`
(string \| null), `source_last_available`, `source_url`,
`missing_reason`; Fed entry adds `reference_type=
"press_feed_not_statistical_series"`. Not every key appears on every
entry (missing-snapshot entries carry only `source_name, dataset,
identity, series_ids, units, frequency, vintage, source_url,
missing_reason`). No Fed statistical series (e.g. policy rate) is
stored — only the press feed (§9.4). All of §9.3 is calculability
metadata for discount-rate-style use: **N/A-candidate** under the gate,
except `source_url`/`missing_reason` provenance.

### 9.4 News (`news:fed`, Federal Reserve press feed)

`sources._fed()`. Per row:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `headline` | string | RSS item title | never null (items without title/link skipped) | input | — |
| `url` | string (URL) | RSS link, federalreserve.gov host only | never null | input | — |
| `published` | string (ISO 8601) \| null | RSS `pubDate` | null when feed omits it, no reason sibling | input | — |

No body text, summary, sentiment, score, or company tagging is served
on this dataset. (`signals`, §11.6, is the separate local-service
dataset.)

## 10. Funds (`funds:US`, SEC mutual-fund tickers file)

`sources._funds()`: row shape is **header-driven** — keys are whatever
the source `fields` array declares (≤32 fields, identifier-shaped
names, padding trimmed), values string \| number \| boolean \| null
(strings trimmed, empty/placeholder `-`/`N/A` → null). Code validates
only: `cik` (positive int; integral float / digit string normalised)
and `symbol` (fund-symbol pattern) **when those keys exist**, in any
header case. Individually bad records are **quarantined** with reason
codes (`invalid_fund_row`, `invalid_fund_value:<field>`,
`invalid_fund_cik`, `invalid_fund_symbol`) recorded in `rejects`
(provider `sec`); the rest is served flagged `complete=false` with
`rejected` + `reject_reasons` + `reject_reason_counts` (counts sum to
`rejected`) and `missing_reason="quarantined_records_excluded"`.
Schema-level invalidity, or every record quarantined, fails closed
with the reasons stated. The actual field list is not in code and is
therefore **unverified** here; a manifest must enumerate it from a
named stored snapshot, not from this document. Served via
`GET /v1/data/funds/US` (§12) with snapshot envelope; no identity join
is applied to funds rows.

## 11. Listings, FINRA, insider, holdings, exposure, notices, signals, universe

### 11.1 Listings (`listings:nasdaq`, `listings:other`, Nasdaq Trader)

`sources.listings()`; test issues excluded. Per row:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `symbol` | string | Symbol / ACT Symbol | never null | input | — |
| `name` | string | Security Name | never null | input | — |
| `exchange_code` | string | Exchange code (`Q` default for nasdaqlisted) | never null | input | input* |
| `etf` | bool | ETF flag `Y`→true, else false | never null | input | — |
| `source_created` | string | directory file creation time as written | never null | input | — |

Via `/v1/data/listings/{key}` rows additionally get the identity join
(`cik10`, and when resolved `exchange_mic, currency, share_class,
share_class_reason, instrument_id, identity_complete,
identity_missing_reason`; else `identity_complete=false`,
`identity_missing_reason`, `identity_candidates`) — §2.4 rules.
Listings carry no CIK, currency, or share class as stored; those join
values come from the directory/candidate logic only.

### 11.2 Notices (`notices:nasdaq`, Nasdaq Trader headlines RSS)

`sources._notices()`; only `ECA…` items kept. Per row: `id` (string,
`ECA<yyyy>-<n>`), `symbol` (string \| null, parsed from title suffix;
null + no reason sibling), `category` (string enum: `reverse stock
split`\|`stock split`\|`merger`\|`redemption`\|`domicile`\|`dividend`\|
`other`, keyword-derived), `published` (ISO 8601 string), `url`
(constructed TraderNews URL), `effective_date` (always null, no reason
sibling), `status` (fixed `"notice_only"`). Class: input except
`category`/`url` derived. Valuation: — (`effective_date` null is an
honest not-stated, not an N/A candidate). If the source answers an
HTTP error (e.g. 403), collection records
`source_unavailable_http_<code>` as the job status and exits
non-zero — never a silent empty success; `/v1/status` states it as
`source_unavailable_reason` + `missing_reason` with
`complete=false`, and any prior verified snapshot keeps serving,
flagged.

### 11.3 FINRA (`finra:{date}`, Reg SHO daily short-volume file)

`gaps.parse_volume()`. Per row:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `symbol` | string | FINRA Symbol | never null, unique per file | input | — |
| `date` | string (ISO date) | file date (validated against every row) | never null | input | — |
| `volume` | string (exact decimal as reported, trailing zeros kept) | `TotalVolume` only — short/exempt volumes are validated then **discarded**, not served | never null, never rounded | input | input* |
| `volume_integral` | bool | whether `volume` is integral | never null | derived | — |
| `line` | int | 1-based line number in source file (header = 1) | never null | envelope | — |
| `facilities` | string | FINRA `Market` code | never null | input | — |

Served via `/v1/data/finra/{date}` (§12) and consumed by the gaps
report (§11.5). This `volume` is reported short-sale-file total volume,
not exchange consolidated volume; do not equate it with price-row
`volume` (§6.1).

### 11.4 Universe (`GET /v1/universe/{session}?provider=…`)

Wrapper: envelope (§1) + `summary` (below), `provider`,
`providers_included`, `provider_semantics`, `include_incomplete`,
`total`, `limit`, `offset`, `complete`, `incomplete_partitions`
(**int count**, kept for compatibility),
`incomplete_partition_details` (list of partition dicts — the same
list the 409 detail and `completeness.incomplete_partitions`
carry), `rows[]`, identity summary,
`source_url_missing_reason` (string, always present: multiple sources).
409 `INCOMPLETE_PARTITIONS` by default (§0.4).

Row (`universe.audit()` detail + route join): `symbol`, `venue`
(exchange code), `etf` (bool), `unique_sec_match` (bool),
`facts_present` (bool), `archive_symbol` (bool), `last_price`
(**date string \| null — legacy name, not a price value**),
`last_price_date` (date \| null), `last_price_date_by_provider`
(object provider→date), `price_on_date` (bool), `providers_on_date`
(string[]), `price_status` (`observed`\|`older_only`\|`missing`),
`missing_reason` (taxonomy: `not_in_source`\|`stale_source`\|
`no_rows_in_range`\|`unknown`\|null; route may overwrite only when
absent), `source_last_available_date` (date \| null),
`source_last_available_dates` (object provider→date\|null),
`any_event` (bool), identity fields from `instrument_identity`
(`currency, currency_basis, currency_reason, exchange_mic,
exchange_mic_reason, share_class, share_class_reason, instrument_id,
instrument_id_basis`), identity completeness (`identity_complete,
incomplete_for_valuation, identity_missing_fields,
identity_missing_reasons, identity_missing_reason`), plus route-added
`cik`, `cik_missing_reason`, `instrument_id_missing_reason`,
`identity_candidates` (ambiguous only), `source_last_available`
(mirror of `last_price`). A missing price is null, never zero, and
never by itself evidence of a halt/suspension.

Summary: `as_of`, `provider`, `directory_timestamps` (string[]),
`scope` (string), `source_last_available_date`,
`source_last_available_dates`, `stale_source` (bool), `listings`,
`distinct_symbols`, `archive_us_entries`, `symbols_with_prices`,
`partitions_checked`, `incomplete_partitions` (int count),
`incomplete_partition_details` (list), `complete` (bool), counts `etf`,
`unique_sec_match`, `facts_present`, `archive_symbol`, `price_on_date`,
`any_event`, `missing_session_prices`, `universe_total`, `covered`,
`missing`, `explained_missing`, `unexplained_missing`,
`missing_reason_taxonomy` (object reason→explanation),
`price_freshness` (`{source_last_available_date, as_of, age_days,
stale_threshold_days, stale, stale_reason}`), `stale` (bool \| null),
`stale_threshold_days` (int, default 4), `missing_reason_counts`
(object), `all_data_verified` (fixed `false`), `evidence`
`{source_set_sha256, sources (int count), rule, result_sha256}`, and
with `include_sources=true`, `inputs[]` `{dataset, identity, receipt}`.
All summary/row fields are derived except `symbol/venue/etf`; valuation
marks follow §2.2 for identity fields, `—` otherwise.

### 11.5 Session gaps (`GET /v1/universe/{session}/gaps`)

`gaps.investigate()` + route envelope. Top level: `session`,
`universe_total`, `covered`, `missing`, `explained_missing`,
`unexplained_missing`, `missing_reason_taxonomy`, `price_freshness`,
`stale`, `unpriced`, `counts` (object: match-kind counts +
`positive_volume`), `missing_reason_counts`,
`source_last_available_date`, `source_last_available_dates`,
`coverage_evidence`, `activity_source`, `activity_digest`,
`result_sha256`, `scope`, `data[]`, `total`, `limit`, `offset`, plus
envelope fields (§1) set only where the report lacks them.
Row: `symbol`, `venue`, `etf`, `price` (always null — no price is
inferred), `price_status`, `missing_reason`, `last_price_date`,
`source_last_available_date`, `source_last_available_dates`, `match`
(`exact`\|`directory_alias`\|`ambiguous`\|`no_matching_record`),
`finra_symbol` (string \| null), `positive_volume_observed` (bool),
`finra_line` (int \| null), `finra_receipt`, `directory_receipt`,
identity + identity-completeness fields (§11.4), route-added
`source_last_available` (null) + `source_last_available_missing_reason`
when absent. 409 on directory-session mismatch / mixed vintage.

### 11.6 Insider (`insiders:{cik}-{accession}`, SEC Forms 3/4/5)

`sources.insider()`; served via `/v1/data/insiders/{key}` (§12). Per
transaction/holding row:

| Field | Type | Source | Null + reason rule | Class | Valuation |
|---|---|---|---|---|---|
| `kind` | string enum | `nonDerivativeTransaction`\|`derivativeTransaction`\|`nonDerivativeHolding`\|`derivativeHolding` | never null | input | — |
| `issuer` | string \| null | issuer trading symbol | null when filing omits it, no reason sibling | input | — |
| `owners` | string[] | reporting owner names (document-level) | `[]` possible | input | — |
| `security` | string \| null | security title | null when absent, no reason sibling | input | — |
| `date` | string (ISO date) \| null | transaction date | null when absent (holdings), no reason sibling | input | — |
| `code` | string \| null | transaction code | null when absent, no reason sibling | input | — |
| `shares` | string (decimal as written) \| null | transaction shares | null when absent, no reason sibling | input | input* |
| `price` | string (decimal as written) \| null | price per share | null when absent, no reason sibling; no currency field is served | input | input* |
| `direction` | string \| null | `A` (acquired) \| `D` (disposed) | null when absent/empty, no reason sibling | input | — |
| `remaining` | string (decimal as written) \| null | shares owned following transaction | null when absent, no reason sibling | input | input* |

### 11.7 Holdings (`holdings:{cik}-{accession}`, SEC 13F information table)

`sources.positions()`; served via `/v1/data/holdings/{key}`. Row keys
are the subset of known 13F leaves present in the filing (unknown
leaves dropped; absent leaves are absent keys, not nulls; a present
but empty leaf is null). Known leaves: `nameOfIssuer` (string,
required), `cusip` (string, 9-char, required), `titleOfClass`,
`figi`, `value`, `sshPrnamt`, `sshPrnamtType` (`SH`\|`PRN`), `putCall`
(`Put`\|`Call`), `investmentDiscretion`, `otherManager`, `Sole`,
`Shared`, `None` (voting authority; note the literal key `"None"`),
`currency` (ISO 4217). Numeric leaves (`value`, `sshPrnamt`, `Sole`,
`Shared`, `None`) are decimal-validated but served as strings as
written. No reason siblings. Class: input; valuation: `value`,
`sshPrnamt` are `input*`, rest `—`.

### 11.8 Exposure (`exposure:{cik}-{accession}`, 10-K/10-Q inline XBRL)

`sources.exposure()`; served via `/v1/data/exposure/{key}`. Only
dimensioned facts (contexts with explicit members) are kept. Per row:
`dimensions` (object dimension-name → member-name; names are
source-defined, unbounded), `start` (date/datetime string \| null),
`end` (date/datetime string \| null; instant maps to `end`), `concept`
(string), `context` (string, context id), `unit` (string \| null),
`displayed` (string \| null, as displayed), `scale` (string \| null),
`sign` (`-`\|`+`\|null), `format` (string \| null). No computed numeric
value field is served — `displayed`+`scale`+`sign` must be combined by
the consumer. No reason siblings. Class: input; valuation: `displayed`
is `input*`, rest `—`.

### 11.9 Signals (`signals:{symbol}`, local loopback service only)

`sources._signals()`; served via `/v1/data/signals/{key}`. Per row:
`id` (string \| int), `url` (string; loopback http allowed),
`headline` (string), `published_at` (string, ISO date/datetime),
`source` (string). Tags/entities from the upstream payload are used
for filtering then discarded — not served. No sentiment/score field.
Class: input; valuation: —.

## 12. Generic dataset rows (`GET /v1/data/{dataset}/{key}`)

Dataset enum (`routes.DATASETS`, 17): `directory`, `submissions`,
`submissions-archive`, `facts`, `treasury`, `listings`, `notices`,
`macro`, `news`, `funds`, `insiders`, `holdings`, `exposure`, `prices`,
`actions`, `signals`, `finra`. Unknown dataset → 404
`UNKNOWN_DATASET`; non-list snapshot (submissions/facts) → 400
"use the issuer endpoints" — so in practice this route serves the
list-shaped datasets (§2.1, §5.3 archive tables, §6.3, §7.2, §9–§11).
Optional `symbol` filter matches row `symbol` or `ticker`
(case-insensitive). Wrapper: snapshot envelope (§1) + `total`,
`limit`, `offset`, `data[]` (page), `evidence.returned_rows[]`
`{id, filtered_index}`, freshness recomputed from stored-at + job
status; `missing_reason="no_rows_matching_symbol"` /
`"snapshot_has_no_rows"` when empty. Identity join + identity summary
applied for `prices`, `actions`, `directory`, `listings` only
(§6.3/§7.2/§2.4/§11.1); other datasets serve stored rows verbatim.

## 13. Catalog / status / scheduler-health / coverage / evidence / health

### 13.1 Health / readiness

`GET /healthz`: `{alive: bool}` only (503 with `alive:false` when the
DB is unreadable; no envelope, no auth).
`GET /readyz`: `ready` (bool), `missing_stale_or_failed` (string[] of
`dataset:key` requirements), `generated_at`, `source_url` (null),
`sources` (`[]`), `source_url_missing_reason`, `retrieved_at`,
`freshness` (unknown block), `content_sha256` (fingerprint of missing
list), `source_last_available` (null), `missing_reason`,
`completeness`, licence fields. Config-error bodies:
`{ready:false, detail, missing_stale_or_failed:[]}`.

### 13.2 Status (`GET /v1/status?dataset=&limit=&offset=`)

Top level: `generated_at`, `status_rule` (fixed text), `total`,
`limit`, `offset`, `summary` `{fresh, stale, failed, never}` (ints,
whole inventory), `configured_providers` `{sec, massive, twelvedata,
news}` (presence booleans only, never credential values),
`row_counts` `{datasets:{<dataset>:count}, market:{"<provider>/<kind>":
count}, tables:{snapshots,jobs,batches,observations}}` (keys present
only for existing tables; Massive hidden without display rights),
`datasets[]` (page), `market[]`, envelope (§1; hash scope
`"returned datasets page"`).

`datasets[]` entry: `dataset`, `identity`, `last_attempt`
(timestamp \| null), `last_status` (string \| null), `last_success`
(timestamp \| null), `age_seconds` (int \| null), `max_age_seconds`
(int), `status` (`fresh`\|`stale`\|`failed`\|`never`), `source`,
`source_url`, `sources`, `retrieved_at`, `content_sha256`,
`freshness`, `completeness` (complete:null — coverage not asserted),
`missing_reason` (`never_ingested_or_last_refresh_failed` or null),
`source_last_available`, licence fields.
`market[]` entry: `provider`, `kind`, `latest_observed`,
`age_seconds`, `max_age_seconds`, `status`, `batches` (int),
`sources`, `source_url` (null unless exactly one source),
`retrieved_at`, `source_last_available`, `missing_reason` (null),
`freshness`, `completeness` (complete:null), licence fields.
Freshness defaults: news/signals 900s, submissions/facts 3600s, most
others 172800s (env-overridable per dataset).

### 13.3 Scheduler health (`GET /v1/scheduler/health`)

`scheduler.scheduler_health()` minus `state_path` (stripped by the
route; never served), plus `configured_providers` (§13.2) and licence
fields. Top level: `generated_at`, `healthy` (bool),
`state_file_exists` (bool), `collectors[]`, `stale_sources`
(string[]), `failed_sources` (string[]), `never_run` (string[]).
Collector entry: `name`, `enabled` (bool), `disabled_reason`
(string \| null), `cadence` (string), `interval_seconds`
(int \| null), `last_run`, `last_finished`, `next_run` (ISO 8601 \|
null), `last_status` (string \| null), `success` (bool \| null),
`consecutive_failures` (int), `last_error` (redacted string \| null),
`age_seconds` (int \| null), `stale` (bool), `stale_reason`
(string \| null), `overdue` (bool). Always 200 when authenticated;
`healthy` carries the verdict. Job names/cadences are config-defined
(§17) — freeze on the entry field names, not the job list.

### 13.4 Coverage (`GET /v1/coverage`)

Top level: `inputs[]`, `total`, `limit`, `offset`, `count_rule`
(fixed string), `snapshots` (object dataset → summary),
`market_sources` (fixed list incl. `"massive (permission required)"`),
`unsupported` (fixed `["estimates"]` — analyst estimates are explicitly
not served anywhere in this package), envelope (§1; complete:null).
`inputs[]` entry: `dataset`, `identity`, `receipt`
(`/v1/evidence/{digest}`), `source`, `source_url`, `sources`,
`retrieved_at`, `content_sha256`, `freshness`, `stale`,
`completeness` (complete:null), `missing_reason` (null),
`source_last_available`, licence fields.
`snapshots[<dataset>]`: `count`, `oldest`, `newest`,
`source_last_available`, `freshness`, `stale`, `missing_reason`
(null), `usage_scope`, `usage_scopes_allowed`, `valuation_eligible`
(false). Note: this sub-object omits `display_rights` /
`live_use_allowed` / `usage_boundary` (present on inputs and envelope).

### 13.5 Catalog (`GET /v1/catalog?dataset=&prefix=&limit=&offset=`)

Bare JSON list (no top-level envelope; envelope lives on each row).
Row: `dataset`, `identity`, `attempted`, `status`, `fetched`,
`sha256`, `source` (all from jobs/snapshots; `fetched`/`sha256`/
`source` null when never ingested), plus `source_url`, `sources`,
`retrieved_at`, `content_sha256`, `freshness`, `stale`,
`completeness` (complete:null), `missing_reason`
(`never_ingested_or_last_refresh_failed` or null),
`source_last_available`, licence fields.

### 13.6 Evidence receipt (`GET /v1/evidence/{digest}`)

`provenance.receipt()` + route-added `freshness`, `stale`. Fields:
`sha256`, `content_sha256` (same digest), `source`, `source_url`,
`sources` (string[]), `first_stored_at`, `retrieved_at` (null +
`retrieved_at_missing_reason` when unrecorded), `source_last_available`,
`missing_reason` (null), `source_revision` (string \| null), `bytes`
(int, raw length), `dataset` (string; `"market"` for batch receipts),
`identity` (string \| null), `identities[]` (`{dataset, identity}` or
`{dataset:"market", provider, kind, partition}`), `verified` (bool,
always true on a served receipt), `verification` (fixed text: local
digest/replay only, origin not authenticated), `normalizer` (string,
e.g. `us-data/0.9.0` or `us-data/legacy`), licence fields,
`completeness` (complete:null, or bool for batch receipts — then also
top-level `complete` bool and `rejected` int), and for Dolt receipts
only `pages[]` `{source, sha256}`. Unknown digest → 404
`UNKNOWN_EVIDENCE`.

## 14. Input vs calculability/derived split (summary)

**Input fields** (source-reported evidence; the denominator's core):
directory `cik/name/ticker/exchange`; profile projection (§3); fact
value rows (§4.1); normalized filing inputs (§5.1); price
`symbol/date/open/high/low/close/volume` (§6.1); action
`symbol/date/type/numerator/denominator/amount/currency` (§7.1);
treasury `date/rates_percent`; BLS rows; news `headline/url/published`;
funds rows; listings row; notices inputs; FINRA row; insider row;
holdings leaves; exposure row; signals row.

**Identity-join fields** (attached, stated values win):
`currency, exchange_mic, share_class, cik` and their reason siblings,
on candidates, price rows, action rows, universe/gap rows.

**Calculability / derived fields** (computed by this package; a null /
`AMBIGUOUS` / `cannot_validate` here is an honest non-answer, and a
manifest should score these separately from missing inputs):
`instrument_id` (+basis), `identity_complete`,
`incomplete_for_valuation`, `identity_missing_*`, `completeness`,
`freshness`/`stale`, `adjustment_basis` (+source), `open_null_reason`,
`missing`/`missing_reason` derivations, filing URLs + `is_amendment`,
statement `missing[]`, cost-of-revenue `selections` (status/selected/
candidates/dispositions), reconcile group `status`/`value_conflict`,
universe/gap summaries and `missing_reason` taxonomy, bundle section
summaries + `incomplete_sections`, sector honest nulls, same-SIC
peer candidates + candidate-universe counts (§8), macro
reference metadata, catalog/status/coverage/scheduler aggregates,
evidence `verified`/`traceable`/fingerprints, FINRA `volume_integral`,
dolt `activity`.

**Envelope fields**: §1 (provenance, licence, pagination). These should
normally be excluded from a data-completeness denominator or counted
once, not per dataset.

## 15. Valuation-dependent fields (N/A candidates under the academic gate)

Because `valuation_eligible=false` and `live_use_allowed=false` on every
response, the following fields exist only to state valuation readiness /
valuation calculability. A completeness manifest may mark them
not-applicable rather than missing; conversely, their honest null/false
values must never be read as making anything valuation-eligible.

1. `valuation_eligible` (always false — the gate itself).
2. `incomplete_for_valuation` (every surface: candidate, identity
   block, price row, action row, company row, universe/gap row).
3. `identity_complete` insofar as it is the valuation-identity gate
   (currency + MIC + share class); `instrument_id` +
   `instrument_id_basis` (local ID built for instrument-level joins).
4. `adjustment_basis`, `adjustment_basis_source`, legacy `basis`
   (whether prices are usable as raw/adjusted series; `unknown` for
   archive/dolt/twelvedata is a stated non-answer).
5. Bundle `sector`, `sector_missing_reason`, `peers_inputs.*`,
   `classification_version`, industry `version` /
   `version_missing_reason` (peers/sector calculability; sector is
   always null, never derived from SIC).
6. Bundle macro-reference metadata (§9.3): `series_ids`, `units`,
   `frequency`, `vintage` and their reason/basis siblings
   (discount-rate reference calculability).

Explicitly **not** N/A candidates (served academic inputs, marked
`input*` above): OHLCV, dividend amount/date-basis, split ratio, fact
values and statement concepts, SIC code/description, treasury rates,
BLS values, FINRA volume, insider shares/price, holdings
value/shares, exposure displayed values, currency/MIC/share-class
identity values themselves. Their absence is a real data gap even
under the academic gate; only the valuation-readiness *judgements*
about them (items 1–6) are N/A candidates.

Also absent by design (not fields, do not put in any denominator):
analyst estimates (`unsupported:["estimates"]`), price targets,
ratings, sentiment/scores, adjusted close, dividend yield, market cap,
shares outstanding on the statements surface, sector classification,
peer rankings/scores/selection (the same-SIC candidate list in
§8 is unranked identity inputs only), Fed statistical series,
display/redistribution
rights.

## 16. Field counts per dataset (counting rule §0.5)

Counts are distinct named fields in the tables above, envelope (§1)
excluded except where listed, passthrough key sets excluded.

| Section | Dataset / surface | Fields |
|---|---|---|
| §1 | Shared envelope (snapshot + `_envelope` union) | 24 |
| §1 | `evidence` sub-object fields | 11 |
| §1.1 | Resolved-identity block | 15 |
| §2.1 | Directory stored row | 4 |
| §2.2 | Candidate instrument | 24 |
| §2.3 | Company row | 14 |
| §2.4 | Securities join additions | 9 |
| §3 | Profile projection (incl. bundle `entityType`) | 9 |
| §4.1 | Facts known structure (excl. passthrough keys) | 10 |
| §4.2 | Fact-evidence item | 7 |
| §4.3 | Statement concepts (fixed names) | 29 |
| §4.4 | Cost-of-revenue selection entry (incl. candidate fields) | 14 |
| §5.1 | Normalized filing row | 17 |
| §5.2 | Symbol filing addition (`filing_url`) | 1 |
| §6.1 | Price row (typed + join + market-record + licence; excl. 4 provider-specific locator/activity fields) | 58 |
| §6.3 | Snapshot CSV bar (stored) | 8 |
| §6.4 | Combined group | 7 |
| §7.1 | Corporate-action row | 15 table rows + identity/market-record sets from §6.1 |
| §7.2 | Snapshot CSV action (stored) | 4 |
| §8 | Bundle sections | 8 sections, shared wrapper 7 fields (+ provenance sub-object) |
| §9.1 | Treasury row | 2 |
| §9.4 | News row | 3 |
| §11.1 | Listings row | 5 |
| §11.2 | Notices row | 7 |
| §11.3 | FINRA row | 6 |
| §11.6 | Insider row | 10 |
| §11.7 | Holdings known leaves | 14 |
| §11.8 | Exposure row | 10 |
| §11.9 | Signals row | 5 |
| §13.2 | Status datasets[] entry / market[] entry (incl. licence fields) | 23 / 20 |
| §13.3 | Scheduler collector entry | 16 |
| §13.4 | Coverage inputs[] entry (incl. licence) / snapshots summary | 19 / 10 |
| §13.5 | Catalog row (incl. licence fields) | 22 |
| §13.6 | Evidence receipt (incl. licence/freshness; excl. conditional `complete`/`rejected`/`pages`) | 27 |

Unbounded / not counted: submissions & facts whole-document passthrough
keys, raw filing columns (§5.2), funds header fields (§10), BLS row keys
beyond `year/period/value` (§9.2), treasury tenor keys (§9.1),
exposure dimension names (§11.8), scheduler job names (§13.3),
statement concept inner value-row passthrough keys (§4.1).

## 17. Uncertainties and unverified items

Marked here rather than invented in the tables above:

1. **Passthrough shapes are unverified.** SEC submissions/facts whole
   documents, raw filing columns, funds fields, BLS row keys, and
   former-names entries are served verbatim with only the validations
   noted. Their full key sets (e.g. facts `label`/`description`,
   value-row `fy`/`fp`/`frame`, submissions address/phone keys) were
   not enumerated from code because the code does not enumerate them.
2. **`twelvedata` provider reachability — resolved in 1.1.0.**
   `routes.ProviderParam` and universe now accept `twelvedata` as a
   pinned provider; `combined` still excludes it. Its row shape is
   the §6.1 typed bar.
3. **Split currency after join.** `action_identity` gives splits no
   currency fields, but `routes._enrich_action_row` fills missing
   identity fields from the candidate, which can add `currency` to a
   split row. Exact per-provider behaviour was not executed; verify
   against a stored split before freezing.
4. **Universe `incomplete_partitions` type — resolved in 1.1.0.**
   Summary and wrapper top level carry the int count (kept for
   compatibility) plus `incomplete_partition_details` (list); the
   409 detail and `completeness.incomplete_partitions` carry the
   list shape. See §11.4.
5. **Legacy rows.** Pre-migration / legacy stored rows can surface
   fields with different types (integer volume served untouched when
   invalid, missing `missing`/`identity_missing_reasons`; `provider` null +
   reason and canonical `adjustment_basis` are always surfaced). Tables describe the typed contract plus the
   surfacing rules in `provenance.surface_price_fields`; the full
   legacy matrix was not executed.
6. **Library-only surfaces not served over HTTP** (excluded from
   counts): `market.corporate_actions()` validation report
   (`validation:{ok, adjustment_bases, checks, contradictions,
   rejected, cannot_validate}`), `universe.coverage_report()`,
   `market.price_revision_history()`, `accuracy.py`, verification
   modules. If a manifest covers the library API, these need their own
   inventory pass.
7. **Types of passthrough filing fields** (`size`, `is_xbrl`,
   `is_inline_xbrl`, `items`, `filed_at`, `accepted_at`) are not
   validated in code; types above are as-stored, unverified.
8. **`primary_document_url_missing_reason` gap**: null even when the
   URL is null because accession/CIK is missing (only document-absent
   and unsafe-path cases set a reason).
9. **Scheduler job list** (`name`/`cadence` values) is config-defined
   in `scheduler.build_job_defs`; only the entry field names are
   inventoried.
10. **Counts in §16** follow §0.5 and were tallied from the tables in
    this document; if a table row is added/removed, recount before
    freezing a denominator against them.

## 18. Manifest categories (GOJO draft + review)

Scoring-denominator rules for the manifest, recorded as specified.
This section adds no fields and no data: the counts below are
manifest fields, not new API surfaces, and the field tables above
remain the inventory of what is served. The academic gate applies
throughout — an explicit, stated N/A is different from a missing
value, and nothing here licenses inventing a value to fill a field.

| Category | Surface | Manifest fields |
|---|---|---:|
| Cat 1 | Identity | 300 |
| Cat 2 | Statements (latest fiscal year) | — |
| Cat 3 | Filings / evidence | 120 |
| Cat 4 | Prices (latest completed session) | 330 |
| Cat 5 | Partitions | — |
| Cat 6 | Peers (peer-derivation only) | 90 |
| Cat 7 | Bundle | 8 × 30 = 240, plus 3 macro |
| Cat 8 | Contract | 7 items |

Rules per category:

- **Cat 1 — Identity (300).** Identity fields as inventoried above
  (§§1.1, 2, 3). SIC belongs to this category (see Cat 6).
- **Cat 2 — Statements, latest fiscal year.** Scored on the latest
  FY. A cost-of-revenue result of `AMBIGUOUS` or `NOT_REPORTED` is
  scored incorrect, not excused as N/A. `AssetsCurrent` /
  `LiabilitiesCurrent` are explicit N/A for financials — SIC
  6000–6999 — and must be stated as N/A, not left as a silent gap.
  Dividends, share repurchase and `LongTermDebt` are conditional
  N/A: N/A only where the stated condition holds, otherwise a real
  gap. Conflicting aliases resolve to ambiguous, never to a picked
  winner; summed aliases are used only where no reported total
  exists.
- **Cat 3 — Filings / evidence (120).** Filing rows and their
  evidence/provenance fields (§§5, 13.6).
- **Cat 4 — Prices (330), latest completed session.** Prices are
  as of the latest completed session; an earlier session's row is
  not carried forward as current. For a multi-instrument CIK,
  `symbol=` is required (or `instrument_id=`): without a selector
  the CIK price read is 409 `AMBIGUOUS_INSTRUMENT` with candidates,
  and no instrument is picked silently.
- **Cat 5 — Partitions, two-layer.** Partition completeness is
  assessed in two layers, not as a single present/absent flag;
  an incomplete partition is flagged incomplete (§11.4), never
  presented as complete.
- **Cat 6 — Peers (90), peer-derivation only.** Scored on the
  peer-derivation inputs only (§8: unranked same-SIC candidates and
  their stated candidate universe). No SIC double count: SIC is
  counted under Cat 1 identity, not again here.
- **Cat 7 — Bundle, 8 × 30 = 240 + 3 macro.** "Complete" means
  every section is present **and** completeness is stated. A bundle
  that is incomplete by design is scored on the truthfulness of its
  stated completeness, not as if it had claimed to be complete.
- **Cat 8 — Contract (7 items).** An empty universe is not
  complete. A source-unavailable result must carry its stated
  reason; an unexplained absence is not a stated unavailability.
- **Shares outstanding.** `dei:EntityCommonStockSharesOutstanding`
  is an input field, N/A in round 1. It is not a statements-surface
  field (§15); its absence in round 1 is the stated N/A, not a gap
  to fill by derivation.

## 19. Round-3 additions (1.3.0)

- **Statements (§4.3):** alias registry widened generically
  (banks/insurers/retail/energy/tech; us-gaap/ifrs-full/dei).
  Latest FY is decided by period end, not filing fy/fp:
  comparative prior-year columns and Q4/YTD duration rows never
  fill annual slots; 52/53-week years and fiscal-year-change
  transition stubs are labelled in the basis. Unit kind is
  checked per slot (money/per-share/shares); foreign currency
  fills labelled with its own unit, never converted or mixed.
  Summed aliases require same filing (accession), period and
  unit, with components recorded. Alternative aliases resolve by
  scope-breadth priority with narrower variants in
  `also_reported`; conflicting totals stay ambiguous
  (fail-closed). Every fill carries `provenance`.
- **Peers candidate universe (§8):** widen it with
  `python -m us_equity_data_api collect --source peers`
  (`--dry-run`, `--limit`/`--max-companies`, `--offset`,
  `--refresh`, `--delay-seconds` floor 0.1s). Candidate universe
  definition: directory CIKs with a stored submissions snapshot
  carrying an SIC code. Stored submissions are skipped by
  default (rerun = resume); failures are isolated and reported
  as `{code, count, example}` records; before/after candidate
  counts are printed. Companies whose submissions carry no SIC
  remain unclassifiable and are counted, not guessed.
- **Bundle facts (§8):** facts `complete=true` /
  `section_status="complete"` means snapshot present with
  completeness stated. Unreported/ambiguous slots appear in
  `gap_reasons` (`statement_slot_not_reported:<stmt>:<slot>`,
  `statement_slot_ambiguous:...`), `data.statement_gaps`, and
  `data.slots_complete=false`; per-statement `complete` is
  preserved. Malformed/empty/identity-mismatched snapshots stay
  incomplete with reasons; unreadable facts degrade to
  `unavailable`/`facts_snapshot_unreadable`. Every section's
  `section_status` matches its completeness; incomplete or
  unavailable sections always carry `missing_reason` +
  `missing_reasons`. Bundle `complete` is the present+stated
  definition (`completeness_definition` in the response);
  `data_complete` is the stricter all-sections reading.
- **Reject-reason records (contract):** surfaces carry
  `reject_reasons` (sorted codes), `reject_reason_counts`
  (`{code: count}`) and `reject_reason_records`
  (`[{code, count, example?, field?}]`, sorted by code, counts
  identical to the map; example/field are capped safe locators
  only — unsafe free text/URLs/secret markers are dropped).
  Schema: `sec.REJECT_REASON_RECORD_SCHEMA`, surfaced on
  `GET /v1/status` as `reject_reason_record_schema`.
- **Source unavailable (contract):** failed collector attempts
  (e.g. notices HTTP 403) are recorded sanitized and surfaced:
  `source_unavailable {dataset, identity, code, reason,
  http_status, recorded_at, last_success}` on `/v1/status`
  entries plus a top-level list; on `/v1/data/{dataset}/{key}`
  a 404 keeps `code="NOT_INGESTED"` and adds
  `error_code="SOURCE_UNAVAILABLE"` when nothing is stored, a
  stale snapshot is served flagged incomplete with the reason,
  and a fresh snapshot shows the record without being forced
  incomplete.

## 20. Round-4 additions (1.4.0)

- **Statements (§4.3):** `InterestExpenseNonoperating` /
  `InterestExpenseOperating` / `InterestExpenseOther` are
  scope-labelled portions of `interest_expense` (operating +
  nonoperating summed only same filing/period/unit).
  `dividends_paid` alternatives: `DividendsPaid`,
  `CashDividendsPaid`, IFRS `DividendsPaid` (scope unspecified,
  taxonomy in provenance), IFRS operating-classified total,
  `PaymentsOfOrdinaryDividends`, common/preferred/minority
  portions (summed common+preferred+minority, then
  common+preferred, else portion scope), `DividendsCash`
  declared-including-unpaid last. Also net-income diluted
  available-to-common, cash incl. discontinued / due-from-banks,
  debt-and-capital-lease / IFRS borrowings, other capex aliases.
- **Peers (§8):** `sic_index(cik, symbol, sic, sic_description,
  name, source, retrieved_at)` lightweight index; bulk-zip and
  `--fast` rate-limited (<=10/s aggregate) resumable ingest;
  `find_same_sic_peers` index-first, stored fallback; bundle
  `candidate_source` / `sic_index_*` universe counts additive.
- **Corporate actions:** `empty_reason`,
  `action_type_completeness` (splits/dividends separately),
  `collected_partitions`, `gap_reasons`; collected-empty
  complete (`no_actions_reported_by_source`), not-collected
  incomplete with reason, endpoint 200 `data=[]` when collected.
- **Reject records:** exact `reject_records`
  `[{source, record, field, reason}]` on every reject surface
  incl. collector CLI output; `reject_reasons` /
  `reject_reason_counts` counted from records; legacy
  `reject_reason_records` consistent; `reject_record_schema` /
  `reject_fields_schema` on `GET /v1/status`; safe truncated
  locators, unsafe values null, truncation stated when capped.
