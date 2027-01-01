# Evidence contract — US Equity Data API 0.8.0

Use the separate service server-to-server. Keep raw inputs, retrieval time
and reporting periods distinct. All URLs below use the authenticated local
API.

Provenance in this system proves **internal consistency, not origin
authentication**: a receipt shows that the served data replays exactly from
the raw bytes stored locally under a SHA-256 digest. It does not prove the
named source really sent those bytes, that the bytes are current, or that
the source permits display. Anyone who can write the database can insert
fabricated raw bytes with a matching body; protect the database
accordingly. The normalizer version stamped on evidence is
`us-data/0.9.0`. `retrieved_at` may be null when the true retrieval time is
unknown; `stored_at` records when the snapshot was written locally.
Incomplete partitions are flagged as incomplete rather than certified as
complete data.

The derived-data evidence files shipped with earlier packages were removed
in 0.5.0 and are not redistributed; see RELEASE.md. The contract below is
unchanged in substance and is exercised by the verify scripts against your
own collected database.

## Trace a number

1. Request /v1/issuers/AAPL/evidence/Assets?unit=USD. Each observation carries the filing accession, period, original unit, filing link, pointer into Company Facts and an evidence ID. Check all fields needed by your formula. A repeated period in an amendment is a separate observation.
2. Follow the receipt URL — only after checking it stays on the same origin under /v1/ (the bundled verify scripts do this before sending the key). The API recomputes the SHA-256 digest from stored source bytes. The first stored time can differ from a later refresh time. A digest proves byte consistency against the local record. It does not prove an issuer statement is true or that the source permits display.
3. Use /v1/stocks/AAPL/combined/prices?start=2026-12-31&end=2026-12-31 or replace prices with actions. Each returned candidate has its own origin, retrieval/storage time, digest, partition, date, completeness flag and record identifier. A DoltHub locator uses a zero-based page index, including the count page, and zero-based row within that page. Follow the receipt for the exact SQL request and page digest. The enclosing digest identifies the saved bundle.
4. Use /v1/universe/2026-12-31?provider=combined&include_sources=true for the list of inputs to the coverage calculation. Count exact session matches once per listing and divide by the count of non-test directory rows. The API supplies a deterministic input-set hash and a result hash. Independent checks are in verify_combined.py.

For calculations in a consuming application persist the formula identifier, formula version, input IDs, source units, period bounds, availability cutoff, exact input values, rounding convention and result. Record thresholds and rule versions for risk findings. When parent evidence, applicable units, rights, reporting duration or a resolvable identity is missing, withhold the dependent claim and explain the missing link. Do not cite an AI explanation as the source. This protocol is for the consuming application; this service does not implement any report renderer.

## Checks and boundaries

- The snapshot reader recomputes the source digest and reparses the stored original before returning data. Metadata and selected views inherit the full snapshot receipt. Filtered row indices refer to filtered output. Historical snapshots are retained by digest.
- Market inserts record normalized checksums. SQLite triggers invalidate the verification record when a batch or its observations change. Run python -m us_equity_data_api.verification.sources_check to replay provider parsers and compare every active row against a copy of the database; it never writes the live database. Add --certify only when you intend to write verified_batches into the live database (0.3 upgrade path). A mismatch blocks verification. Keep backups and protect the database. The local checks do not constitute an externally signed audit log.
- The combined view groups by date and type. It compares reported closes, dividend amounts or split ratios. Different date bases or adjustment bases stay separate. Agreement on the reported close says nothing about high, low, open or other fields. Matching values from two feeds may share an upstream source. Never count duplicate reports as distinct events.
- Current provider rows remain ineligible for automatic valuation. On missing permissions, unverified adjustment basis or unresolved conflict, the service preserves candidates for evidence review. A zero-volume row is labelled separately. No prior close is substituted. Incomplete partitions are flagged, not silently certified.
- The evidence service supports source verification, not public redistribution. Only use a provider within its permitted scope; see NOTICE.

## Primary records and alternatives

- US listing directory definitions and source codes: https://www.nasdaqtrader.com/trader.aspx?id=symboldirdefs
- DoltHub public database: https://www.dolthub.com/repositories/post-no-preference/stocks . Raw data source provenance and commercial rights remain unconfirmed; rows are research candidates only.
- Apple declaration, record and payment history: https://investor.apple.com/dividend-history/default.aspx
- Nasdaq corporate-action notices: https://www.nasdaqtrader.com/rss.aspx?feed=currentheadlines&categorylist=105
- SEC data interfaces: https://www.sec.gov/search-filings/edgar-application-programming-interfaces
- Historical archive: https://github.com/securities-js/market-data . Credit securities-js/market-data under its stated CC BY 4.0 terms. Original upstream restrictions still require assessment.
- Other potential feeds reviewed include Alpaca historical bars and corporate actions, https://docs.alpaca.markets/us/reference/stockbars and https://docs.alpaca.markets/us/reference/corporateactions-1 . No authenticated data from these feeds was counted. ETF holding valuations, estimated prices and stale quotes were excluded as closing-price substitutes.

## FINRA volume

The independent check uses the FINRA daily file (for the measured session, https://cdn.finra.org/equity/regsho/daily/CNMSshvol20261231.txt) and case-sensitive CQS or Nasdaq aliases in the listing directory. The line number is one-based, including the header. Unmatched tickers keep a null price and no inference about inactivity. The prior-session report includes the query URLs, page digests and matched symbols. Its source is the same DoltHub database used for prices.
