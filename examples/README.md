# Examples

Academic purposes, not production. `live_use_allowed=false`,
`valuation_eligible=false` in every response until data rights change.

- `sample-30-symbols.txt` — sample symbol list only; any symbols work.
- CIK-first bundle: `GET /v1/companies/{cik}/bundle`
- Directory: `GET /v1/companies?limit=100&offset=0`
- Prices (provider pinning required):
  `GET /v1/companies/{cik}/prices?provider=dolt`
- Corporate actions: `GET /v1/companies/{cik}/corporate-actions?provider=dolt`
- Scheduler health: `GET /v1/scheduler/health`
- Identity backfill: `python -m us_equity_data_api.collectors.archive --identity --dry-run`
- Coverage report: `python -m us_equity_data_api.collectors.universe DAY PROVIDER --coverage`

All `/v1/` routes require `Authorization: Bearer <DATA_API_KEY>`
(32+ characters). Missing data is `null` plus a reason, never zero.
