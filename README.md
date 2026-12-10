# HTML table to Supabase synchronization

The project fetches configured static HTML tables with HTTPX, parses them with BeautifulSoup, normalizes headers and cells, validates stable record identities, hashes normalized source data, and writes changed rows in batches to Supabase. The scraper is import-safe; network/database work runs only via the CLI.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the project assessment, roadmap, schema choices, and deployment constraints.

## Setup

1. Use Python 3.11 or newer and install `requirements.txt` in a virtual environment.
2. Copy `.env.example` to `.env` and set the Supabase project URL and backend service-role key. Keep `.env` out of version control and never ship the service-role key to a frontend.
3. Configure `SCRAPER_SOURCES_JSON` with source pages, CSS table selectors, verified normalized identity columns, and polling intervals. The example uses the source's `university` field as identity and current ranking headers as numeric columns; this is a practical source key, not an immutable publisher ID. A rename is consequently treated as a new identity. The scraper fails on missing or duplicate identities.
4. Apply `migrations/001_scraper_sync.sql` to the intended Supabase project through its migration workflow. Review the target project before applying.

The legacy script scraped the Nigeria institutions list and the Adekunle Ajasin University history table, but did not establish record identities. Configure these as separate sources after verifying headers and stable keys. Numeric coercion is configured per source column; all other values remain text.

## Run

Load environment variables from the backend environment (or a local dotenv runner) and start one full cycle with `python scraping.py --once`. Run `python scraping.py --poll` under a process supervisor for recurring polling. In-process overlapping runs for a source are rejected. Use one worker per source; multi-replica deployments need a distributed lock before enabling concurrent polling. `poll_seconds` is configurable per source.

HTTP ETag and Last-Modified values are saved in `source_state` for checkpoints, but conditional GET is not enabled yet. The connector supports configured next-page links and detects common unconfigured pagination controls; sources requiring JavaScript rendering need a source-specific connector that reports `complete=True` only after all expected pages are visited. Polling is periodic and is not real-time synchronization.

## Change detection and safety

The identity tuple is serialized deterministically. SHA-256 is computed from normalized source data only. The repository queries existing hashes only for observed IDs and upserts only new or changed rows. Extraction must meet both an absolute row minimum and a configurable fraction of the currently active count before reconciliation. Successful complete syncs update last-seen state and increment absence counters; records are soft-deactivated only after the configured number of consecutive complete runs. Empty or incomplete extraction fails before reconciliation. A failed database operation marks the sync run failed and propagates an error.

The supplied SQL creates generic JSONB records, run history, and per-source checkpoints with source-scoped unique keys and indexes. RLS is enabled with no browser-role policies; the service-role key is backend-only. Supabase's `reconcile_scraped_records` RPC performs presence tracking and conservative soft deactivation. No source webhook/feed has been verified; use polling until a specific source notification mechanism is confirmed.

## Adding a source

Add a JSON object to `SCRAPER_SOURCES_JSON` with a unique `name`, HTTPS `url`, CSS `table_selector`, `identity_columns` matching normalized headers, and a matching `allowed_domain`. Optionally set `expected_columns`, `min_records`, `batch_size`, `missing_runs`, and `poll_seconds`. For pagination or custom normalization, implement an `HtmlTableConnector` compatible source adapter and keep it separate from the generic synchronization engine.

## Recovery and testing

Inspect `sync_runs` for failed executions and error messages. Re-run the command after correcting the source or database issue; writes are idempotent by `(source_name, source_id)`. Never manually deactivate records based on a failed/incomplete run. Unit tests use mocked HTTP responses and an in-memory fake repository: `pytest -q`.

For production, run the polling command as a supervised backend worker, keep credentials in a secret manager, monitor failed runs/logs, and use a dedicated Supabase project for integration testing. No live Supabase environment or credentials are included in this repository.
