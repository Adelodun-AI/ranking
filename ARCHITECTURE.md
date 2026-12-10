# Architecture assessment and implementation roadmap

## Existing project

The project currently consists of one script, `scraping.py`. It fetches the Webometrics Nigeria institutions page and an Adekunle Ajasin University page with `requests`, parses two hard-coded HTML table class strings with BeautifulSoup, and puts rows into pandas DataFrames. Numeric conversion is applied only to the second table. There is no package or dependency manifest, configuration layer, test suite, database client, schema, migration, scheduling mechanism, logging strategy, or documentation beyond the script.

## Gaps and risks

- Requests have no timeout, retry policy, status check, connection reuse, or conditional request support.
- A missing table causes an unhelpful attribute error; headers, row widths, duplicates, and empty extraction are not validated.
- The two page/table definitions are embedded in procedural code, and importing the module performs network requests.
- The ranking-history table has no evident stable row identifier in the current code. A year/edition pair may be suitable for the university history, but must be checked against actual extracted data; row position is not a safe identity.
- There is no Supabase configuration or persistence path. Synchronization, run state, polling, safe reconciliation, and recovery are absent.
- The brief does not supply credentials or confirm the desired Supabase project/table ownership. Database writes and destructive reconciliation must therefore be configured and explicitly operated by the project owner.

## Target architecture

Keep source-specific page and table configuration in a scraper module, and put reusable HTTP retrieval, normalization, identity, hashing, and synchronization in import-safe modules. Use HTTPX and BeautifulSoup for static pages, Pydantic for configuration/record validation, and the Supabase Python client as the sole database access layer. Keep credentials server-side in environment variables. Treat the existing two pages as separate sources/tables until their identity and data semantics are verified.

## Roadmap

1. **Assessment (complete):** record the current structure, gaps, and constraints here.
2. **Extraction and normalization (implemented):** import-safe HTTPX/BeautifulSoup connector, bounded retries, configured pagination, canonical headers, opt-in numeric coercion, minimum-size checks, and mocked extraction tests.
3. **Persistence foundation (implemented, migration not applied):** generic SQL schema and Supabase repository with source-scoped uniqueness, batch upserts, and indexes.
4. **Identity and change detection (implemented):** configured identity fields, duplicate/missing identity rejection, deterministic SHA-256 hashes, and new/updated/unchanged classification.
5. **Synchronization and recovery (implemented):** run tracking, checkpoint persistence, idempotent upserts, configurable batching, transient HTTP retries, failed-run propagation, and in-process overlap rejection.
6. **Automatic operation and reconciliation (implemented with limits):** configurable polling, graceful process shutdown, pagination completeness checks, extraction-size safeguards, and repeated-run soft deactivation. Multi-replica locking and conditional HTTP requests are not implemented.
7. **Integration and operations (partially complete):** setup, migration, polling, recovery, and test instructions are documented; mocked tests pass. A live Supabase integration and source-specific production run remain pending credentials, migration application, and identity verification.

## Implementation status and remaining decisions

The former import-time script has been replaced with `scraping.py`, an environment-driven CLI. Added `migrations/001_scraper_sync.sql`, `.env.example`, `requirements.txt`, `tests/test_scraping.py`, and the operator guide in `README.md`. Ten mocked tests pass and both Python files compile. No live Supabase credentials were present, so the migration and remote integration have not been run.

The current Webometrics Nigeria table exposes a University column, used as the example identity in `.env.example`. This is a practical name key, not an immutable publisher identifier; verify uniqueness and behavior before production use. A name change will be treated as a new record. The Adekunle Ajasin history page needs a separate source entry and verified composite key, likely based on its Year and Edition columns, before syncing.

Source-page research did not verify a webhook, RSS feed, or public change API. The implementation therefore polls. ETag and Last-Modified are stored as checkpoints but are not yet sent as conditional request headers. Polling is periodic, not real-time. The lock protects only overlapping runs inside one Python process; deploy one worker per source unless a distributed lock is added. JavaScript-rendered sources need a Playwright-based adapter only if static HTTP extraction proves insufficient.

## Schema and deployment decisions

Use a generic JSONB record table keyed by `(source_name, source_id)` so additional sources do not require one database table per website. A content hash supports change detection; first/last seen, active status, and timestamps support history. Separate run and source-state tables record outcomes and checkpoints. Apply schema SQL through a Supabase migration process. The service-role key belongs only in the backend environment. Do not run a production migration or synchronization without the project owner's Supabase URL/key and chosen deployment environment.

## Testing strategy

Use pytest with mocked HTTP responses for the extraction path and a fake repository for synchronization logic. Cover malformed and empty tables, normalization, deterministic hashes, identity errors, duplicate rows, new/changed/unchanged classification, batch failure, incomplete extraction, and safe reconciliation. Database integration checks should target a dedicated non-production Supabase project. No tests should mutate production data.

## Deployment considerations

Run an initial full sync explicitly, then operate polling as a scheduled/long-running backend process with frequency and batch sizes configured through environment variables. Use a single worker or a database lock to prevent overlap. Provide health/log output and restart behavior through the deployment platform. Polling is not real-time; only enable it after checking the source's terms and available change signals.
