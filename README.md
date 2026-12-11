# HTML Table Scraper and Supabase Sync

This project scrapes configured HTML tables and synchronizes their records to Supabase. It uses HTTPX for requests, BeautifulSoup for HTML parsing, and Pydantic for source configuration. Each source can write to its own Supabase destination table.

The scraper runs as a command-line process. It does not load `.env` automatically; provide configuration through process environment variables. Keep the Supabase service-role key on the backend only.

## Requirements

- Python 3.11 or newer
- A Supabase project
- HTTPS access from the worker to the source websites and Supabase
- A configured source with a stable identity field or field combination

## Local setup on Windows

Run these commands from the project directory in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Create a local environment file from the template if you do not already have one:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Edit `.env` and set `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`, and `SCRAPER_SOURCES_JSON`. The service-role key grants backend-level access; never commit `.env` or put this key in frontend code. `.gitignore` excludes `.env` from Git.

In each new PowerShell session, load the `.env` values before starting the scraper. Keep `SCRAPER_SOURCES_JSON` on one physical line as shown in `.env.example`:

```powershell
Get-Content .env | Where-Object { $_ -match '^[A-Za-z_][A-Za-z0-9_]*=' } | ForEach-Object {
    $name, $value = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($name, $value, 'Process')
}
```

You can confirm that the source configuration parsed without printing credentials:

```powershell
python -c "import os,json; print([(s['name'],s.get('destination_table','scraped_records')) for s in json.loads(os.environ['SCRAPER_SOURCES_JSON'])])"
```

## Supabase database setup

Apply the SQL migrations to the same project identified by `SUPABASE_URL`, using the Supabase SQL Editor or your migration workflow:

1. Apply [`migrations/001_scraper_sync.sql`](migrations/001_scraper_sync.sql) to create the default records table, run history, source checkpoints, and reconciliation function.
2. Apply [`migrations/002_configurable_destination_tables.sql`](migrations/002_configurable_destination_tables.sql) to enable reconciliation against a configured destination table. If migration 001 was already applied, apply migration 002 only.
3. Create each additional destination table before using it in configuration.

The scraper’s destination tables share the schema of `public.scraped_records`. Each row contains source metadata and a `data` JSONB object holding the scraped columns; the scraper does not create one database column per HTML header.

For a separate destination, run the following in the Supabase SQL Editor, changing `nigeria_rankings` to your desired lowercase table name:

```sql
create table public.nigeria_rankings
    (like public.scraped_records including all);

alter table public.nigeria_rankings enable row level security;

create trigger nigeria_rankings_touch_updated_at
before update on public.nigeria_rankings
for each row execute function public.touch_scraped_record_updated_at();

notify pgrst, 'reload schema';
```

Repeat this for every distinct destination table. Avoid creating a table for a source until migration 001 has created `public.scraped_records`, which is used as the schema template.

## Configure sources

Set `SCRAPER_SOURCES_JSON` to a JSON array. Each object describes one source. Example:

```dotenv
SCRAPER_SOURCES_JSON=[{"name":"nigeria_rankings","destination_table":"nigeria_rankings","url":"https://www.webometrics.org/nigeria","table_selector":"table.custom-bs-table.table-hover","identity_columns":["university"],"expected_columns":["ranking","world_rank","university"],"numeric_columns":["ranking","world_rank","impact_rank","openness_rank","excellence_rank","growth"],"allowed_domain":"www.webometrics.org","min_records":10,"minimum_record_ratio":0.5,"batch_size":500,"missing_runs":3,"poll_hours":1,"next_page_selector":"a.page-link","max_pages":100}]
```

To configure more than one source, add another comma-separated object inside the same array. Give each source a unique `name`; choose its `destination_table`, URL, table selector, and identity columns independently. A destination table can be shared, but use different destination names when the data should be physically separate.

| Setting | Purpose |
| --- | --- |
| `name` | Unique source identifier used in run history and row metadata. |
| `destination_table` | Lowercase table name in Supabase’s `public` schema. Defaults to `scraped_records`. The table must already exist and have the scraper schema. |
| `url` | HTTPS page URL to scrape. |
| `table_selector` | CSS selector matching the HTML table. |
| `identity_columns` | One or more normalized header names that uniquely identify a row. |
| `expected_columns` | Optional normalized headers that must be present. |
| `numeric_columns` | Optional normalized headers to convert from text to numbers. Other cells remain text. |
| `allowed_domain` | Optional host restriction applied to the source URL, pagination links, and redirects. |
| `next_page_selector` | CSS selector for pagination links. When it matches multiple links, the scraper selects a forward page when it can identify one. |
| `max_pages` | Maximum pages to fetch; defaults to 100. |
| `min_records` | Minimum number of extracted rows required for a run. |
| `minimum_record_ratio` | Minimum fraction of the current active row count required before reconciliation; defaults to `0.5`. |
| `batch_size` | Maximum changed rows per database upsert batch; defaults to 500. |
| `missing_runs` | Consecutive complete runs a record must be absent before it is soft-deactivated; defaults to 3. |
| `poll_hours` | Interval for this source in `--poll` mode. Fractional values are allowed; `0.5` is 30 minutes. The minimum is 30 seconds (`1/120` hour). |
| `timeout_seconds` | HTTP timeout per request; defaults to 20 seconds. |

Headers are normalized by lowercasing, replacing punctuation and whitespace with underscores, and removing surrounding underscores. For example, `World Rank` becomes `world_rank`. Identity values must be present and unique in each extraction. Verify the source’s actual headers and uniqueness before running against production data. A name-based identity can change if the publisher renames an institution.

## Run the scraper

After loading environment variables, run one full pass over all configured sources:

```powershell
python scraping.py --once
```

For continuous polling, run:

```powershell
python scraping.py --poll
```

The polling process runs each source immediately, then schedules it at its own `poll_hours` interval. Keep it running under a process supervisor or worker service. Stop it with **Ctrl+C** locally or through the deployment host’s controls. Run one worker per source; the overlap lock only coordinates jobs inside a single Python process.

The CLI requires exactly one of `--once` or `--poll`. A successful one-time run exits with code `0`; configuration or scraper errors exit nonzero. Logs include a `sync_completed` entry with the source and destination table after success.

## Check results and troubleshoot

In the Supabase SQL Editor, inspect recent runs:

```sql
select source_name, status, extracted, inserted, updated, unchanged,
       flagged_missing, started_at, completed_at, error_message
from public.sync_runs
order by started_at desc
limit 20;
```

Successful runs have `status = 'succeeded'` and a `completed_at` value. For destination data, inspect the configured table and filter by `source_name`.

Common failures:

- **Invalid `SCRAPER_SOURCES_JSON`:** make sure it is valid JSON, with commas between source objects, and on one physical line in `.env`. Reload environment variables after editing the file.
- **`source_state` or `scraped_records` not found:** apply migration 001 to the Supabase project configured by `SUPABASE_URL`.
- **Configured destination table not found:** create the table using the schema instructions above, verify the spelling, and reload the PostgREST schema cache.
- **Pagination loop or incomplete extraction:** verify the table and next-page selectors against the current source HTML. The scraper refuses to reconcile an incomplete extraction.
- **HTTP 200 followed by a failure:** an HTTP response only confirms the page was fetched. Check the later scraper error and `sync_runs.error_message` for database or validation failures.

Existing records in `scraped_records` are not moved when you change `destination_table`. New and changed rows are written to the currently configured destination; prior data remains in its original table unless you migrate it separately.

## Deployment

Deploy this as a long-running backend worker, not as browser code. Install dependencies with `python -m pip install -r requirements.txt`, set `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`, and `SCRAPER_SOURCES_JSON` in the host’s secret/environment settings, then configure the worker command as:

```text
python scraping.py --poll
```

Use a restart policy, monitor worker logs and `sync_runs`, and start with a non-production Supabase project when validating a new source or destination. Polling is periodic, not real-time. ETag and Last-Modified values are saved as checkpoints but conditional HTTP requests are not enabled. JavaScript-rendered pages require a source-specific connector. Multi-replica deployments need a distributed lock if more than one worker can process the same source.

## Development checks

The mocked test suite can be run locally with:

```powershell
python -m pytest -q
```

Tests use mocked HTTP responses and an in-memory fake repository; they do not verify credentials, apply migrations, or write to a live Supabase project.
