"""Reusable, import-safe HTML table scraper and Supabase synchronization CLI."""

from __future__ import annotations

import argparse
import math
import hashlib
import json
import logging
import os
import re
import signal
import threading
import time
from urllib.parse import parse_qs, urljoin, urlparse
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Protocol, Sequence

import httpx
from bs4 import BeautifulSoup
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

LOGGER = logging.getLogger("scraper")
_SOURCE_LOCKS: dict[str, threading.Lock] = {}
_SOURCE_LOCKS_GUARD = threading.Lock()


class ScraperError(RuntimeError):
    """Base error for extraction and synchronization failures."""


class ExtractionError(ScraperError):
    """The configured source could not be extracted completely."""


class IdentityError(ScraperError):
    """A stable, unique record identity could not be established."""


class SyncError(ScraperError):
    """A database synchronization failed."""


class SourceConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    url: str
    table_selector: str
    destination_table: str = "scraped_records"
    identity_columns: tuple[str, ...] = Field(min_length=1)
    next_page_selector: str | None = None
    max_pages: int = Field(default=100, ge=1, le=1000)
    allowed_domain: str | None = None
    expected_columns: tuple[str, ...] = ()
    numeric_columns: tuple[str, ...] = ()
    min_records: int = 1
    minimum_record_ratio: float = Field(default=0.5, ge=0, le=1)
    batch_size: int = Field(default=500, ge=1, le=5000)
    missing_runs: int = Field(default=3, ge=1)
    timeout_seconds: float = Field(default=20, gt=0, le=120)
    # Fractional hours are allowed; the lower bound preserves the 30-second minimum.
    poll_hours: float = Field(default=1, ge=1 / 120, le=8760)

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        parsed = urlparse(value)
        if parsed.scheme != "https" or not parsed.hostname:
            raise ValueError("Source URLs must use HTTPS")
        return value

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Source name cannot be empty")
        return value.strip()

    @field_validator("destination_table")
    @classmethod
    def validate_destination_table(cls, value: str) -> str:
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
            raise ValueError("destination_table must be a lowercase public table name (letters, digits, underscores)")
        return value


@dataclass(frozen=True)
class Extraction:
    records: list[dict[str, Any]]
    complete: bool
    pages_processed: int
    etag: str | None = None
    last_modified: str | None = None


@dataclass(frozen=True)
class SyncSummary:
    status: str
    extracted: int
    inserted: int
    updated: int
    unchanged: int
    flagged_missing: int
    duration_seconds: float


class Repository(Protocol):
    def begin_run(self, source_name: str) -> str: ...
    def load_existing(self, source_name: str, source_ids: Sequence[str]) -> dict[str, str]: ...
    def active_count(self, source_name: str) -> int: ...
    def upsert(self, rows: Sequence[dict[str, Any]]) -> None: ...
    def finish_run(self, run_id: str, status: str, counts: Mapping[str, Any], error: str | None = None) -> None: ...
    def reconcile(self, source_name: str, seen_ids: Sequence[str], missing_runs: int) -> int: ...
    def update_source_state(self, source_name: str, checkpoint: Mapping[str, Any]) -> None: ...


def normalize_column(value: str) -> str:
    value = re.sub(r"\s+", " ", value).strip().casefold()
    return re.sub(r"[^a-z0-9]+", "_", value).strip("_")


def normalize_cell(value: str, *, numeric: bool = False) -> str | int | float | None:
    value = re.sub(r"\s+", " ", value).strip()
    if not value or value.casefold() in {"n/a", "na", "null", "none", "-"}:
        return None
    if not numeric:
        return value
    # Only coerce explicitly configured numeric fields. Text such as "00123" remains
    # unchanged because leading zeroes can carry meaning in source identifiers.
    candidate = value.replace(",", "")
    try:
        number = Decimal(candidate)
        if number.is_finite() and re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)", candidate):
            return int(number) if number == number.to_integral_value() else float(number)
    except InvalidOperation:
        pass
    return value


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def content_hash(data: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(data).encode("utf-8")).hexdigest()


def record_identity(data: Mapping[str, Any], columns: Sequence[str]) -> str:
    absent = [column for column in columns if column not in data or data[column] is None or data[column] == ""]
    if absent:
        raise IdentityError(f"Missing identity column(s): {', '.join(absent)}")
    return canonical_json([data[column] for column in columns])


class HtmlTableConnector:
    def __init__(self, config: SourceConfig, client: httpx.Client | None = None) -> None:
        self.config = config
        self._owns_client = client is None
        self.client = client or httpx.Client(
            timeout=httpx.Timeout(config.timeout_seconds),
            headers={"User-Agent": "ConfiguredTableSync/1.0 (+operator contact in source configuration)"},
            follow_redirects=True,
        )

    def close(self) -> None:
        if self._owns_client:
            self.client.close()

    def extract(self) -> Extraction:
        parsed = urlparse(self.config.url)
        if self.config.allowed_domain and parsed.hostname != self.config.allowed_domain:
            raise ExtractionError("Source URL is outside the configured allowed domain")
        records: list[dict[str, Any]] = []
        visited: set[str] = set()
        url: str | None = self.config.url
        etag: str | None = None
        last_modified: str | None = None
        pages = 0
        while url:
            if url in visited:
                raise ExtractionError("Pagination loop detected")
            visited.add(url)
            final_host = urlparse(url).hostname
            if self.config.allowed_domain and final_host != self.config.allowed_domain:
                raise ExtractionError("Pagination link points outside the configured allowed domain")
            response = self._get_with_retry(url)
            final_url = urlparse(str(response.url))
            if self.config.allowed_domain and final_url.hostname != self.config.allowed_domain:
                raise ExtractionError("HTTP redirect left the configured allowed domain")
            if pages == 0:
                etag, last_modified = response.headers.get("ETag"), response.headers.get("Last-Modified")
            soup = BeautifulSoup(response.text, "html.parser")
            table = soup.select_one(self.config.table_selector)
            if table is None:
                raise ExtractionError(f"Table selector matched no table for {self.config.name}")
            header_row = table.find("tr")
            headers = [normalize_column(cell.get_text(" ", strip=True)) for cell in header_row.find_all(["th", "td"])] if header_row else []
            if not headers or any(not header for header in headers) or len(set(headers)) != len(headers):
                raise ExtractionError("Table headers are empty or ambiguous")
            if self.config.expected_columns and not set(self.config.expected_columns).issubset(headers):
                raise ExtractionError(f"Expected columns missing: {sorted(set(self.config.expected_columns) - set(headers))}")
            for row in table.find_all("tr"):
                if row is header_row:
                    continue
                cells = row.find_all("td")
                if not cells:
                    continue
                if len(cells) != len(headers):
                    raise ExtractionError(f"Malformed row has {len(cells)} cells; expected {len(headers)}")
                records.append({key: normalize_cell(cell.get_text(" ", strip=True), numeric=key in self.config.numeric_columns) for key, cell in zip(headers, cells)})
            pages += 1
            next_selector = self.config.next_page_selector or 'a[rel="next"], .pagination .next a, a[aria-label="Next"]'
            next_links = [link for link in soup.select(next_selector) if link.get("href")]
            if not self.config.next_page_selector and next_links:
                raise ExtractionError("Pagination detected but next_page_selector is not configured")
            next_link = self._choose_next_link(next_links, str(response.url), visited)
            next_url = urljoin(str(response.url), str(next_link.get("href"))) if next_link else None
            if next_url and pages >= self.config.max_pages:
                raise ExtractionError("Pagination exceeded configured max_pages")
            url = next_url
        if len(records) < self.config.min_records:
            raise ExtractionError(f"Extraction returned {len(records)} rows; minimum is {self.config.min_records}")
        return Extraction(records, True, pages, etag, last_modified)

    @staticmethod
    def _choose_next_link(links: Sequence[Any], current_url: str, visited: set[str]) -> Any | None:
        """Choose the forward page from a selector that may match all page links."""
        candidates = [
            (link, urljoin(current_url, str(link.get("href"))))
            for link in links
        ]
        candidates = [(link, target) for link, target in candidates if target not in visited]
        if not candidates:
            # A configured selector can match the current/previous page as well as
            # the next one. Treat that as the end only when no forward link exists.
            return None

        def is_next(link: Any) -> bool:
            label = " ".join((
                str(link.get_text(" ", strip=True)),
                str(link.get("aria-label", "")),
                " ".join(link.get("rel", [])) if isinstance(link.get("rel"), list) else str(link.get("rel", "")),
            )).casefold()
            return any(token in label for token in ("next", "»", "›", "→"))

        semantic = [(link, target) for link, target in candidates if is_next(link)]
        if semantic:
            return semantic[0][0]

        current_page_values = parse_qs(urlparse(current_url).query).get("page", ["1"])
        try:
            current_page = int(current_page_values[0])
        except (TypeError, ValueError):
            current_page = 1
        forward: list[tuple[int, Any]] = []
        has_page_links = False
        for link, target in candidates:
            page_values = parse_qs(urlparse(target).query).get("page", [])
            if not page_values:
                continue
            has_page_links = True
            try:
                page_number = int(page_values[0])
            except ValueError:
                continue
            if page_number > current_page:
                forward.append((page_number, link))
        if forward:
            return min(forward, key=lambda item: item[0])[1]
        if has_page_links:
            return None
        return candidates[0][0]

    def _get_with_retry(self, url: str) -> httpx.Response:
        last_error: httpx.HTTPError | None = None
        for attempt in range(3):
            try:
                response = self.client.get(url)
                if response.status_code == 429 or response.status_code >= 500:
                    if attempt < 2:
                        retry_after = response.headers.get("Retry-After", "")
                        delay = float(retry_after) if retry_after.isdigit() else 0.5 * (2**attempt)
                        time.sleep(min(delay, 10))
                        continue
                response.raise_for_status()
                return response
            except httpx.HTTPError as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(0.5 * (2**attempt))
        raise ExtractionError(f"HTTP retrieval failed for {self.config.name}: {last_error}") from last_error


def validate_records(records: Iterable[Mapping[str, Any]], config: SourceConfig) -> list[tuple[str, dict[str, Any], str]]:
    validated: list[tuple[str, dict[str, Any], str]] = []
    seen: set[str] = set()
    for record in records:
        data = dict(record)
        source_id = record_identity(data, config.identity_columns)
        if source_id in seen:
            raise IdentityError(f"Duplicate source identity in extraction: {source_id}")
        seen.add(source_id)
        digest = content_hash(data)
        validated.append((source_id, data, digest))
    if not validated:
        raise ExtractionError("Refusing to synchronize an empty extraction")
    return validated


def synchronize(config: SourceConfig, extraction: Extraction, repository: Repository) -> SyncSummary:
    with _SOURCE_LOCKS_GUARD:
        lock = _SOURCE_LOCKS.setdefault(config.name, threading.Lock())
    if not lock.acquire(blocking=False):
        raise SyncError(f"A synchronization is already running for {config.name}")
    try:
        return _synchronize_locked(config, extraction, repository)
    finally:
        lock.release()


def _synchronize_locked(config: SourceConfig, extraction: Extraction, repository: Repository) -> SyncSummary:
    started = time.monotonic()
    configure_destination = getattr(repository, "configure_destination", None)
    if callable(configure_destination):
        configure_destination(config.name, config.destination_table)
    run_id = repository.begin_run(config.name)
    counts: dict[str, Any] = {"extracted": 0, "inserted": 0, "updated": 0, "unchanged": 0, "flagged_missing": 0}
    try:
        if not extraction.complete or extraction.pages_processed < 1:
            raise ExtractionError("Extraction is incomplete; reconciliation is prohibited")
        entries = validate_records(extraction.records, config)
        counts["extracted"] = len(entries)
        prior_active = repository.active_count(config.name)
        ratio_floor = math.ceil(prior_active * config.minimum_record_ratio)
        if len(entries) < max(config.min_records, ratio_floor):
            raise ExtractionError(f"Extraction returned {len(entries)} rows, below the configured completeness floor of {max(config.min_records, ratio_floor)}")
        ids = [entry[0] for entry in entries]
        existing = repository.load_existing(config.name, ids)
        pending: list[dict[str, Any]] = []
        for source_id, data, digest in entries:
            previous = existing.get(source_id)
            if previous == digest:
                counts["unchanged"] += 1
                continue
            counts["inserted" if previous is None else "updated"] += 1
            pending.append({"source_name": config.name, "source_id": source_id, "data": data, "content_hash": digest})
        for offset in range(0, len(pending), config.batch_size):
            repository.upsert(pending[offset : offset + config.batch_size])
        # This generic extract is a single page; multi-page sources must supply a connector
        # whose completion flag means every configured page was reached.
        counts["flagged_missing"] = repository.reconcile(config.name, ids, config.missing_runs) if extraction.complete else 0
        repository.update_source_state(config.name, {
            "etag": extraction.etag,
            "last_modified": extraction.last_modified,
            "last_successful_checkpoint": datetime.now(timezone.utc).isoformat(),
        })
        repository.finish_run(run_id, "succeeded", counts)
    except Exception as exc:
        try:
            repository.finish_run(run_id, "failed", counts, str(exc))
        except Exception:
            LOGGER.exception("Failed to mark synchronization run as failed")
        raise SyncError(f"Synchronization failed for {config.name}: {exc}") from exc
    duration = time.monotonic() - started
    LOGGER.info(
        "sync_completed source=%s destination_table=%s extracted=%s inserted=%s updated=%s unchanged=%s flagged_missing=%s duration_seconds=%.3f",
        config.name,
        config.destination_table,
        counts["extracted"],
        counts["inserted"],
        counts["updated"],
        counts["unchanged"],
        counts["flagged_missing"],
        duration,
    )
    return SyncSummary("succeeded", counts["extracted"], counts["inserted"], counts["updated"], counts["unchanged"], counts["flagged_missing"], duration)


def source_configs_from_env() -> list[SourceConfig]:
    raw = os.getenv("SCRAPER_SOURCES_JSON", "[]")
    try:
        values = json.loads(raw)
        if not isinstance(values, list):
            raise ValueError("SCRAPER_SOURCES_JSON must be a JSON array")
        return [SourceConfig.model_validate(value) for value in values]
    except (json.JSONDecodeError, ValidationError, ValueError) as exc:
        raise ScraperError(f"Invalid SCRAPER_SOURCES_JSON: {exc}") from exc


def supabase_repository() -> Repository:
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    if not url or not key:
        raise ScraperError("Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY in the backend environment")
    try:
        from supabase import create_client
    except ImportError as exc:
        raise ScraperError("Install dependencies from requirements.txt to use Supabase") from exc
    return SupabaseRepository(create_client(url, key))


class SupabaseRepository:
    def __init__(self, client: Any) -> None:
        self.client = client
        self._destination_tables: dict[str, str] = {}

    def configure_destination(self, source_name: str, table_name: str) -> None:
        self._destination_tables[source_name] = table_name

    def _destination(self, source_name: str) -> str:
        return self._destination_tables.get(source_name, "scraped_records")

    def begin_run(self, source_name: str) -> str:
        self.client.table("source_state").upsert({"source_name": source_name, "last_attempted_sync": datetime.now(timezone.utc).isoformat()}, default_to_null=False).execute()
        result = self.client.table("sync_runs").insert({"source_name": source_name, "status": "running"}).execute()
        return str(result.data[0]["id"])

    def load_existing(self, source_name: str, source_ids: Sequence[str]) -> dict[str, str]:
        table_name = self._destination(source_name)
        existing: dict[str, str] = {}
        for offset in range(0, len(source_ids), 500):
            batch = list(source_ids[offset : offset + 500])
            if not batch:
                continue
            result = self.client.table(table_name).select("source_id,content_hash").eq("source_name", source_name).in_("source_id", batch).execute()
            existing.update({str(row["source_id"]): str(row["content_hash"]) for row in result.data})
        return existing

    def active_count(self, source_name: str) -> int:
        table_name = self._destination(source_name)
        result = self.client.table(table_name).select("id", count="exact").eq("source_name", source_name).eq("is_active", True).limit(1).execute()
        return int(result.count or 0)

    def upsert(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            table_name = self._destination(str(rows[0]["source_name"]))
            self.client.table(table_name).upsert(list(rows), on_conflict="source_name,source_id", default_to_null=False).execute()

    def finish_run(self, run_id: str, status: str, counts: Mapping[str, Any], error: str | None = None) -> None:
        self.client.table("sync_runs").update({**dict(counts), "status": status, "completed_at": datetime.now(timezone.utc).isoformat(), "error_message": error}).eq("id", run_id).execute()

    def reconcile(self, source_name: str, seen_ids: Sequence[str], missing_runs: int) -> int:
        # The SQL function performs absence tracking and soft-deactivation atomically.
        table_name = self._destination(source_name)
        result = self.client.rpc("reconcile_scraped_records", {"p_table_name": table_name, "p_source_name": source_name, "p_seen_ids": list(seen_ids), "p_missing_runs": missing_runs}).execute()
        return int(result.data or 0)

    def update_source_state(self, source_name: str, checkpoint: Mapping[str, Any]) -> None:
        self.client.table("source_state").upsert({"source_name": source_name, "last_successful_sync": datetime.now(timezone.utc).isoformat(), "last_successful_checkpoint": checkpoint}, default_to_null=False).execute()


def run_source(config: SourceConfig, repository: Repository) -> SyncSummary:
    connector = HtmlTableConnector(config)
    try:
        extraction = connector.extract()
        return synchronize(config, extraction, repository)
    finally:
        connector.close()


def run_polling(configs: Sequence[SourceConfig], repository: Repository, stop: threading.Event) -> None:
    next_run = {config.name: time.monotonic() for config in configs}
    while not stop.is_set():
        for config in configs:
            if stop.is_set():
                break
            if time.monotonic() < next_run[config.name]:
                continue
            try:
                run_source(config, repository)
            except Exception:
                LOGGER.exception("sync_failed", extra={"source": config.name})
            next_run[config.name] = time.monotonic() + config.poll_hours * 3600
        if stop.is_set():
            break
        next_due = min(next_run.values(), default=time.monotonic() + 3600)
        stop.wait(max(0, next_due - time.monotonic()))


def main() -> int:
    parser = argparse.ArgumentParser(description="Synchronize configured HTML tables with Supabase")
    parser.add_argument("--once", action="store_true", help="Run one synchronization cycle")
    parser.add_argument("--poll", action="store_true", help="Poll sources using configured intervals")
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        configs = source_configs_from_env()
        if not configs:
            raise ScraperError("Configure at least one source in SCRAPER_SOURCES_JSON")
        if args.once == args.poll:
            parser.error("Specify exactly one of --once or --poll")
        repository = supabase_repository()
        if args.once:
            for config in configs:
                run_source(config, repository)
            return 0
        stop = threading.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda _signum, _frame: stop.set())
        run_polling(configs, repository, stop)
        return 0
    except (ScraperError, ValidationError) as exc:
        LOGGER.error("scraper_stopped: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
