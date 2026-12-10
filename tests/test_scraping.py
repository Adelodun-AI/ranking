from __future__ import annotations

import httpx
import pytest

from scraping import (
    Extraction,
    ExtractionError,
    HtmlTableConnector,
    IdentityError,
    SourceConfig,
    SyncError,
    content_hash,
    normalize_cell,
    normalize_column,
    synchronize,
)


def config(**overrides):
    values = {
        "name": "sample",
        "url": "https://example.com/data",
        "table_selector": "table.records",
        "identity_columns": ["code"],
        "allowed_domain": "example.com",
        "min_records": 1,
    }
    values.update(overrides)
    return SourceConfig(**values)


def response(html: str) -> httpx.Response:
    return httpx.Response(200, text=html, headers={"ETag": '"abc"'})


def test_extract_html_table_and_normalize_cells():
    client = httpx.Client(transport=httpx.MockTransport(lambda _: response(
        "<table class='records'><tr><th> Code </th><th>Value Name</th></tr>"
        "<tr><td> A1 </td><td> 1,200 </td></tr></table>"
    )))
    extraction = HtmlTableConnector(config(numeric_columns=["value_name"]), client).extract()
    assert extraction.records == [{"code": "A1", "value_name": 1200}]
    assert extraction.etag == '"abc"'


@pytest.mark.parametrize("html", ["<div>missing</div>", "<table class='records'><tr><th>Code</th></tr></table>"])
def test_missing_or_empty_table_fails(html):
    client = httpx.Client(transport=httpx.MockTransport(lambda _: response(html)))
    with pytest.raises(ExtractionError):
        HtmlTableConnector(config(), client).extract()


def test_malformed_row_fails():
    html = "<table class='records'><tr><th>Code</th><th>Value</th></tr><tr><td>A1</td></tr></table>"
    with pytest.raises(ExtractionError, match="Malformed row"):
        HtmlTableConnector(config(), httpx.Client(transport=httpx.MockTransport(lambda _: response(html)))).extract()


def test_pagination_follows_configured_next_link():
    first = "<table class='records'><tr><th>Code</th></tr><tr><td>A</td></tr></table><a class='next' href='/data?page=2'>Next</a>"
    second = "<table class='records'><tr><th>Code</th></tr><tr><td>B</td></tr></table>"
    def handler(request):
        return response(first if "page=2" not in str(request.url) else second)
    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = HtmlTableConnector(config(next_page_selector="a.next"), client).extract()
    assert result.pages_processed == 2
    assert result.records == [{"code": "A"}, {"code": "B"}]


def test_normalization_and_hash_are_deterministic():
    assert normalize_column(" Institution   Name ") == "institution_name"
    assert normalize_cell("  ") is None
    assert normalize_cell("1,200") == "1,200"
    assert normalize_cell("1,200", numeric=True) == 1200
    assert content_hash({"a": 1, "b": 2}) == content_hash({"b": 2, "a": 1})


class FakeRepository:
    def __init__(self, existing=None, active=0):
        self.existing = existing or {}
        self.active = active
        self.writes = []
        self.finished = []
        self.reconciled = 0

    def begin_run(self, source_name):
        return "run-1"

    def load_existing(self, source_name, source_ids):
        return {key: value for key, value in self.existing.items() if key in source_ids}

    def active_count(self, source_name):
        return self.active

    def upsert(self, rows):
        self.writes.extend(rows)

    def finish_run(self, run_id, status, counts, error=None):
        self.finished.append((status, error))

    def reconcile(self, source_name, seen_ids, missing_runs):
        self.reconciled += 1
        return 0

    def update_source_state(self, source_name, checkpoint):
        pass


def test_sync_classifies_new_updated_unchanged_and_avoids_unchanged_write():
    old_hash = content_hash({"code": "old", "rank": 1})
    same_hash = content_hash({"code": "same", "rank": 3})
    repo = FakeRepository({"[\"changed\"]": old_hash, "[\"same\"]": same_hash})
    extraction = Extraction([
        {"code": "new", "rank": 2},
        {"code": "changed", "rank": 2},
        {"code": "same", "rank": 3},
    ], True, 1)
    summary = synchronize(config(), extraction, repo)
    assert (summary.inserted, summary.updated, summary.unchanged) == (1, 1, 1)
    assert len(repo.writes) == 2
    assert repo.reconciled == 1
    assert repo.finished[0][0] == "succeeded"


def test_duplicate_identity_and_incomplete_extraction_fail_without_reconciliation():
    repo = FakeRepository()
    with pytest.raises(SyncError):
        synchronize(config(), Extraction([{"code": "x"}, {"code": "x"}], True, 1), repo)
    assert repo.reconciled == 0
    assert repo.finished[-1][0] == "failed"

    with pytest.raises(SyncError):
        synchronize(config(), Extraction([{"code": "x"}], False, 1), repo)
    assert repo.reconciled == 0


def test_missing_identity_is_rejected():
    with pytest.raises(SyncError) as error:
        synchronize(config(), Extraction([{"rank": 1}], True, 1), FakeRepository())
    assert isinstance(error.value.__cause__, IdentityError)


def test_unexpected_record_drop_fails_before_reconciliation():
    repo = FakeRepository(active=10)
    with pytest.raises(SyncError, match="completeness floor"):
        synchronize(config(minimum_record_ratio=0.8), Extraction([{"code": "one"}], True, 1), repo)
    assert repo.reconciled == 0
    assert repo.finished[-1][0] == "failed"
