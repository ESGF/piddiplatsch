"""Daily citation cache refreshes must never discard good data on failure."""

import fcntl
import sqlite3
from contextlib import closing
from copy import deepcopy
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
import requests
from click.testing import CliRunner
from pydantic import ValidationError

from piddiplatsch.catalog import CatalogEntry, KafkaCheckpoint
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.citations import fetch_citations, update_citations
from piddiplatsch.cli import cli
from piddiplatsch.config import config
from piddiplatsch.config.schema import CitationsConfig


def citation(project="CMIP7", version=1, **changes):
    return {
        "id": f"{project}.CMIP.Institution.Model.piControl_v{version}",
        "doi_url": f"https://doi.org/10.82965/example-v{version}",
        "project_id": project,
        "activity_id": "CMIP",
        "institution_id": "Institution",
        "source_id": "Model",
        "experiment_id": "piControl",
        "domain_id": None,
        "version": version,
        "publication_timestamp": "2026-12-01T10:00:00Z",
        "cites": [{"id": "https://doi.org/10.1234/related-paper"}],
        **changes,
    }


@pytest.fixture
def service(tmp_path, monkeypatch):
    config._set("catalog", "directory", str(tmp_path / "catalog"))
    config._set("citations", "enabled", True)
    response = Mock()
    response.json.return_value = [citation()]
    get = Mock(return_value=response)
    monkeypatch.setattr("requests.get", get)
    return get, response, tmp_path / "catalog" / "piddi.db"


def rows(path, table="citations"):
    query = {
        "citations": "SELECT * FROM citations ORDER BY id",
        "citation_refreshes": "SELECT * FROM citation_refreshes ORDER BY id",
    }[table]
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return [dict(row) for row in connection.execute(query)]


def set_clock(monkeypatch, day):
    monkeypatch.setattr(
        "piddiplatsch.citations.utc_now", lambda: datetime(2026, 12, day, tzinfo=UTC)
    )


def test_refresh_caches_all_projects_and_only_doi_bearing_records(service):
    get, response, path = service
    response.json.return_value = [
        citation(),
        citation("CMIP6Plus"),
        citation("CORDEX-CMIP6", domain_id="NAM-12"),
        citation("Other", doi_url=""),
        citation("Draft", doi_url=None),
    ]
    original = deepcopy(response.json.return_value)
    counts = update_citations()
    assert counts == dict(
        total_records=5,
        doi_records=3,
        added=3,
        updated=0,
        unchanged=0,
        missing=0,
        scanned=0,
        matched=0,
        queued=0,
    )
    cached = rows(path)
    assert {row["project_id"] for row in cached} == {
        "CMIP7",
        "CMIP6Plus",
        "CORDEX-CMIP6",
    }
    assert (
        next(row for row in cached if row["project_id"] == "CORDEX-CMIP6")["domain_id"]
        == "NAM-12"
    )
    assert all("cites" not in row for row in cached)
    get.assert_called_once_with(CitationsConfig().url, timeout=30)
    response.raise_for_status.assert_called_once()
    assert response.json.return_value == original
    assert rows(path, "citation_refreshes")[0]["added"] == 3
    with SQLiteCatalog("cmip7", path, read_only=True) as catalog:
        assert list(catalog.iter_items()) == []
        assert catalog.pending_work().count == 0


def test_upserts_detect_doi_and_metadata_changes(service, monkeypatch):
    _, response, path = service
    set_clock(monkeypatch, 1)
    update_citations()
    first = rows(path)[0]
    set_clock(monkeypatch, 2)
    assert update_citations()["unchanged"] == 1
    unchanged = rows(path)[0]
    assert unchanged["last_seen_at"] > first["last_seen_at"]
    set_clock(monkeypatch, 3)
    response.json.return_value = [
        citation(publication_timestamp="2026-12-02T00:00:00Z")
    ]
    assert update_citations()["updated"] == 1
    metadata = rows(path)[0]
    assert metadata["publication_timestamp"] == "2026-12-02T00:00:00Z"
    set_clock(monkeypatch, 4)
    response.json.return_value = [
        citation(doi_url="https://doi.org/10.82965/corrected"),
        citation(version=2),
    ]
    counts = update_citations()
    assert counts["added"] == counts["updated"] == 1
    changed = rows(path)[0]
    assert changed["doi_url"] == "https://doi.org/10.82965/corrected"
    assert len(rows(path, "citation_refreshes")) == 4


@pytest.mark.parametrize("missing", [[], [citation(doi_url="")]])
def test_missing_records_are_retained_flagged_and_can_reappear(
    service, monkeypatch, caplog, missing
):
    _, response, path = service
    set_clock(monkeypatch, 1)
    update_citations()
    original = rows(path)[0]
    response.json.return_value = missing
    set_clock(monkeypatch, 2)
    assert update_citations()["missing"] == 1
    absent = rows(path)[0]
    assert absent["doi_url"] == original["doi_url"]
    assert absent["last_seen_at"] == original["last_seen_at"]
    assert absent["missing_since"] is not None
    assert "missing from DOI-bearing" in caplog.text
    set_clock(monkeypatch, 3)
    update_citations()
    assert rows(path)[0]["missing_since"] == absent["missing_since"]
    response.json.return_value = [citation()]
    assert update_citations()["unchanged"] == 1
    assert rows(path)[0]["missing_since"] is None


@pytest.mark.parametrize(
    "failure",
    [
        "timeout",
        "http",
        "json",
        "shape",
        "record",
        "duplicate",
        "version",
        "doi",
        "facets",
        "timestamp",
    ],
)
def test_fetch_or_validation_failure_leaves_cache_and_history_unchanged(
    service, failure
):
    get, response, path = service
    update_citations()
    before = rows(path), rows(path, "citation_refreshes")
    if failure == "timeout":
        get.side_effect = requests.Timeout("service unavailable")
    elif failure == "http":
        response.raise_for_status.side_effect = requests.HTTPError("503")
    elif failure == "json":
        response.json.side_effect = ValueError("bad JSON")
    else:
        response.json.return_value = {
            "shape": {"results": []},
            "record": [None],
            "duplicate": [citation(), citation()],
            "version": [citation(version=True)],
            "doi": [citation(doi_url="https://example.test/invalid")],
            "facets": [citation(source_id="")],
            "timestamp": [citation(publication_timestamp="bad")],
        }[failure]
    with pytest.raises((requests.RequestException, ValueError)):
        update_citations()
    assert (rows(path), rows(path, "citation_refreshes")) == before


def test_failed_initial_fetch_does_not_create_database(service):
    get, _, path = service
    get.side_effect = requests.Timeout()
    with pytest.raises(requests.Timeout):
        update_citations()
    assert not path.exists()


def test_database_failure_rolls_back_upserts_missing_flags_and_history(service):
    _, response, path = service
    update_citations()
    before = rows(path), rows(path, "citation_refreshes")
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(
            "CREATE TRIGGER reject_refresh BEFORE INSERT ON citation_refreshes BEGIN SELECT RAISE(ABORT, 'disk write failed'); END"
        )
    response.json.return_value = [citation("CMIP6Plus")]
    with pytest.raises(sqlite3.IntegrityError, match="disk write failed"):
        update_citations()
    assert (rows(path), rows(path, "citation_refreshes")) == before


@pytest.mark.parametrize("version", [4, 5])
def test_upgrade_preserves_catalog_and_existing_connections(service, version):
    _, _, path = service
    entry = CatalogEntry("CMIP7", {"id": "dataset.v20260101"}, "dataset", 20260101)
    checkpoint = KafkaCheckpoint("publications", 0, 42)
    with SQLiteCatalog("cmip7", path) as catalog:
        with catalog.transaction() as transaction:
            transaction.put_item(entry)
            transaction.set_checkpoint(checkpoint)
        with closing(sqlite3.connect(path)) as connection, connection:
            connection.execute("DROP TABLE citations")
            connection.execute("DROP TABLE citation_refreshes")
            if version == 4:
                connection.execute("DROP TABLE handle_outbox")
                connection.execute("DROP TABLE outbox_batches")
            connection.execute(f"PRAGMA user_version={version}")
        assert update_citations()["added"] == 1
        assert catalog.get_item("CMIP7", entry.item_id) == entry
        assert catalog.get_checkpoint("publications", 0) == checkpoint
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8


def test_concurrent_refresh_is_rejected_before_fetch(service):
    get, _, path = service
    path.parent.mkdir(parents=True)
    with (path.parent / ".citations.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(RuntimeError, match="Another citation"):
            update_citations()
    get.assert_not_called()


def test_simplifying_draft_schema_preserves_citations_and_refresh_history(service):
    _, _, path = service
    update_citations()
    before = rows(path), rows(path, "citation_refreshes")
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(
            "ALTER TABLE citations ADD COLUMN first_seen_at TEXT NOT NULL DEFAULT 'legacy'"
        )
        connection.execute(
            "ALTER TABLE citations ADD COLUMN updated_at TEXT NOT NULL DEFAULT 'legacy'"
        )
        connection.execute(
            "ALTER TABLE citations ADD COLUMN doi_updated_at TEXT NOT NULL DEFAULT 'legacy'"
        )
        connection.execute("PRAGMA user_version=6")
    with SQLiteCatalog("cmip7", path):
        pass
    assert (rows(path), rows(path, "citation_refreshes")) == before
    assert update_citations()["unchanged"] == 1


def test_disabled_update_does_not_fetch_or_create_database(service):
    get, _, path = service
    config._set("citations", "enabled", False)
    assert update_citations() is None
    get.assert_not_called()
    assert not path.exists()


def test_cli_reports_counts_and_failure(service, tmp_path):
    get, _, path = service
    settings = tmp_path / "citations.toml"
    settings.write_text(
        f'[catalog]\ndirectory = "{path.parent}"\n[disk]\nenabled = false\n'
    )
    args = ["--config", str(settings), "citations", "update"]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert "1 new" in result.output
    get.side_effect = requests.Timeout("service unavailable")
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 1
    assert "Citation cache update failed" in result.output
    assert len(rows(path)) == 1


@pytest.mark.parametrize(
    "settings",
    [
        {"timeout": 0},
        {"timeout": float("inf")},
        {"url": "file:///tmp/citations"},
        {"enabled": "true"},
        {"unknown": True},
    ],
)
def test_invalid_config(settings):
    with pytest.raises(ValidationError):
        CitationsConfig(**settings)


def test_custom_endpoint_and_timeout(service):
    get, _, _ = service
    settings = CitationsConfig(url="https://citations.example.test/api/", timeout=7)
    assert fetch_citations(settings)[0] == 1
    get.assert_called_once_with(settings.url, timeout=7)
