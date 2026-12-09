"""Citation monitoring distinguishes DOI records from matching datasets."""

import json
import sqlite3
import time
from contextlib import closing

import pytest
from click.testing import CliRunner

from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.cli import cli
from piddiplatsch.monitoring.citations import citation_status
from piddiplatsch.monitoring.sampling import BackgroundMetrics
from piddiplatsch.monitoring.status import read_status


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "piddi.db"
    with SQLiteCatalog("cmip7", path) as catalog, catalog.transaction():
        for project, version in (("CMIP7", 1), ("CMIP7", 2), ("CMIP6Plus", 1)):
            catalog._execute(
                "INSERT INTO citations(id,doi_url,project_id,activity_id,institution_id,source_id,experiment_id,version,last_seen_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    f"{project}.experiment_v{version}",
                    "https://doi.org/10.1234/example",
                    project,
                    "activity",
                    "institution",
                    "model",
                    "experiment",
                    version,
                    "now",
                ),
            )
        for project, item, applied, active in (
            ("cmip7", "pending", None, None),
            ("cmip7", "old-doi", "https://doi.org/10.1234/old", None),
            ("cmip7", "in-flight", "https://doi.org/10.1234/example", 123),
            ("cmip7", "completed", "https://doi.org/10.1234/example", None),
            ("cmip6plus", "completed", "https://doi.org/10.1234/example", None),
        ):
            catalog._execute(
                "INSERT INTO citation_work(project,collection_id,item_id,doi_url,applied_doi,work_id) VALUES (?,?,?,?,?,?)",
                (
                    project,
                    project,
                    item,
                    "https://doi.org/10.1234/example",
                    applied,
                    active,
                ),
            )
    return path


@pytest.mark.parametrize(
    "project,cached,matched,pending,done",
    [
        (None, 3, 5, 3, 2),
        ("CMIP7", 2, 4, 3, 1),
        ("cmip6plus", 1, 1, 0, 1),
        ("obs4mips", 0, 0, 0, 0),
    ],
)
def test_citation_counts_are_project_scoped(
    database, project, cached, matched, pending, done
):
    summary = read_status(database, project=project)["citations"]
    assert summary == dict(
        available=True,
        cached_records=cached,
        matched_datasets=matched,
        pending_datasets=pending,
        up_to_date_datasets=done,
    )


def test_top_displays_and_exports_citation_counts(database, tmp_path):
    args = [
        "--log",
        str(tmp_path / "test.log"),
        "top",
        "--db",
        str(database),
        "--project",
        "cmip7",
    ]
    result = CliRunner().invoke(cli, [*args, "--once"])
    assert result.exit_code == 0, result.output
    output = " ".join(result.output.split())
    assert "Citations: 2 cached DOI records" in output
    assert "4 matched datasets" in output
    assert "3 awaiting update" in output
    assert "1 up to date" in output
    result = CliRunner().invoke(cli, [*args, "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["citations"]["matched_datasets"] == 4


def test_empty_cache_is_distinct_from_missing_tables(tmp_path):
    path = tmp_path / "piddi.db"
    with SQLiteCatalog("cmip7", path):
        pass
    assert read_status(path)["citations"]["cached_records"] == 0
    assert read_status(path)["citations"]["matched_datasets"] == 0
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DROP TABLE citation_work")
    summary = read_status(path)["citations"]
    assert summary["available"] is True
    assert summary["matched_datasets"] is None
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DROP TABLE citations")
    assert read_status(path)["citations"]["available"] is False


def test_counts_do_not_scan_catalog_or_work_items(database):
    with closing(sqlite3.connect(database)) as connection:

        def authorize(action, table, column, db, trigger):
            if action == sqlite3.SQLITE_READ and table in {
                "catalog_items",
                "work_items",
            }:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorize)
        assert citation_status(connection)["matched_datasets"] == 5


def test_live_counts_are_sampled_in_background(database, monkeypatch):
    from piddiplatsch.monitoring import status as status_module

    with monkeypatch.context() as local:
        local.setattr(
            status_module,
            "citation_status",
            lambda *args: pytest.fail("Foreground scanned citation counts"),
        )
        status = read_status(database, include_health=False, include_table_sizes=False)
    assert status["citations"] is None
    metrics = BackgroundMetrics(database, "cmip7")
    metrics._sample()
    metrics.completed_at = (
        time.monotonic()
    )  # Consume samples without launching another thread.
    metrics.update(status)
    assert status["citations"]["cached_records"] == 2
    assert status["citations"]["matched_datasets"] == 4
    assert status["citations"]["sampled_at"]
