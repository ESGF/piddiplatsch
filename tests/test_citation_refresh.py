"""Citation reconciliation must be resumable and preserve normal work ordering."""

import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from unittest.mock import Mock

import pytest

from piddiplatsch.catalog import CatalogEntry
from piddiplatsch.catalog.harvest import CatalogHarvester
from piddiplatsch.catalog.models import CITATION_TOPIC
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.citations import update_citations
from piddiplatsch.config import config
from piddiplatsch.core.messages import KafkaSource
from piddiplatsch.core.registry import get_plugin
from piddiplatsch.exceptions import CatalogError
from piddiplatsch.runners.mapping import map_catalog
from piddiplatsch.runners.publish import HandlePublisher
from piddiplatsch.runners.sync import SyncWorker

DOI = "https://doi.org/10.82965/first"
NEW_DOI = "https://doi.org/10.82965/second"


def record(message, project="cmip7", version=1, doi=DOI):
    key = get_plugin(project).citation_dataset_id(
        message["data"]["payload"]["item"]["id"]
    )
    parts = key.split(".")
    if project == "cordex-cmip6":
        facets = dict(
            domain_id=parts[2],
            institution_id=parts[3],
            experiment_id=parts[4],
            source_id=parts[5],
        )
    else:
        facets = dict(
            institution_id=parts[2], source_id=parts[3], experiment_id=parts[4]
        )
    return dict(
        id=f"{key}_v{version}",
        version=version,
        doi_url=doi,
        project_id=parts[0],
        activity_id=parts[1],
        **facets,
    )


@pytest.fixture
def environment(tmp_path, publication_sample, monkeypatch):
    config._set("consumer", "output_dir", str(tmp_path))
    config._set("consumer", "projects", ["cmip7"])
    config._set("catalog", "directory", str(tmp_path))
    config._set("batch", "publish_retries", 0)
    response = Mock()
    get = Mock(return_value=response)
    monkeypatch.setattr("requests.get", get)
    message = publication_sample("cmip7")
    response.json.return_value = [record(message)]
    with closing(CatalogHarvester(tmp_path)) as harvester:
        harvester.process_with_source("event", message, KafkaSource("topic", 0, 0))
    return tmp_path, message, response


class Backend:
    prefix = "21.TEST"

    def __init__(self, fail=False):
        self.fail = fail
        self.writes = []

    def add(self, pid, payload):
        if self.fail:
            raise RuntimeError("Handle server unavailable")
        self.writes.append((pid, deepcopy(payload)))


def sync(backend=None, *, map_only=False):
    backend = backend or Backend()
    worker = SyncWorker(publisher=HandlePublisher(backend))
    worker.run(force_map=True, map_only=map_only)
    return worker, backend


def rows(root, query="SELECT * FROM citation_work"):
    with closing(sqlite3.connect(root / "piddi.db")) as connection:
        connection.row_factory = sqlite3.Row
        return [dict(row) for row in connection.execute(query)]


def test_refresh_scan_queues_only_dataset_and_is_repeatable(environment, monkeypatch):
    root, _, _ = environment
    assert not sync()[0].errors  # Existing Handles were published without a DOI.
    before = rows(root, "SELECT * FROM kafka_checkpoints")
    with monkeypatch.context() as local:
        local.setattr(
            "piddiplatsch.catalog.sqlite._decode",
            Mock(side_effect=AssertionError("Scan decoded a STAC blob")),
        )
        counts = update_citations()
    assert counts["scanned"] == counts["matched"] == counts["queued"] == 1
    assert rows(root)[0]["applied_doi"] is None
    worker, backend = sync()
    assert not worker.errors
    assert len(backend.writes) == 1
    assert backend.writes[0][1]["AGGREGATION_LEVEL"] == "DATASET"
    assert backend.writes[0][1]["DOI"] == DOI
    assert rows(root)[0]["applied_doi"] == DOI
    assert rows(root)[0]["work_id"] is None
    assert rows(root, "SELECT * FROM kafka_checkpoints") == before
    assert (
        sum(
            row["full_events"]
            for row in rows(root, "SELECT * FROM stats WHERE kind='batch'")
        )
        == 1
    )
    assert (
        len(
            rows(
                root,
                "SELECT * FROM work_items WHERE topic='piddi:citations' AND state='published'",
            )
        )
        == 1
    )
    assert update_citations()["queued"] == 0
    assert sync()[1].writes == []


def test_pending_normal_work_supplies_doi_without_redundant_refresh(environment):
    root, _, _ = environment
    assert update_citations()["queued"] == 1
    worker, backend = sync()
    assert not worker.errors
    assert len(backend.writes) == 2  # Dataset and file from normal publication.
    assert rows(root)[0]["applied_doi"] == DOI
    assert not rows(root, "SELECT * FROM work_items WHERE topic='piddi:citations'")


def test_scan_deduplicates_before_mapping_and_manual_map_never_publishes(environment):
    root, _, _ = environment
    sync()
    assert update_citations()["queued"] == 1
    assert update_citations()["queued"] == 0
    result = map_catalog(projects=["cmip7"])
    assert result.succeeded == result.total == 1
    assert rows(root)[0]["applied_doi"] is None
    pending = rows(root, "SELECT * FROM work_items WHERE topic='piddi:citations'")
    assert len(pending) == 1 and pending[0]["state"] == "mapped"
    assert update_citations()["queued"] == 0
    worker, backend = sync()
    assert not worker.errors and len(backend.writes) == 1


def test_failed_publication_retries_old_payload_before_changed_doi(environment):
    root, message, response = environment
    sync()
    update_citations()
    failed, _ = sync(Backend(fail=True))
    assert failed.errors
    assert rows(root)[0]["applied_doi"] is None
    assert rows(root)[0]["work_id"] is not None
    response.json.return_value = [record(message, version=2, doi=NEW_DOI)]
    assert update_citations()["queued"] == 1
    worker, backend = sync()
    assert not worker.errors
    assert [payload["DOI"] for _, payload in backend.writes] == [DOI, NEW_DOI]
    assert rows(root)[0]["applied_doi"] == NEW_DOI
    assert update_citations()["queued"] == 0


def test_fresh_snapshot_is_taken_when_refresh_work_is_prepared(environment):
    root, message, _ = environment
    sync()
    update_citations()
    item = message["data"]["payload"]["item"]
    for asset in item["assets"].values():
        asset["alternate:name"] = "new-host.example.test"
    dataset, version = get_plugin("cmip7").catalog_index(item["id"])
    with (
        SQLiteCatalog("cmip7", root / "piddi.db") as catalog,
        catalog.transaction() as transaction,
    ):
        transaction.put_item(CatalogEntry("CMIP7", item, dataset, version))
    worker, backend = sync()
    assert not worker.errors
    assert (
        json.loads(backend.writes[0][1]["HOSTING_NODE"])["host"]
        == "new-host.example.test"
    )


def test_sync_priority_zero_leaves_refresh_pending(environment):
    root, _, _ = environment
    sync()
    update_citations()
    config._set("plugins", "cmip7", {**config.get_plugin("cmip7"), "priority": 0})
    worker, backend = sync()
    assert not worker.errors and not backend.writes
    assert rows(root)[0]["applied_doi"] is None
    assert rows(root)[0]["work_id"] is None


@pytest.mark.parametrize("project", ["cmip7", "cmip6plus", "cordex-cmip6"])
def test_all_supported_projects_queue_through_plugin_id_conversion(
    tmp_path, publication_sample, monkeypatch, project
):
    config._set("consumer", "output_dir", str(tmp_path))
    config._set("consumer", "projects", [project])
    config._set("catalog", "directory", str(tmp_path))
    message = publication_sample(project)
    with closing(CatalogHarvester(tmp_path)) as harvester:
        harvester.process_with_source("event", message, KafkaSource("topic", 0, 0))
    sync()
    response = Mock()
    response.json.return_value = [record(message, project)]
    monkeypatch.setattr("requests.get", Mock(return_value=response))
    assert update_citations()["queued"] == 1
    worker, backend = sync()
    assert not worker.errors
    assert len(backend.writes) == 1
    assert backend.writes[0][1]["DOI"] == DOI


def test_scan_failure_keeps_requests_and_next_refresh_finishes(
    environment, monkeypatch
):
    root, message, _ = environment
    sync()
    from piddiplatsch.catalog import citation_refresh

    original = citation_refresh._queue_requests
    calls = []

    def interrupted(writer, requests):
        calls.append(True)
        if len(calls) == 2:
            raise OSError("scan interrupted")
        return original(writer, requests)

    item = message["data"]["payload"]["item"]
    with SQLiteCatalog("cmip7", root / "piddi.db") as catalog, catalog.transaction():
        blob = catalog._execute(
            "SELECT stac_blob FROM catalog_items LIMIT 1"
        ).fetchone()[0]
        for number in range(1000):
            # Only IDs are read by the scan; these payloads are never mapped.
            identity = item["id"].replace("r1i1p2f1", f"r{number + 2}i1p2f1")
            catalog._execute(
                "INSERT INTO catalog_items VALUES (?,?,?,?,?,?,?)",
                ("cmip7", "CMIP7", identity, identity, 1, blob, "now"),
            )
    with monkeypatch.context() as local:
        local.setattr(citation_refresh, "_queue_requests", interrupted)
        with pytest.raises(
            CatalogError, match="cache committed, but catalog scan failed"
        ):
            update_citations()
    assert len(rows(root)) == 1000
    assert update_citations()["queued"] == 1
    assert len(rows(root)) == 1001
    assert update_citations()["queued"] == 0


def test_partial_publication_does_not_mark_batch_doi_applied(environment, monkeypatch):
    root, _, _ = environment
    update_citations()
    original = Backend.add

    def fail_file(self, pid, payload):
        if payload["AGGREGATION_LEVEL"] == "FILE":
            raise RuntimeError("file write failed")
        return original(self, pid, payload)

    with monkeypatch.context() as local:
        local.setattr(Backend, "add", fail_file)
        worker, _ = sync()
        assert worker.errors
        assert rows(root)[0]["applied_doi"] is None
    worker, backend = sync()
    assert not worker.errors
    assert (
        len(backend.writes) == 1 and backend.writes[0][1]["AGGREGATION_LEVEL"] == "FILE"
    )
    assert rows(root)[0]["applied_doi"] == DOI


def test_refresh_work_does_not_add_kafka_event_counts(environment):
    root, _, _ = environment
    sync()
    update_citations()
    map_catalog(projects=["cmip7"])
    with SQLiteCatalog("cmip7", root / "piddi.db", read_only=True) as catalog:
        request = catalog._execute(
            "SELECT id FROM work_items WHERE topic=?", (CITATION_TOPIC,)
        ).fetchone()
        assert catalog.get_work(request[0]).event_type == "citation"
    summaries = rows(root, "SELECT * FROM stats WHERE kind='batch'")
    assert sum(row["full_events"] for row in summaries) == 1
    assert sum(row["patch_events"] for row in summaries) == 0


def test_new_source_event_after_refresh_preparation_publishes_last(
    environment, monkeypatch
):
    root, message, _ = environment
    sync()
    update_citations()
    original = SQLiteCatalog.prepare_citation_work
    inserted = []

    def prepare(catalog, limit):
        count = original(catalog, limit)
        if count and not inserted:
            inserted.append(True)
            for asset in message["data"]["payload"]["item"]["assets"].values():
                asset["alternate:name"] = "corrected.example.test"
            with closing(CatalogHarvester(root)) as harvester:
                harvester.process_with_source(
                    "newer", message, KafkaSource("topic", 0, 1)
                )
        return count

    monkeypatch.setattr(SQLiteCatalog, "prepare_citation_work", prepare)
    worker, backend = sync()
    assert not worker.errors
    datasets = [
        payload
        for _, payload in backend.writes
        if payload["AGGREGATION_LEVEL"] == "DATASET"
    ]
    assert len(datasets) == 2
    assert json.loads(datasets[0]["HOSTING_NODE"])["host"] != "corrected.example.test"
    assert json.loads(datasets[-1]["HOSTING_NODE"])["host"] == "corrected.example.test"
    assert (
        len(
            [
                payload
                for _, payload in backend.writes
                if payload["AGGREGATION_LEVEL"] == "FILE"
            ]
        )
        == 1
    )


def test_one_citation_matches_multiple_catalog_versions_but_not_other_experiments(
    environment,
):
    root, message, _ = environment
    sync()
    item = message["data"]["payload"]["item"]
    with (
        SQLiteCatalog("cmip7", root / "piddi.db") as catalog,
        catalog.transaction() as transaction,
    ):
        for replacement in (
            item["id"].replace("v20190429", "v20261209"),
            item["id"].replace("piControl", "historical"),
        ):
            extra = deepcopy(item)
            extra["id"] = replacement
            extra["properties"].pop("cmip7:pid")
            dataset, version = get_plugin("cmip7").catalog_index(replacement)
            transaction.put_item(CatalogEntry("CMIP7", extra, dataset, version))
    counts = update_citations()
    assert counts["scanned"] == 3 and counts["matched"] == counts["queued"] == 2
    worker, backend = sync()
    assert not worker.errors
    assert len(backend.writes) == 2
    assert {payload["DATASET_VERSION"] for _, payload in backend.writes} == {
        "v20190429",
        "v20261209",
    }


def test_normal_source_correction_releases_an_invalid_refresh(environment):
    root, message, response = environment
    sync()
    update_citations()
    item = message["data"]["payload"]["item"]
    original_pid = item["properties"]["cmip7:pid"]
    item["properties"]["cmip7:pid"] = "invalid"
    dataset, version = get_plugin("cmip7").catalog_index(item["id"])
    with (
        SQLiteCatalog("cmip7", root / "piddi.db") as catalog,
        catalog.transaction() as transaction,
    ):
        transaction.put_item(CatalogEntry("CMIP7", item, dataset, version))
    worker, _ = sync()
    assert worker.errors
    assert rows(root)[0]["work_id"] is not None
    item["properties"]["cmip7:pid"] = original_pid
    with closing(CatalogHarvester(root)) as harvester:
        harvester.process_with_source("correction", message, KafkaSource("topic", 0, 1))
    worker, _ = sync()
    assert not worker.errors
    assert rows(root)[0]["work_id"] is None
    response.json.return_value = [record(message, version=2, doi=NEW_DOI)]
    update_citations()
    worker, backend = sync()
    assert not worker.errors and backend.writes[0][1]["DOI"] == NEW_DOI


def test_schema_seven_upgrade_preserves_catalog_and_citations(environment):
    root, _, _ = environment
    sync()
    update_citations()
    with closing(sqlite3.connect(root / "piddi.db")) as connection, connection:
        connection.execute("DROP TABLE citation_work")
        connection.execute("PRAGMA user_version=7")
    assert update_citations()["queued"] == 1
    worker, backend = sync()
    assert not worker.errors and len(backend.writes) == 1
