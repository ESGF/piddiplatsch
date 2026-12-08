"""Index repair preserves source snapshots and processing/publication history."""

import sqlite3
from contextlib import closing
from dataclasses import replace

import pytest
from click.testing import CliRunner

from piddiplatsch.catalog.harvest import CatalogHarvester
from piddiplatsch.catalog.ownership import harvest_lock
from piddiplatsch.catalog.sqlite import SQLiteCatalog, _encode
from piddiplatsch.cli import cli
from piddiplatsch.config import config
from piddiplatsch.core.messages import KafkaSource
from piddiplatsch.exceptions import CatalogError
from piddiplatsch.output_maintenance import output_maintenance_lock
from piddiplatsch.runners.repair import repair_catalog
from piddiplatsch.runners.sync import _worker_lock


def seed(tmp_path, publication_sample, project="obs4mips"):
    config._set("consumer", "output_dir", str(tmp_path))
    messages = [
        publication_sample(project, version=20150101),
        publication_sample(project),
        publication_sample("cmip7" if project != "cmip7" else "cmip6"),
    ]
    database = tmp_path / "piddi.db"
    with closing(CatalogHarvester(tmp_path)) as harvester:
        for offset, message in enumerate(messages):
            harvester.process_with_source(
                "seed", message, KafkaSource("topic", 0, offset)
            )
    with SQLiteCatalog(project, database) as catalog:
        # Exercise preservation of completed history as well as pending events.
        catalog.seal_batch("saved", [{"id": 1, "error": None, "handle_count": 2}])
        catalog.publish_batch("saved", 2)
        with catalog.transaction() as transaction:
            for entry in catalog.iter_items():
                transaction.put_item(
                    replace(entry, dataset_id=entry.item_id, version_number=0)
                )
    return database, messages


def snapshots(database):
    with closing(sqlite3.connect(database)) as connection:
        return list(connection.iterdump())


@pytest.mark.parametrize(
    "project", ["obs4mips", "cmip6", "cmip6plus", "cmip7", "cordex-cmip6"]
)
def test_repair_uses_project_rules_and_preserves_everything_else(
    tmp_path, publication_sample, project
):
    database, messages = seed(tmp_path, publication_sample, project)
    before = snapshots(database)
    assert repair_catalog(config, project) == {"items": 2, "changed": 2}
    assert snapshots(database) == before
    output = tmp_path / "batches" / project / "published" / "saved" / "handles.jsonl"
    output.parent.mkdir(parents=True)
    output.write_text("original output\n")
    with SQLiteCatalog(project, database, read_only=True) as catalog:
        entries = list(catalog.iter_items())
        dates = catalog._execute(
            "SELECT item_id,last_update FROM catalog_items ORDER BY item_id"
        ).fetchall()
    assert repair_catalog(config, project, apply=True) == {"items": 2, "changed": 2}
    after = snapshots(database)
    # Only this project's catalog rows can change; all other tables are identical.
    assert [
        row for row in before if not row.startswith('INSERT INTO "catalog_items"')
    ] == [row for row in after if not row.startswith('INSERT INTO "catalog_items"')]
    other_rows = [
        row
        for row in before
        if row.startswith('INSERT INTO "catalog_items"') and f"('{project}'," not in row
    ]
    assert all(row in after for row in other_rows)
    with SQLiteCatalog(project, database, read_only=True) as catalog:
        assert (
            catalog._execute(
                "SELECT item_id,last_update FROM catalog_items ORDER BY item_id"
            ).fetchall()
            == dates
        )
        for entry in entries:
            repaired = catalog.get_item(entry.collection_id, entry.item_id)
            dataset_id, version = entry.item_id.rsplit(".v", 1)
            assert repaired == replace(
                entry, dataset_id=dataset_id, version_number=int(version)
            )
        current = messages[1]["data"]["payload"]["item"]
        assert (
            catalog.find_previous_version(
                current["collection"],
                current["id"].rsplit(".", 1)[0],
                int(current["id"].rsplit(".v", 1)[1]),
            )
            == entries[0].item_id
        )
    assert output.read_text() == "original output\n"
    assert repair_catalog(config, project, apply=True) == {"items": 2, "changed": 0}
    assert snapshots(database) == after


@pytest.mark.parametrize("lock", [harvest_lock, _worker_lock, output_maintenance_lock])
def test_apply_requires_exclusive_ownership(tmp_path, publication_sample, lock):
    database, _ = seed(tmp_path, publication_sample)
    before = snapshots(database)
    with lock(tmp_path) as acquired:
        assert acquired
        # Preview can run while services are active.
        assert repair_catalog(config, "obs4mips")["changed"] == 2
        with pytest.raises(RuntimeError, match="Stop harvest"):
            repair_catalog(config, "obs4mips", apply=True)
    assert snapshots(database) == before


def test_apply_refuses_incomplete_work_rebuild(tmp_path, publication_sample):
    database, _ = seed(tmp_path, publication_sample)
    before = snapshots(database)
    (tmp_path / ".work-rebuild.json").write_text("{}")
    with pytest.raises(CatalogError, match="rebuild"):
        repair_catalog(config, "obs4mips", apply=True)
    assert snapshots(database) == before


@pytest.mark.parametrize("corruption", ["identity", "invalid_id", "blob"])
def test_failure_rolls_back_all_repairs(tmp_path, publication_sample, corruption):
    database, _ = seed(tmp_path, publication_sample)
    with SQLiteCatalog("obs4mips", database) as catalog:
        entry = list(catalog.iter_items())[-1]
        if corruption == "identity":
            blob = _encode(replace(entry, item={**entry.item, "id": "another.v1"}))
            catalog._execute(
                "UPDATE catalog_items SET stac_blob=? WHERE project=? AND item_id=?",
                (blob, "obs4mips", entry.item_id),
            )
        elif corruption == "invalid_id":
            invalid = replace(entry, item={**entry.item, "id": "obs4MIPs.invalid"})
            catalog._execute(
                "DELETE FROM catalog_items WHERE project=? AND item_id=?",
                ("obs4mips", entry.item_id),
            )
            with catalog.transaction() as transaction:
                transaction.put_item(invalid)
        else:
            catalog._execute(
                "UPDATE catalog_items SET stac_blob=? WHERE project=? AND item_id=?",
                (b"corrupt", "obs4mips", entry.item_id),
            )
    before = snapshots(database)
    with pytest.raises(CatalogError, match="Cannot repair catalog item"):
        repair_catalog(config, "obs4mips", apply=True)
    assert snapshots(database) == before


def test_cli_preview_apply_and_missing_database(tmp_path, publication_sample):
    config._set("consumer", "output_dir", str(tmp_path))
    runner = CliRunner()
    args = ["--silent", "admin", "repair", "--project", "obs4MIPs"]
    result = runner.invoke(cli, args)
    assert result.exit_code == 1
    assert "Database not found" in result.output
    assert not (tmp_path / "piddi.db").exists()
    database, _ = seed(tmp_path, publication_sample)
    before = snapshots(database)
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert "Preview only" in result.output
    assert "needing repair: 2" in result.output
    assert snapshots(database) == before
    result = runner.invoke(cli, [*args, "--apply"])
    assert result.exit_code == 0, result.output
    assert "Repaired catalog indexes: 2" in result.output


def test_apply_empty_project_is_noop(tmp_path, publication_sample):
    database, _ = seed(tmp_path, publication_sample)
    before = snapshots(database)
    assert repair_catalog(config, "cmip6", apply=True) == {"items": 0, "changed": 0}
    assert snapshots(database) == before
