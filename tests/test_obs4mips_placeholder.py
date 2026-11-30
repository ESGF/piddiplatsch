"""Retain obs4MIPs publications without inventing PID mapping rules."""

from contextlib import closing

import pytest

from piddiplatsch.catalog.harvest import CatalogHarvester
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.config import config
from piddiplatsch.core.messages import KafkaSource
from piddiplatsch.core.registry import get_mapping_plugins, get_plugin
from piddiplatsch.core.routing import ProjectRouter
from piddiplatsch.runners.mapping import map_catalog
from piddiplatsch.runners.sync import SyncWorker


def test_obs4mips_harvest_retains_posts_and_patches_without_mapping(tmp_path):
    config._set("consumer", "output_dir", str(tmp_path))
    config._set("consumer", "projects", "all")
    item = {
        "id": "opaque-obs-dataset-id",
        "collection": "obs4MIPs",
        "type": "Feature",
        "properties": {"project": "obs4MIPs"},
        "assets": {},
        "links": [],
    }
    post = {"data": {"payload": {"collection_id": "obs4MIPs", "item": item}}}
    patch = {
        "data": {
            "payload": {
                "collection_id": "obs4MIPs",
                "method": "PATCH",
                "item_id": item["id"],
                "patch": [{"op": "add", "path": "/properties/title", "value": "new"}],
            }
        }
    }
    with closing(CatalogHarvester(tmp_path)) as harvester:
        assert harvester.process_with_source(
            "post", post, KafkaSource("t", 0, 0)
        ).success
        assert harvester.process_with_source(
            "patch", patch, KafkaSource("t", 0, 1)
        ).patched
        assert harvester.process_with_source(
            "patch", patch, KafkaSource("t", 0, 1)
        ).filtered

    # Both manual all-project mapping and automatic sync leave this work pending.
    assert map_catalog(directory=tmp_path, projects="all").total == 0
    assert SyncWorker(directory=tmp_path).run(force_map=True) == []
    with SQLiteCatalog("obs4mips", tmp_path / "piddi.db") as catalog:
        entry = catalog.get_item("obs4MIPs", item["id"])
        assert entry.item["properties"]["title"] == "new"
        assert (entry.dataset_id, entry.version_number) == (item["id"], 0)
        assert catalog.get_checkpoint("t", 0).next_offset == 2
        assert len(list(catalog.iter_pending(10))) == 2
    assert not list(tmp_path.rglob("handles_*.jsonl"))


@pytest.mark.parametrize("name", ["obs4MIPs", "OBS4MIPS", "obs4mips"])
def test_obs4mips_is_registered_but_has_no_mapper(name):
    plugin = get_plugin(name)
    assert plugin.matches("obs4MIPs")
    assert not plugin.mapping_enabled
    with pytest.raises(ValueError, match=r"catalog-only.*PID mapping"):
        plugin.make_processor(publish=True)
    with pytest.raises(ValueError, match=r"catalog-only.*PID mapping"):
        ProjectRouter([name], publish=True)
    with pytest.raises(ValueError, match=r"catalog-only.*PID mapping"):
        map_catalog(projects=[name])
    with pytest.raises(ValueError, match=r"catalog-only.*PID mapping"):
        SyncWorker(projects=[name])


def test_all_project_router_preserves_existing_mappers():
    plugins = get_mapping_plugins("all")
    assert {plugin.name for plugin in plugins} == {
        "cmip6",
        "cmip6plus",
        "cmip7",
        "cordex-cmip6",
    }
    router = ProjectRouter("all", publish=False)
    assert "obs4mips" not in router.project_names
