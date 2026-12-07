"""Map real obs4MIPs publications, including harvested PATCH snapshots."""

import json
from contextlib import closing
from datetime import UTC, datetime

import pytest

from piddiplatsch.catalog.harvest import CatalogHarvester
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.config import config
from piddiplatsch.core.messages import KafkaSource
from piddiplatsch.core.registry import get_mapping_plugins, get_plugin
from piddiplatsch.core.routing import ProjectRouter
from piddiplatsch.plugins.obs4mips.record import (
    Obs4MIPsDatasetRecord,
    Obs4MIPsFileRecord,
)
from piddiplatsch.runners.mapping import map_catalog
from piddiplatsch.utils.models import asset_pid, item_pid

pytestmark = [pytest.mark.plugin, pytest.mark.obs4mips]

DATASET_PID = "f87191cf-d94b-3215-bc65-8be80b6190d4"
FILE_PID = "497e0f48-28da-11e6-97d9-001e4f3b2061"


def test_real_obs4mips_source_pids_and_handle_fields(publication_sample):
    item = publication_sample("obs4mips")["data"]["payload"]["item"]
    key = next(iter(item["assets"]))
    dataset = Obs4MIPsDatasetRecord(item)
    file = Obs4MIPsFileRecord(item, key)

    assert dataset.pid == DATASET_PID
    assert file.pid == FILE_PID
    assert dataset.dataset_id == "obs4MIPs.NASA-JPL.GNSS-RO-1-3.mon.ta.gn"
    assert dataset.dataset_version == "v20160601"
    assert dataset.has_parts == [f"hdl:21.TEST/{FILE_PID}"]
    assert file.parent == f"hdl:21.TEST/{DATASET_PID}"

    dataset_model = dataset.as_handle_model()
    file_model = file.as_handle_model()
    assert dataset_model.HOSTING_NODE.host == "ceda.ac.uk"
    assert dataset_model.HOSTING_NODE.published_on == datetime(
        2026, 12, 1, 16, 45, 13, tzinfo=UTC
    )
    assert file_model.FILE_NAME == key
    assert str(file_model.DOWNLOAD_URL) == item["assets"][key]["href"]
    assert file_model.FILE_SIZE == 74410128
    assert file_model.CHECKSUM_METHOD == "sha2-256"
    assert file_model.CHECKSUM == (
        "fddce5258fef7910dd61b89e65e1956f96c052a62dc788a3aec0485dff9dd12a"
    )


def test_obs4mips_missing_source_pids_use_shared_fallback(publication_sample):
    item = publication_sample("obs4mips")["data"]["payload"]["item"]
    key = next(iter(item["assets"]))
    del item["properties"]["obs4mips:pid"]
    del item["assets"][key]["obs4mips:tracking_id"]
    dataset = Obs4MIPsDatasetRecord(item)
    file = Obs4MIPsFileRecord(item, key)
    assert dataset.pid == item_pid(item["id"])
    assert file.pid == asset_pid(item["id"], key)
    assert file.parent == f"hdl:21.TEST/{dataset.pid}"


def test_obs4mips_harvest_patches_map_with_all_projects(tmp_path, publication_sample):
    config._set("consumer", "output_dir", str(tmp_path))
    post = publication_sample("obs4mips")
    item = post["data"]["payload"]["item"]
    patch = {
        "data": {
            "payload": {
                "collection_id": "obs4MIPs",
                "method": "PATCH",
                "item_id": item["id"],
                "patch": [
                    {"op": "add", "path": "/properties/retracted", "value": True}
                ],
            }
        },
        "metadata": {"time": "2026-12-02T12:00:00Z"},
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

    with SQLiteCatalog("obs4mips", tmp_path / "piddi.db") as catalog:
        entry = catalog.get_item("obs4MIPs", item["id"])
        assert entry.item["properties"]["retracted"] is True
        assert (entry.dataset_id, entry.version_number) == (
            item["id"].rsplit(".", 1)[0],
            20160601,
        )
        assert catalog.get_checkpoint("t", 0).next_offset == 2
        assert len(list(catalog.iter_pending(10))) == 2

    result = map_catalog(directory=tmp_path, projects="all")
    assert result.total == result.succeeded == 2
    records = [
        json.loads(line)
        for path in (tmp_path / "batches" / "obs4mips").glob("ready/*/handles.jsonl")
        for line in path.read_text().splitlines()
    ]
    assert len(records) == 4
    datasets = [r for r in records if r["data"]["AGGREGATION_LEVEL"] == "DATASET"]
    assert datasets[-1]["data"]["RETRACTED_ON"] == "2026-12-02T12:00:00+00:00"


@pytest.mark.parametrize("name", ["obs4MIPs", "OBS4MIPS", "obs4mips"])
def test_obs4mips_registered_with_mapper(name):
    plugin = get_plugin(name)
    assert plugin.matches("obs4MIPs")
    assert plugin.mapping_enabled
    assert plugin.catalog_index("obs4MIPs.dataset.v20160601") == (
        "obs4MIPs.dataset",
        20160601,
    )
    assert ProjectRouter([name], publish=False).project_names == ("obs4mips",)
    assert "obs4mips" in {plugin.name for plugin in get_mapping_plugins("all")}
    assert "obs4mips" in ProjectRouter("all", publish=False).project_names
