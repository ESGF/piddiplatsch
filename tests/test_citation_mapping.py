"""Dataset DOI mapping uses the same local snapshot as catalog processing."""

import json
import sqlite3
from contextlib import closing
from unittest.mock import Mock

import pytest

from piddiplatsch.catalog.harvest import CatalogHarvester
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.config import config
from piddiplatsch.core.messages import KafkaSource
from piddiplatsch.core.plugin import PluginSpec
from piddiplatsch.core.registry import get_plugin
from piddiplatsch.exceptions import BatchError, CatalogError
from piddiplatsch.lookup.citations import CitationLookup
from piddiplatsch.runners.mapping import map_catalog
from piddiplatsch.runners.publish import HandlePublisher
from piddiplatsch.runners.sync import SyncWorker

DOI = "https://doi.org/10.82965/example-v1"
NEW_DOI = "https://doi.org/10.82965/example-v2"
KEYS = {
    "cmip6": ("CMIP6", "DCPP", "MOHC", "HadGEM3-GC31-MM", "dcppA-hindcast", None),
    "cmip6plus": (
        "CMIP6Plus",
        "TBIMIP",
        "CSIRO-ARCCSS",
        "ACCESS-CM2",
        "tbi-pace-I-clim-mod",
        None,
    ),
    "cmip7": ("CMIP7", "CMIP", "CCCma", "CanESM5-1", "piControl", None),
    "cordex-cmip6": (
        "CORDEX-CMIP6",
        "DD",
        "CLMcom-BTU",
        "ICON-CLM-202407-1-1",
        "historical",
        "EUR-12",
    ),
}
CITATION_IDS = {
    "cmip6": "CMIP6.DCPP.MOHC.HadGEM3-GC31-MM.dcppA-hindcast",
    "cmip6plus": "CMIP6Plus.TBIMIP.CSIRO-ARCCSS.ACCESS-CM2.tbi-pace-I-clim-mod",
    "cmip7": "CMIP7.CMIP.CCCma.CanESM5-1.piControl",
    "cordex-cmip6": "CORDEX-CMIP6.DD.EUR-12.CLMcom-BTU.historical.ICON-CLM-202407-1-1",
}


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("Citation mapping must not call a remote service")

    monkeypatch.setattr("requests.sessions.Session.request", unexpected)


def seed(database, project="cmip7", *, version=1, doi=DOI, **changes):
    fields = (
        "project_id",
        "activity_id",
        "institution_id",
        "source_id",
        "experiment_id",
        "domain_id",
    )
    values = {
        **dict(zip(fields, KEYS[project], strict=True)),
        "doi_url": doi,
        "version": version,
        "last_seen_at": "2026-12-09T00:00:00+00:00",
        "missing_since": None,
        **changes,
    }
    if "id" not in values:
        order = (
            (
                "project_id",
                "activity_id",
                "domain_id",
                "institution_id",
                "experiment_id",
                "source_id",
            )
            if project == "cordex-cmip6"
            else (
                "project_id",
                "activity_id",
                "institution_id",
                "source_id",
                "experiment_id",
            )
        )
        values["id"] = ".".join(values[key] for key in order) + f"_v{version}"
    with SQLiteCatalog(project, database) as catalog, catalog.transaction():
        catalog._execute(
            "INSERT INTO citations (id,doi_url,project_id,activity_id,institution_id,source_id,experiment_id,"
            "domain_id,version,last_seen_at,missing_since) VALUES "
            "(:id,:doi_url,:project_id,:activity_id,:institution_id,:source_id,:experiment_id,"
            ":domain_id,:version,:last_seen_at,:missing_since)",
            values,
        )


def lookup(reader, project="cmip7"):
    return reader.find_citation(CITATION_IDS[project])


@pytest.mark.parametrize("project", KEYS)
@pytest.mark.parametrize("history", [False, True])
def test_catalog_mapping_writes_dataset_doi_to_exports_and_outbox(
    tmp_path, publication_sample, caplog, project, history
):
    output = tmp_path / "output"
    directory = tmp_path / "selected-catalog"
    config._set("consumer", "output_dir", str(output))
    # Disabling refresh does not disable use of the existing local cache.
    config._set("citations", "enabled", False)
    # --catalog-dir must also select the citation cache, not this default path.
    config._set("catalog", "directory", str(tmp_path / "other-catalog"))
    config._set(
        "plugins", project, {**config.get_plugin(project), "force_dataset_pid": True}
    )
    message = publication_sample(project)
    message["data"]["payload"]["item"]["properties"][
        f"{project}:pid"
    ] = "hdl:21.TEST/00000000-0000-4000-8000-000000000001"
    with closing(CatalogHarvester(directory)) as harvester:
        harvester.process_with_source("event", message, KafkaSource("topic", 0, 0))
    seed(directory / "piddi.db", project)
    seed(directory / "piddi.db", project, version=2, doi=NEW_DOI)
    with caplog.at_level("INFO", logger="piddiplatsch.core.processing"):
        result = map_catalog(
            directory=directory, projects=[project], version_history=history
        )
    assert result.succeeded == result.total == 1
    mapped_logs = [entry for entry in caplog.records if "Mapped DOI" in entry.message]
    assert len(mapped_logs) == 1
    assert mapped_logs[0].levelname == "INFO"
    assert NEW_DOI in mapped_logs[0].message
    assert message["data"]["payload"]["item"]["id"] in mapped_logs[0].message
    path = next((output / "batches" / project / "ready").glob("*/handles.jsonl"))
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert records[0]["data"]["DOI"] == NEW_DOI
    assert (
        records[0]["data"]["DATASET_VERSION"]
        == message["data"]["payload"]["item"]["id"].rsplit(".", 1)[1]
    )
    assert all("DOI" not in record["data"] for record in records[1:])
    assert any(not record["data"] for record in records[1:])  # Alias stays minimal.
    # Publishing must keep the prepared DOI even if the cache changes later.
    seed(
        directory / "piddi.db", project, version=3, doi="https://doi.org/10.82965/later"
    )
    backend = Mock(spec=["prefix", "add"], prefix="21.TEST")
    backend.add.return_value = None
    worker = SyncWorker(
        projects=[project],
        directory=directory,
        publisher=HandlePublisher(backend),
        require_configured=False,
    )
    worker.run()
    assert not worker.errors
    dataset = next(
        call.args[1]
        for call in backend.add.call_args_list
        if call.args[1].get("AGGREGATION_LEVEL") == "DATASET"
    )
    assert dataset["DOI"] == NEW_DOI


@pytest.mark.parametrize("project", [*KEYS, "obs4mips"])
def test_missing_citation_omits_doi_without_stopping_mapping(
    tmp_path, publication_sample, caplog, project
):
    config._set("consumer", "output_dir", str(tmp_path))
    with closing(CatalogHarvester(tmp_path)) as harvester:
        harvester.process_with_source(
            "event", publication_sample(project), KafkaSource("topic", 0, 0)
        )
    with caplog.at_level("INFO", logger="piddiplatsch.core.processing"):
        assert map_catalog(directory=tmp_path, projects=[project]).succeeded == 1
    assert not any("Mapped DOI" in message for message in caplog.messages)
    path = next((tmp_path / "batches" / project / "ready").glob("*/handles.jsonl"))
    assert all(
        "DOI" not in json.loads(line)["data"] for line in path.read_text().splitlines()
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("project_id", "CMIP6Plus"),
        ("activity_id", "OtherMIP"),
        ("institution_id", "OtherInstitute"),
        ("source_id", "OtherModel"),
        ("experiment_id", "historical"),
    ],
)
def test_lookup_requires_exact_citation_dataset_id(tmp_path, field, value):
    path = tmp_path / "piddi.db"
    seed(path, **{field: value})
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert lookup(reader) is None


@pytest.mark.parametrize("domain", [None, ""])
def test_id_lookup_is_independent_of_facet_metadata(tmp_path, domain):
    path = tmp_path / "piddi.db"
    seed(
        path,
        domain_id=domain,
        activity_id="metadata-only",
        id=CITATION_IDS["cmip7"] + "_v1",
    )
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert lookup(reader) == DOI


@pytest.mark.parametrize("project", CITATION_IDS)
def test_plugins_supply_the_citation_dataset_id(project, publication_sample):
    item_id = publication_sample(project)["data"]["payload"]["item"]["id"]
    assert get_plugin(project).citation_dataset_id(item_id) == CITATION_IDS[project]


def test_shared_lookup_uses_an_external_plugins_id_converter(monkeypatch):
    converter = Mock(return_value="Custom.experiment")
    plugin = PluginSpec(
        name="custom",
        project_ids=("Custom",),
        make_processor=Mock(),
        citation_dataset_id=converter,
    )
    monkeypatch.setattr(
        "piddiplatsch.lookup.citations.get_plugin", lambda project: plugin
    )
    reader = Mock()
    reader.find_citation.return_value = DOI
    assert CitationLookup("custom", reader).find_doi("opaque-item-id") == DOI
    converter.assert_called_once_with("opaque-item-id")
    reader.find_citation.assert_called_once_with("Custom.experiment")


def test_lookup_uses_numeric_versions_and_exact_version_suffix(tmp_path):
    path = tmp_path / "piddi.db"
    seed(path, version=2)
    seed(path, version=10, doi=NEW_DOI)
    seed(
        path,
        version=99,
        id=CITATION_IDS["cmip7"] + "_v1_extra_v99",
        doi="https://doi.org/10.82965/wrong",
    )
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert lookup(reader) == NEW_DOI
        assert (
            reader.find_citation(CITATION_IDS["cmip7"] + "_v1_extra")
            == "https://doi.org/10.82965/wrong"
        )
        assert reader.find_citation(CITATION_IDS["cmip7"] + "-other") is None


def test_lookup_treats_sql_wildcard_characters_in_ids_literally(tmp_path):
    path = tmp_path / "piddi.db"
    seed(path, id="Custom.model_%.experiment_v1")
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert reader.find_citation("Custom.model_%.experiment") == DOI
        assert reader.find_citation("Custom.model_x.experiment") is None


def test_cordex_matches_regional_model_and_domain(tmp_path, publication_sample):
    path = tmp_path / "piddi.db"
    seed(path, "cordex-cmip6")
    item_id = publication_sample("cordex-cmip6")["data"]["payload"]["item"]["id"]
    with SQLiteCatalog("cordex-cmip6", path, read_only=True) as reader:
        adapter = CitationLookup("cordex-cmip6", reader)
        assert adapter.find_doi(item_id) == DOI
        assert adapter.find_doi(item_id.replace("EUR-12", "NAM-12")) is None
        assert (
            adapter.find_doi(item_id.replace("ICON-CLM-202407-1-1", "OtherRCM")) is None
        )
        assert (
            adapter.find_doi(item_id.replace("CNRM-ESM2-1", "OtherDrivingModel")) == DOI
        )


@pytest.mark.parametrize("prefix", ["", "MIP-DRS7."])
def test_citation_covers_members_variables_grids_and_dataset_versions(
    tmp_path, publication_sample, prefix
):
    path = tmp_path / "piddi.db"
    seed(path)
    item_id = publication_sample("cmip7")["data"]["payload"]["item"]["id"].removeprefix(
        "MIP-DRS7."
    )
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        adapter = CitationLookup("cmip7", reader)
        assert adapter.find_doi(prefix + item_id) == DOI
        assert (
            adapter.find_doi(
                prefix
                + item_id.replace("r1i1p2f1", "r2i1p2f1")
                .replace("tas.", "pr.")
                .replace("g120", "g60")
                .replace("v20190429", "v20261209")
            )
            == DOI
        )


def test_lookup_keeps_stable_snapshot_and_retained_missing_doi(tmp_path):
    path = tmp_path / "piddi.db"
    seed(path, missing_since="2026-12-09T00:00:00+00:00")
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert lookup(reader) == DOI
        seed(path, version=2, doi=NEW_DOI)
        assert lookup(reader) == DOI
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert lookup(reader) == NEW_DOI


@pytest.mark.parametrize("version", [4, 5])
def test_legacy_readonly_database_without_citation_table_is_a_miss(tmp_path, version):
    path = tmp_path / "piddi.db"
    with SQLiteCatalog("cmip7", path):
        pass
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DROP TABLE citations")
        connection.execute("DROP TABLE citation_refreshes")
        connection.execute(f"PRAGMA user_version={version}")
    with SQLiteCatalog("cmip7", path, read_only=True) as reader:
        assert lookup(reader) is None
        assert reader._execute("PRAGMA user_version").fetchone()[0] == version
    with pytest.raises(CatalogError, match="closed"):
        lookup(reader)


def test_transaction_reader_and_closed_reader_errors(tmp_path):
    path = tmp_path / "piddi.db"
    seed(path)
    with SQLiteCatalog("cmip7", path) as reader:
        with reader.transaction() as transaction:
            assert lookup(transaction) == DOI
        with pytest.raises(CatalogError, match="no longer active"):
            lookup(transaction)
    with pytest.raises(CatalogError, match="closed"):
        lookup(reader)


def test_storage_errors_are_not_silently_treated_as_missing_citations(
    tmp_path, publication_sample, monkeypatch
):
    config._set("consumer", "output_dir", str(tmp_path))
    with closing(CatalogHarvester(tmp_path)) as harvester:
        harvester.process_with_source(
            "event", publication_sample("cmip7"), KafkaSource("topic", 0, 0)
        )
    monkeypatch.setattr(
        SQLiteCatalog,
        "find_citation",
        Mock(side_effect=CatalogError("citation read failed")),
    )
    with pytest.raises(BatchError, match="citation read failed"):
        map_catalog(directory=tmp_path, projects=["cmip7"])


def test_failed_mapping_does_not_log_a_mapped_doi(tmp_path, publication_sample, caplog):
    config._set("consumer", "output_dir", str(tmp_path))
    message = publication_sample("cmip7")
    for asset in message["data"]["payload"]["item"]["assets"].values():
        asset["file:checksum"] = "invalid-checksum"
    with closing(CatalogHarvester(tmp_path)) as harvester:
        harvester.process_with_source("event", message, KafkaSource("topic", 0, 0))
    seed(tmp_path / "piddi.db")
    with caplog.at_level("INFO", logger="piddiplatsch.core.processing"):
        assert map_catalog(directory=tmp_path, projects=["cmip7"]).failed == 1
    assert not any("Mapped DOI" in message for message in caplog.messages)


@pytest.mark.parametrize(
    "project,item_id",
    [
        ("obs4mips", "obs4MIPs.x.v1"),
        ("cmip7", "CMIP7.short"),
        ("cmip7", "CMIP6.wrong.project.item.id.v1"),
        ("cmip7", None),
    ],
)
def test_unrecognized_identifiers_do_not_guess_a_citation(project, item_id):
    reader = Mock()
    assert CitationLookup(project, reader).find_doi(item_id) is None
    reader.find_citation.assert_not_called()
