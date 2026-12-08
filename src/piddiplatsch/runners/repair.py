"""Repair plugin-derived catalog indexes without replaying publications."""

from piddiplatsch.catalog.ownership import ensure_no_work_rebuild, harvest_lock
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.core.registry import get_plugin
from piddiplatsch.output_maintenance import output_maintenance_lock
from piddiplatsch.runners.reset import processing_paths
from piddiplatsch.runners.sync import _worker_lock


def repair_catalog(settings, project, *, apply=False):
    plugin = get_plugin(project)
    output, database, _, _ = processing_paths(settings, plugin.name)
    if not database.is_file():
        raise ValueError(f"Database not found: {database}")
    if not apply:
        with SQLiteCatalog(plugin.name, database, read_only=True) as catalog:
            return catalog.repair_indexes(plugin.catalog_index)
    with (
        harvest_lock(database.parent) as harvest_owned,
        _worker_lock(database.parent) as worker_owned,
        output_maintenance_lock(output) as output_owned,
    ):
        if not (harvest_owned and worker_owned and output_owned):
            raise RuntimeError(
                "Stop harvest, batch workers and maintenance before repairing"
            )
        ensure_no_work_rebuild(database.parent)
        with SQLiteCatalog(plugin.name, database) as catalog:
            with catalog.transaction():
                return catalog.repair_indexes(plugin.catalog_index, apply=True)
