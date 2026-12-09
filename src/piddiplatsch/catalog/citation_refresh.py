"""Reconcile cached citations with catalog IDs without decoding STAC payloads."""

import logging
from contextlib import closing
from time import perf_counter

from piddiplatsch.catalog.ownership import ensure_no_work_rebuild
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.core.registry import get_mapping_plugins
from piddiplatsch.monitoring.disk import get_disk_guard

LOGGER = logging.getLogger(__name__)


def _queue_requests(writer, requests):
    queued = 0
    with writer.transaction():
        for project, collection, item_id, doi in requests:
            previous = writer._execute(
                "SELECT doi_url,applied_doi FROM citation_work WHERE project=? AND collection_id=? AND item_id=?",
                (project, collection, item_id),
            ).fetchone()
            if previous is not None and previous[0] == doi:
                continue
            writer._execute(
                "INSERT INTO citation_work(project,collection_id,item_id,doi_url) VALUES (?,?,?,?) "
                "ON CONFLICT(project,collection_id,item_id) DO UPDATE SET doi_url=excluded.doi_url",
                (project, collection, item_id, doi),
            )
            queued += int(previous is None or previous[1] != doi)
    return queued


def scan_catalog_citations(directory):
    """Stream one covering-index scan, writing matching requests in short batches.

    Scan failure can leave completed batches queued. The next complete scan
    reconciles every citation again, so retries never depend on change flags.
    """
    started = perf_counter()
    counts = dict(scanned=0, matched=0, queued=0)
    guard = get_disk_guard(extra_paths=(directory,))
    guard.check(force=True)
    ensure_no_work_rebuild(directory)
    converters = {
        plugin.name: plugin.citation_dataset_id
        for plugin in get_mapping_plugins("all")
        if plugin.citation_dataset_id is not None
    }
    path = directory / "piddi.db"
    with (
        SQLiteCatalog("_citations", path) as writer,
        SQLiteCatalog("_citations", path, read_only=True) as reader,
    ):
        latest = {}
        for identity, version, doi in reader._execute(
            "SELECT id,version,doi_url FROM citations"
        ):
            suffix = f"_v{version}"
            if not doi or not identity.endswith(suffix):
                continue
            key = identity[: -len(suffix)]
            if key not in latest or version > latest[key][0]:
                latest[key] = (version, doi)
        requests = []
        with closing(
            reader._execute(
                "SELECT project,collection_id,item_id FROM catalog_items ORDER BY project,collection_id,item_id"
            )
        ) as items:
            for project, collection, item_id in items:
                counts["scanned"] += 1
                converter = converters.get(project)
                match = (
                    latest.get(converter(item_id)) if converter is not None else None
                )
                if match is not None:
                    counts["matched"] += 1
                    requests.append((project, collection, item_id, match[1]))
                if len(requests) >= 1000:
                    guard.check()
                    counts["queued"] += _queue_requests(writer, requests)
                    requests.clear()
                if counts["scanned"] % 100000 == 0:
                    guard.check()
                    LOGGER.info(
                        "[citations] Catalog scan: %s IDs, %s matches",
                        counts["scanned"],
                        counts["matched"],
                    )
        if requests:
            counts["queued"] += _queue_requests(writer, requests)
    LOGGER.info(
        "[citations] Catalog scan complete: %s IDs, %s matches, %s new refresh requests in %.2fs",
        counts["scanned"],
        counts["matched"],
        counts["queued"],
        perf_counter() - started,
    )
    return counts
