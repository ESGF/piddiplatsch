"""Fetch and atomically maintain the shared DOI citation cache."""

from __future__ import annotations

import fcntl
import logging
import re
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, field_validator

from piddiplatsch.catalog.api import get_catalog_directory
from piddiplatsch.catalog.citation_refresh import scan_catalog_citations
from piddiplatsch.catalog.ownership import ensure_no_work_rebuild
from piddiplatsch.catalog.sqlite import SQLiteCatalog
from piddiplatsch.config import config
from piddiplatsch.config.schema import CitationsConfig
from piddiplatsch.exceptions import CatalogError
from piddiplatsch.helpers import utc_now
from piddiplatsch.monitoring.disk import get_disk_guard

LOGGER = logging.getLogger(__name__)
DOI_URL = re.compile(r"https://doi\.org/10\.\d{4,9}/\S+", re.IGNORECASE)


class Citation(BaseModel):
    """Only cache dataset DOI metadata; related-paper citations are ignored."""

    model_config = ConfigDict(strict=True)

    id: str = Field(min_length=1)
    doi_url: str
    project_id: str = Field(min_length=1)
    activity_id: str = Field(min_length=1)
    institution_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    experiment_id: str = Field(min_length=1)
    domain_id: str | None = None
    version: int = Field(gt=0)
    publication_timestamp: str | None = None

    @field_validator("doi_url")
    @classmethod
    def _check_doi(cls, value):
        value = value.strip()
        if not DOI_URL.fullmatch(value):
            raise ValueError("Expected a DOI URL starting with https://doi.org/10.")
        return value

    @field_validator("publication_timestamp")
    @classmethod
    def _check_timestamp(cls, value):
        if value is not None:
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is None:
                raise ValueError("Publication timestamp must include a timezone")
        return value


def fetch_citations(settings: CitationsConfig) -> tuple[int, list[Citation]]:
    """Validate the complete response before opening a database writer."""
    import requests

    response = requests.get(settings.url, timeout=settings.timeout)
    response.raise_for_status()
    records = response.json()
    if not isinstance(records, list):
        raise ValueError("Citation API response must be a complete JSON list")
    citations = {}
    seen = set()
    for record in records:
        if not isinstance(record, dict):
            raise ValueError("Citation API records must be objects")
        identity = record.get("id")
        if not isinstance(identity, str) or not identity:
            raise ValueError("Citation API record requires a nonempty id")
        if identity in seen:
            raise ValueError(f"Duplicate citation ID: {identity}")
        seen.add(identity)
        doi = record.get("doi_url")
        if doi is None or (isinstance(doi, str) and not doi.strip()):
            continue
        citation = Citation.model_validate(record)
        citations[citation.id] = citation
    return len(records), list(citations.values())


@contextmanager
def _refresh_lock(directory: Path):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".citations.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another citation cache update is running") from exc
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def update_citations() -> dict[str, int] | None:
    """Upsert every DOI-bearing citation, preserving missing and failed data.

    The process lock covers fetch as well as commit so an older concurrent
    response cannot overwrite a newer refresh. A catalog scan then queues
    matching datasets; the normal sync worker owns mapping and publication.
    """
    settings = CitationsConfig.model_validate(config.get("citations", {}) or {})
    if not settings.enabled:
        return None
    directory = get_catalog_directory().resolve()
    guard = get_disk_guard(extra_paths=(directory,))
    guard.check(force=True)
    with _refresh_lock(directory):
        total, records = fetch_citations(settings)
        guard.check(force=True)
        ensure_no_work_rebuild(directory)
        now = utc_now().isoformat()
        counts = dict(
            total_records=total,
            doi_records=len(records),
            added=0,
            updated=0,
            unchanged=0,
            missing=0,
        )
        # Citations are global; this project view is only used for database
        # initialization and the shared transaction API, never project writes.
        with (
            SQLiteCatalog("_citations", directory / "piddi.db") as database,
            database.transaction(),
        ):
            connection = database._require_connection()
            fields = tuple(Citation.model_fields)
            existing = {
                row["id"]: row
                for row in (
                    dict(
                        zip(
                            (*fields, "missing_since"),
                            values,
                            strict=True,
                        )
                    )
                    for values in connection.execute(
                        "SELECT id,doi_url,project_id,activity_id,institution_id,source_id,experiment_id,"
                        "domain_id,version,publication_timestamp,missing_since FROM citations"
                    )
                )
            }
            present = set()
            for record in records:
                values = record.model_dump()
                previous = existing.get(record.id)
                changed = previous is None or any(
                    previous[key] != values[key] for key in fields
                )
                present.add(record.id)
                if previous is None:
                    counts["added"] += 1
                elif changed:
                    counts["updated"] += 1
                else:
                    counts["unchanged"] += 1
                connection.execute(
                    "INSERT INTO citations (id,doi_url,project_id,activity_id,institution_id,source_id,experiment_id,"
                    "domain_id,version,publication_timestamp,last_seen_at) "
                    "VALUES (:id,:doi_url,:project_id,:activity_id,:institution_id,:source_id,:experiment_id,"
                    ":domain_id,:version,:publication_timestamp,:now) "
                    "ON CONFLICT(id) DO UPDATE SET doi_url=excluded.doi_url,project_id=excluded.project_id,"
                    "activity_id=excluded.activity_id,institution_id=excluded.institution_id,source_id=excluded.source_id,"
                    "experiment_id=excluded.experiment_id,domain_id=excluded.domain_id,version=excluded.version,"
                    "publication_timestamp=excluded.publication_timestamp,last_seen_at=excluded.last_seen_at,"
                    "missing_since=NULL",
                    {**values, "now": now},
                )
            for identity, previous in existing.items():
                if identity not in present:
                    counts["missing"] += 1
                    connection.execute(
                        "UPDATE citations SET missing_since=COALESCE(missing_since,?) WHERE id=?",
                        (now, identity),
                    )
                    if previous["missing_since"] is None:
                        LOGGER.warning(
                            "Cached citation missing from DOI-bearing API records: %s",
                            identity,
                        )
            connection.execute(
                "INSERT INTO citation_refreshes (source_url,refreshed_at,total_records,doi_records,added,updated,unchanged,missing) "
                "VALUES (:url,:now,:total_records,:doi_records,:added,:updated,:unchanged,:missing)",
                {**counts, "url": settings.url, "now": now},
            )
        LOGGER.info("Citation cache updated: %s", counts)
        try:
            counts.update(scan_catalog_citations(directory))
        except (CatalogError, OSError, ValueError, RuntimeError) as exc:
            raise CatalogError(
                f"Citation cache committed, but catalog scan failed: {exc}. "
                "Rerun citations update to resume reconciliation."
            ) from exc
        return counts
