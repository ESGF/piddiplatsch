"""Project-scoped SQLite catalog, work stream, and transactional Handle outbox."""

import json
import sqlite3
import zlib
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import cached_property
from pathlib import Path

from piddiplatsch.catalog.base import BaseCatalog, BaseCatalogTransaction
from piddiplatsch.catalog.models import (
    CITATION_TOPIC,
    CatalogEntry,
    KafkaCheckpoint,
    PendingWork,
    WorkItem,
)
from piddiplatsch.exceptions import CatalogError

_SCHEMA_VERSION = 8
_SCHEMA = """
CREATE TABLE IF NOT EXISTS catalog_items (
    project TEXT NOT NULL, collection_id TEXT NOT NULL, item_id TEXT NOT NULL,
    dataset_id TEXT NOT NULL, version_number INTEGER NOT NULL,
    stac_blob BLOB NOT NULL, last_update TEXT NOT NULL,
    PRIMARY KEY (project, collection_id, item_id)
);
CREATE INDEX IF NOT EXISTS catalog_versions
    ON catalog_items(project, collection_id, dataset_id, version_number);
CREATE TABLE IF NOT EXISTS work_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project TEXT NOT NULL, topic TEXT NOT NULL, partition INTEGER NOT NULL,
    offset INTEGER NOT NULL, stac_blob BLOB NOT NULL,
    event_type TEXT NOT NULL CHECK(event_type IN ('full','patch')),
    state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','mapped','invalid','published')),
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    batch_id TEXT, message TEXT, handle_count INTEGER NOT NULL DEFAULT 0,
    UNIQUE(topic, partition, offset)
);
CREATE INDEX IF NOT EXISTS work_selection ON work_items(project, state, id);
CREATE INDEX IF NOT EXISTS work_batches ON work_items(project, batch_id);
CREATE TABLE IF NOT EXISTS kafka_checkpoints (
    topic TEXT NOT NULL, partition INTEGER NOT NULL, next_offset INTEGER NOT NULL,
    PRIMARY KEY(topic, partition)
);
CREATE TABLE IF NOT EXISTS stats (
    kind TEXT NOT NULL CHECK(kind IN ('batch','run')),
    project TEXT NOT NULL, id TEXT NOT NULL,
    status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    mapped_at TEXT, published_at TEXT,
    items INTEGER NOT NULL DEFAULT 0, invalid_items INTEGER NOT NULL DEFAULT 0,
    handles INTEGER NOT NULL DEFAULT 0, prepared_handles INTEGER NOT NULL DEFAULT 0,
    alias_handles INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0,
    full_events INTEGER NOT NULL DEFAULT 0, patch_events INTEGER NOT NULL DEFAULT 0,
    message TEXT, runtime TEXT,
    PRIMARY KEY(kind, project, id)
);
CREATE TABLE IF NOT EXISTS outbox_batches (
    project TEXT NOT NULL, batch_id TEXT NOT NULL,
    first_work_id INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN ('ready','published')),
    manifest BLOB NOT NULL,
    PRIMARY KEY(project,batch_id)
);
CREATE INDEX IF NOT EXISTS outbox_ready ON outbox_batches(project,status,first_work_id);
CREATE TABLE IF NOT EXISTS handle_outbox (
    project TEXT NOT NULL, batch_id TEXT NOT NULL, position INTEGER NOT NULL,
    handle TEXT NOT NULL, payload BLOB NOT NULL,
    published INTEGER NOT NULL DEFAULT 0 CHECK(published IN (0,1)),
    PRIMARY KEY(project,batch_id,position)
);
CREATE TABLE IF NOT EXISTS citations (
    id TEXT PRIMARY KEY NOT NULL, doi_url TEXT NOT NULL,
    project_id TEXT NOT NULL, activity_id TEXT NOT NULL,
    institution_id TEXT NOT NULL, source_id TEXT NOT NULL, experiment_id TEXT NOT NULL,
    domain_id TEXT, version INTEGER NOT NULL CHECK(version > 0), publication_timestamp TEXT,
    last_seen_at TEXT NOT NULL, missing_since TEXT
);
CREATE INDEX IF NOT EXISTS citation_facets ON citations
    (project_id, activity_id, institution_id, source_id, experiment_id, domain_id, version);
CREATE TABLE IF NOT EXISTS citation_refreshes (
    id INTEGER PRIMARY KEY AUTOINCREMENT, source_url TEXT NOT NULL,
    refreshed_at TEXT NOT NULL, total_records INTEGER NOT NULL,
    doi_records INTEGER NOT NULL, added INTEGER NOT NULL, updated INTEGER NOT NULL,
    unchanged INTEGER NOT NULL, missing INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS citation_work (
    project TEXT NOT NULL, collection_id TEXT NOT NULL, item_id TEXT NOT NULL,
    doi_url TEXT NOT NULL, applied_doi TEXT, work_id INTEGER,
    PRIMARY KEY(project,collection_id,item_id)
);
CREATE INDEX IF NOT EXISTS citation_work_pending ON citation_work(project,collection_id,item_id)
    WHERE work_id IS NULL AND applied_doi IS NOT doi_url;
"""


def _now():
    return datetime.now(UTC).isoformat()


def _encode(entry):
    # A snapshot envelope keeps local provenance out of the original STAC item.
    entry.__post_init__()
    return zlib.compress(
        json.dumps(
            {
                "collection_id": entry.collection_id,
                "item": entry.item,
                "dataset_id": entry.dataset_id,
                "version_number": entry.version_number,
                "publication_time": entry.publication_time,
                "remote_refresh": entry.remote_refresh,
            },
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode(),
        3,
    )


def _decode(blob):
    try:
        return CatalogEntry(**json.loads(zlib.decompress(blob)))
    except (ValueError, TypeError, zlib.error) as exc:
        raise CatalogError(f"Invalid stored STAC snapshot: {exc}") from exc


class SQLiteCatalog(BaseCatalog):
    """One project view of piddi.db. Connections belong to one thread.

    Read-only instances hold a stable snapshot. Writers use short explicit
    transactions. Older versions gain the outbox and citation cache on open.
    """

    def __init__(self, project, path, *, timeout=5.0, read_only=False):
        super().__init__(project)
        self.path = Path(path).resolve()
        self.read_only = read_only
        self._connection = None
        self._active_transaction = None
        self._read_connections = set()
        try:
            if read_only:
                self._connection = sqlite3.connect(
                    self.path.as_uri() + "?mode=ro",
                    uri=True,
                    timeout=timeout,
                    isolation_level=None,
                )
                self._execute("BEGIN")
                if self._execute("PRAGMA user_version").fetchone()[0] not in (
                    4,
                    5,
                    6,
                    7,
                    _SCHEMA_VERSION,
                ):
                    raise CatalogError(
                        "Unsupported database schema; start with a fresh piddi.db"
                    )
                self._execute("SELECT project FROM catalog_items LIMIT 0")
            else:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self._connection = sqlite3.connect(
                    self.path, timeout=timeout, isolation_level=None
                )
                tables = {
                    row[0]
                    for row in self._execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                if (
                    tables
                    and not {
                        "catalog_items",
                        "work_items",
                        "kafka_checkpoints",
                        "stats",
                    }
                    <= tables
                ):
                    raise CatalogError(
                        "Legacy database detected; start with a fresh piddi.db"
                    )
                version = self._execute("PRAGMA user_version").fetchone()[0]
                if version not in (0, 4, 5, 6, 7, _SCHEMA_VERSION):
                    raise CatalogError("Unsupported database schema")
                self._execute("PRAGMA journal_mode=WAL")
                self._execute("PRAGMA synchronous=FULL")
                migration = ""
                if version == 6:
                    columns = {
                        row[1] for row in self._execute("PRAGMA table_info(citations)")
                    }
                    # Preserve citation data while removing draft bookkeeping.
                    for column, sql in (
                        (
                            "first_seen_at",
                            "ALTER TABLE citations DROP COLUMN first_seen_at;\n",
                        ),
                        (
                            "updated_at",
                            "ALTER TABLE citations DROP COLUMN updated_at;\n",
                        ),
                        (
                            "doi_updated_at",
                            "ALTER TABLE citations DROP COLUMN doi_updated_at;\n",
                        ),
                    ):
                        if column in columns:
                            migration += sql
                self._require_connection().executescript(
                    "BEGIN IMMEDIATE;\n"
                    + migration
                    + _SCHEMA
                    + f"\nPRAGMA user_version={_SCHEMA_VERSION};\nCOMMIT;"
                )
        except (OSError, sqlite3.Error, CatalogError) as exc:
            self.close()
            raise CatalogError(f"Could not open database {self.path}: {exc}") from exc

    def _require_connection(self):
        if self._connection is None:
            raise CatalogError("Catalog is closed")
        return self._connection

    def _execute(self, sql, parameters=()):
        try:
            return self._require_connection().execute(sql, parameters)
        except (sqlite3.Error, OverflowError) as exc:
            if self._active_transaction is not None:
                self._active_transaction._failed = True
            raise CatalogError(f"SQLite operation failed: {exc}") from exc

    @contextmanager
    def transaction(self):
        if self.read_only:
            raise CatalogError("Catalog is read-only")
        if self._active_transaction is not None:
            raise CatalogError("Nested catalog transactions are unsupported")
        self._execute("BEGIN IMMEDIATE")
        transaction = SQLiteCatalogTransaction(self)
        self._active_transaction = transaction
        try:
            yield transaction
            transaction._require_active()
            if transaction._failed:
                raise CatalogError("Cannot commit a failed catalog transaction")
            self._execute("COMMIT")
        except BaseException:
            if self._connection is not None and self._connection.in_transaction:
                self._execute("ROLLBACK")
            raise
        finally:
            self._active_transaction = None

    def get_item(self, collection_id, item_id):
        row = self._execute(
            "SELECT stac_blob FROM catalog_items WHERE project=? AND collection_id=? AND item_id=?",
            (self.project, collection_id, item_id),
        ).fetchone()
        return _decode(row[0]) if row else None

    @cached_property
    def _has_citations(self):
        # Older read-only snapshots remain usable before a cache upgrade.
        return (
            self._execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='citations'"
            ).fetchone()
            is not None
        )

    def find_citation(self, citation_dataset_id):
        self._require_connection()
        if not self._has_citations:
            return None
        row = self._execute(
            # Use the ID primary key to narrow candidates, then require the exact
            # version suffix. LIKE would interpret '_' and '%' inside IDs.
            "SELECT doi_url FROM citations WHERE id>=? AND id<? "
            "AND id=? || '_v' || version AND doi_url<>'' "
            "ORDER BY version DESC,id DESC LIMIT 1",
            (
                citation_dataset_id + "_v",
                citation_dataset_id + "_w",
                citation_dataset_id,
            ),
        ).fetchone()
        return row[0] if row else None

    def repair_indexes(self, indexer, *, apply=False):
        """Recompute derived metadata without changing STAC or event history.

        Apply inside a catalog transaction; preview on a read-only snapshot.
        Stream in primary-key order so large projects need no in-memory plan.
        """
        if apply and self._active_transaction is None:
            raise CatalogError("Index repair requires an active catalog transaction")
        counts = dict(items=0, changed=0)
        cursor = self._execute(
            "SELECT collection_id,item_id,dataset_id,version_number,stac_blob "
            "FROM catalog_items WHERE project=? ORDER BY collection_id,item_id",
            (self.project,),
        )
        try:
            for collection, item_id, old_dataset, old_version, blob in cursor:
                try:
                    entry = _decode(blob)
                    if entry.collection_id != collection or entry.item_id != item_id:
                        raise ValueError(
                            "Stored snapshot identity differs from catalog key"
                        )
                    dataset_id, version = indexer(item_id)
                    repaired = replace(
                        entry, dataset_id=dataset_id, version_number=version
                    )
                    if version > 2**63 - 1:
                        raise ValueError("Version number exceeds SQLite integer range")
                    counts["items"] += 1
                    if (
                        old_dataset,
                        old_version,
                        entry.dataset_id,
                        entry.version_number,
                    ) == (dataset_id, version, dataset_id, version):
                        continue
                    counts["changed"] += 1
                    if apply:
                        self._execute(
                            "UPDATE catalog_items SET dataset_id=?,version_number=?,stac_blob=? "
                            "WHERE project=? AND collection_id=? AND item_id=?",
                            (
                                dataset_id,
                                version,
                                _encode(repaired),
                                self.project,
                                collection,
                                item_id,
                            ),
                        )
                except (CatalogError, ValueError, TypeError, OverflowError) as exc:
                    if self._active_transaction is not None:
                        self._active_transaction._failed = True
                    raise CatalogError(
                        f"Cannot repair catalog item {item_id!r}: {exc}"
                    ) from exc
        finally:
            cursor.close()
        return counts

    def find_previous_version(self, collection_id, dataset_id, version_number):
        row = self._execute(
            "SELECT item_id FROM catalog_items WHERE project=? AND collection_id=? AND dataset_id=? "
            "AND version_number<? ORDER BY version_number DESC, item_id DESC LIMIT 1",
            (self.project, collection_id, dataset_id, version_number),
        ).fetchone()
        return row[0] if row else None

    def find_versions(self, collection_id, dataset_id, limit=100):
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        return [
            row[0]
            for row in self._execute(
                "SELECT item_id FROM catalog_items WHERE project=? AND collection_id=? "
                "AND dataset_id=? ORDER BY version_number DESC, item_id DESC LIMIT ?",
                (self.project, collection_id, dataset_id, limit),
            )
        ]

    def get_checkpoint(self, topic, partition):
        row = self._execute(
            "SELECT topic, partition, next_offset FROM kafka_checkpoints WHERE topic=? AND partition=?",
            (topic, partition),
        ).fetchone()
        return KafkaCheckpoint(*row) if row else None

    def latest_event_date(self):
        # No source-date columns: the normal queue uses local insertion order.
        return max(
            (entry.event_date for entry in self.iter_items() if entry.event_date),
            default=None,
        )

    def iter_items(
        self,
        *,
        collection_id=None,
        from_date=None,
        to_date=None,
        remote_refresh_only=False,
    ):
        sql = "SELECT stac_blob FROM catalog_items WHERE project=?"
        params = [self.project]
        if collection_id is not None:
            sql += " AND collection_id=?"
            params.append(collection_id)
        reader = (
            self._require_connection()
            if self.read_only
            else sqlite3.connect(
                self.path.as_uri() + "?mode=ro", uri=True, isolation_level=None
            )
        )
        cursor = None
        try:
            if not self.read_only:
                self._read_connections.add(reader)
                reader.execute("BEGIN")
            cursor = reader.execute(sql + " ORDER BY collection_id, item_id", params)
            for row in cursor:
                self._require_connection()
                entry = _decode(row[0])
                if remote_refresh_only and entry.remote_refresh is None:
                    continue
                if from_date is not None and (
                    entry.event_date is None or entry.event_date < from_date
                ):
                    continue
                if to_date is not None and (
                    entry.event_date is None or entry.event_date > to_date
                ):
                    continue
                yield entry
        except sqlite3.Error as exc:
            raise CatalogError(f"Could not stream catalog: {exc}") from exc
        finally:
            if self.read_only:
                if self._connection is not None and cursor is not None:
                    cursor.close()
            else:
                self._read_connections.discard(reader)
                reader.close()

    def pending_work(self, max_id=None):
        frontier = self._execute(
            "SELECT COALESCE(MAX(id),0) FROM work_items WHERE project=?",
            (self.project,),
        ).fetchone()[0]
        count, oldest = self._execute(
            "SELECT COUNT(*), MIN(created_at) FROM work_items WHERE project=? AND state='pending' AND id<=?",
            (self.project, frontier if max_id is None else max_id),
        ).fetchone()
        return PendingWork(
            count,
            datetime.fromisoformat(oldest) if oldest else None,
            frontier,
        )

    def _work_selection(self, frontier, from_date, to_date, after_id):
        sql = "FROM work_items WHERE project=? AND state='pending' AND id>? AND id<=?"
        params = [self.project, after_id, frontier]
        if from_date is not None:
            sql += " AND created_at>=?"
            params.append(
                datetime.combine(from_date, datetime.min.time(), UTC).isoformat()
            )
        if to_date is not None:
            sql += " AND created_at<?"
            params.append(
                datetime.combine(
                    to_date + timedelta(days=1), datetime.min.time(), UTC
                ).isoformat()
            )
        return sql, params

    def iter_pending(
        self, limit, max_id=None, *, from_date=None, to_date=None, offset=0
    ):
        frontier = self.pending_work().last_id if max_id is None else max_id
        for identity in self.select_work_ids(
            limit, frontier, from_date=from_date, to_date=to_date, offset=offset
        ):
            yield self.get_work(identity)

    def select_work_ids(
        self, limit, frontier, *, from_date=None, to_date=None, offset=0, after_id=0
    ):
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        sql, params = self._work_selection(frontier, from_date, to_date, after_id)
        return [
            row[0]
            for row in self._execute(
                "SELECT id " + sql + " ORDER BY id LIMIT ? OFFSET ?",
                (*params, limit, offset),
            )
        ]

    def skip_work(self, limit, frontier, *, from_date=None, to_date=None):
        sql, params = self._work_selection(frontier, from_date, to_date, 0)
        # Aggregate in SQLite so even a large offset uses bounded Python memory.
        return self._execute(
            "SELECT COUNT(*), COALESCE(MAX(id),0) FROM (SELECT id "  # noqa: S608 - only fixed internal SQL fragments
            + sql
            + " ORDER BY id LIMIT ?)",
            (*params, limit),
        ).fetchone()

    def get_work(self, identity):
        row = self._execute(
            "SELECT stac_blob,event_type,topic FROM work_items WHERE project=? AND id=?",
            (self.project, identity),
        ).fetchone()
        if row is None:
            raise CatalogError(f"Work entry {identity} is missing")
        return WorkItem(
            _decode(row[0]),
            identity,
            "citation" if row[2] == CITATION_TOPIC else row[1],
        )

    def prepare_citation_work(self, limit):
        """Append fresh dataset-only snapshots after the project's normal work.

        Harvest and this operation serialize through SQLite. Events harvested
        afterwards get newer work IDs and cannot be overwritten by this snapshot.
        """
        with self.transaction():
            if self._execute(
                "SELECT 1 FROM work_items WHERE project=? AND state IN ('pending','mapped') LIMIT 1",
                (self.project,),
            ).fetchone():
                return 0
            requests = self._execute(
                "SELECT q.collection_id,q.item_id,c.stac_blob FROM citation_work q INDEXED BY citation_work_pending "
                "JOIN catalog_items c USING(project,collection_id,item_id) "
                "WHERE q.project=? AND q.work_id IS NULL AND q.applied_doi IS NOT q.doi_url "
                "ORDER BY q.collection_id,q.item_id LIMIT ?",
                (self.project, limit),
            ).fetchall()
            offset = self._execute(
                "SELECT COALESCE(MAX(offset),-1)+1 FROM work_items WHERE topic=? AND partition=0",
                (CITATION_TOPIC,),
            ).fetchone()[0]
            now = _now()
            for position, (collection, item_id, blob) in enumerate(requests, offset):
                cursor = self._execute(
                    "INSERT INTO work_items(project,topic,partition,offset,stac_blob,event_type,created_at,updated_at) "
                    "VALUES (?,?,0,?,?,'full',?,?)",
                    (self.project, CITATION_TOPIC, position, blob, now, now),
                )
                self._execute(
                    "UPDATE citation_work SET work_id=? WHERE project=? AND collection_id=? AND item_id=?",
                    (cursor.lastrowid, self.project, collection, item_id),
                )
            return len(requests)

    def seal_batch(
        self, batch_id, outcomes, *, records=None, manifest=None, successes=None
    ):
        """Commit one retained batch summary with its work-state transitions."""
        with self.transaction():
            items = invalid = handles = aliases = full = patches = 0
            existing = self._execute(
                "SELECT 1 FROM stats WHERE kind='batch' AND project=? AND id=?",
                (self.project, batch_id),
            ).fetchone()
            for outcome in outcomes:
                identity, error = outcome["id"], outcome.get("error")
                row = self._execute(
                    "SELECT state,batch_id,event_type,topic FROM work_items WHERE project=? AND id=?",
                    (self.project, identity),
                ).fetchone()
                desired = "invalid" if error is not None else "mapped"
                if row is None:
                    raise CatalogError(
                        "Batch source work is missing; refusing stale batch"
                    )
                state = row[:2]
                if state == (desired, batch_id) or state == ("published", batch_id):
                    if not existing:
                        raise CatalogError("Batch statistics are missing")
                    continue
                if state != ("pending", None) or existing:
                    raise CatalogError("Work already belongs to another batch or state")
                prepared = outcome.get("handle_count") if error is None else 0
                alias_count = outcome.get("alias_count", 0) if error is None else 0
                if type(prepared) is not int or prepared < 0:
                    raise CatalogError("Missing or invalid prepared Handle count")
                if type(alias_count) is not int or not 0 <= alias_count <= prepared:
                    raise CatalogError("Invalid alias Handle count")
                self._execute(
                    "UPDATE work_items SET state=?,batch_id=?,message=?,updated_at=?,handle_count=? WHERE id=?",
                    (desired, batch_id, error, _now(), prepared, identity),
                )
                items += int(error is None)
                invalid += int(error is not None)
                handles += prepared
                aliases += alias_count
                full += int(row[2] == "full" and row[3] != CITATION_TOPIC)
                patches += int(row[2] == "patch")
            if existing:
                if records is not None:
                    self._store_outbox(batch_id, records, manifest, successes)
                return
            if not items and not invalid:
                raise CatalogError("Cannot seal an empty batch")
            now = _now()
            self._execute(
                "INSERT INTO stats(kind,project,id,status,created_at,updated_at,mapped_at,"
                "items,invalid_items,prepared_handles,alias_handles,errors,full_events,patch_events) "
                "VALUES ('batch',?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.project,
                    batch_id,
                    "ready" if items else "invalid",
                    now,
                    now,
                    now,
                    items,
                    invalid,
                    handles,
                    aliases,
                    invalid,
                    full,
                    patches,
                ),
            )
            if records is not None:
                self._store_outbox(batch_id, records, manifest, successes)

    def _store_outbox(self, batch_id, records, manifest, successes):
        if self._execute(
            "SELECT 1 FROM outbox_batches WHERE project=? AND batch_id=?",
            (self.project, batch_id),
        ).fetchone():
            return
        successes = successes or {}
        count = 0
        for count, record in enumerate(records, 1):
            handle = record.get("handle")
            if (
                not isinstance(handle, str)
                or not handle
                or record.get("project") != self.project
            ):
                raise CatalogError("Invalid Handle in publication outbox")
            self._execute(
                "INSERT INTO handle_outbox(project,batch_id,position,handle,payload,published) VALUES (?,?,?,?,?,?)",
                (
                    self.project,
                    batch_id,
                    count,
                    handle,
                    zlib.compress(json.dumps(record, allow_nan=False).encode()),
                    int(count <= successes.get(handle, 0)),
                ),
            )
        prepared = self._execute(
            "SELECT prepared_handles FROM stats WHERE kind='batch' AND project=? AND id=?",
            (self.project, batch_id),
        ).fetchone()[0]
        if count != manifest["handle_count"] or count != prepared:
            raise CatalogError("Outbox Handle count does not match mapped batch")
        for handle, position in successes.items():
            if self._execute(
                "SELECT handle FROM handle_outbox WHERE project=? AND batch_id=? AND position=?",
                (self.project, batch_id, position),
            ).fetchone() != (handle,):
                raise CatalogError(
                    "Legacy publication progress does not match outbox payloads"
                )
        saved = dict(manifest, mapping_acknowledged=True, outbox=True)
        self._execute(
            "INSERT INTO outbox_batches(project,batch_id,first_work_id,status,manifest) VALUES (?,?,?,'ready',?)",
            (
                self.project,
                batch_id,
                min(row["id"] for row in saved["outcomes"]),
                zlib.compress(json.dumps(saved, allow_nan=False).encode()),
            ),
        )

    def outbox_manifest(self, batch_id):
        row = self._execute(
            "SELECT manifest FROM outbox_batches WHERE project=? AND batch_id=?",
            (self.project, batch_id),
        ).fetchone()
        return json.loads(zlib.decompress(row[0])) if row else None

    def ready_outbox(self):
        return [
            json.loads(zlib.decompress(row[0]))
            for row in self._execute(
                "SELECT manifest FROM outbox_batches WHERE project=? AND status='ready' ORDER BY first_work_id,batch_id",
                (self.project,),
            )
        ]

    def publish_batch(self, batch_id, handle_count, *, error=None, manifest=None):
        """Update the same batch row; only full completion counts as published."""
        with self.transaction():
            row = self._execute(
                "SELECT status,prepared_handles FROM stats WHERE kind='batch' AND project=? AND id=?",
                (self.project, batch_id),
            ).fetchone()
            if row is None:
                raise CatalogError("Batch statistics are missing")
            status, prepared = row
            if type(handle_count) is not int or handle_count != prepared:
                raise CatalogError(
                    "Publication Handle count does not match the prepared batch"
                )
            if status == "published":
                return
            if (
                error is None
                and self._execute(
                    "SELECT 1 FROM handle_outbox WHERE project=? AND batch_id=? AND published=0 LIMIT 1",
                    (self.project, batch_id),
                ).fetchone()
            ):
                raise CatalogError("Outbox still contains unacknowledged Handle writes")
            now = _now()
            if error is not None:
                self._execute(
                    "UPDATE work_items SET message=? WHERE project=? AND batch_id=? AND state='mapped'",
                    (error, self.project, batch_id),
                )
                self._execute(
                    "UPDATE stats SET status='publication_failed',errors=errors+1,message=?,updated_at=? "
                    "WHERE kind='batch' AND project=? AND id=?",
                    (error, now, self.project, batch_id),
                )
            else:
                self._execute(
                    "UPDATE work_items SET state='published',message=NULL,updated_at=? "
                    "WHERE project=? AND batch_id=? AND state='mapped'",
                    (now, self.project, batch_id),
                )
                self._execute(
                    "UPDATE stats SET status='published',handles=prepared_handles,published_at=?,updated_at=?,message=NULL "
                    "WHERE kind='batch' AND project=? AND id=?",
                    (now, now, self.project, batch_id),
                )
            saved = manifest or self.outbox_manifest(batch_id)
            if saved is not None:
                saved = dict(saved)
                if error is None:
                    self._record_citation_outcomes(saved)
                    saved.update(status="published", published_at=now)
                    saved.pop("publication_error", None)
                    self._execute(
                        "DELETE FROM handle_outbox WHERE project=? AND batch_id=?",
                        (self.project, batch_id),
                    )
                else:
                    saved["publication_error"] = str(error)
                self._execute(
                    "UPDATE outbox_batches SET status=?,manifest=? WHERE project=? AND batch_id=?",
                    (
                        "published" if error is None else "ready",
                        zlib.compress(json.dumps(saved, allow_nan=False).encode()),
                        self.project,
                        batch_id,
                    ),
                )

    def _record_citation_outcomes(self, manifest):
        """Apply DOI markers only with the publication completion transaction."""
        for outcome in manifest.get("outcomes", []):
            citation = outcome.get("citation")
            if outcome.get("error") is not None or not citation:
                continue
            collection, item_id, doi = (
                citation["collection_id"],
                citation["item_id"],
                citation.get("doi_url"),
            )
            if doi is None:
                self._execute(
                    "UPDATE citation_work SET applied_doi=NULL,work_id=CASE WHEN work_id=? OR EXISTS "
                    "(SELECT 1 FROM work_items w WHERE w.id=citation_work.work_id AND w.state='invalid') THEN NULL ELSE work_id END "
                    "WHERE project=? AND collection_id=? AND item_id=?",
                    (outcome["id"], self.project, collection, item_id),
                )
            else:
                self._execute(
                    "INSERT INTO citation_work(project,collection_id,item_id,doi_url,applied_doi) VALUES (?,?,?,?,?) "
                    "ON CONFLICT(project,collection_id,item_id) DO UPDATE SET applied_doi=excluded.applied_doi,"
                    "work_id=CASE WHEN work_id=? OR EXISTS "
                    "(SELECT 1 FROM work_items w WHERE w.id=citation_work.work_id AND w.state='invalid') THEN NULL ELSE work_id END",
                    (
                        self.project,
                        collection,
                        item_id,
                        doi,
                        doi,
                        outcome["id"],
                    ),
                )

    def retry_invalid(self, identities):
        with self.transaction():
            for identity in identities:
                row = self._execute(
                    "SELECT state FROM work_items WHERE project=? AND id=?",
                    (self.project, identity),
                ).fetchone()
                if row != ("invalid",):
                    raise CatalogError(f"Work entry {identity} is not invalid")
                if self._execute(
                    "SELECT 1 FROM stats WHERE kind='batch' AND project=? AND handles>0 LIMIT 1",
                    (self.project,),
                ).fetchone():
                    raise CatalogError(
                        "This project has published output; harvest a correction or reset the complete project for ordered replay"
                    )
                if self._execute(
                    "SELECT 1 FROM work_items WHERE project=? AND id>? AND state IN ('mapped','published') LIMIT 1",
                    (self.project, identity),
                ).fetchone():
                    raise CatalogError(
                        "A newer snapshot was mapped or published; retry would risk a stale overwrite. Harvest a correction instead"
                    )
                self._execute(
                    "UPDATE work_items SET state='pending',batch_id=NULL,message=NULL,updated_at=? WHERE id=?",
                    (_now(), identity),
                )

    def reset(self):
        with self.transaction():
            if self._execute(
                "SELECT 1 FROM catalog_items WHERE project<>? UNION ALL SELECT 1 FROM work_items WHERE project<>? LIMIT 1",
                (self.project, self.project),
            ).fetchone():
                raise CatalogError(
                    "Project-only harvest cleaning is unsafe with shared Kafka checkpoints; start with a fresh database"
                )
            self._execute("DELETE FROM catalog_items WHERE project=?", (self.project,))
            self._execute("DELETE FROM citation_work WHERE project=?", (self.project,))
            self._execute("DELETE FROM work_items WHERE project=?", (self.project,))
            self._execute("DELETE FROM kafka_checkpoints")
            self._execute("DELETE FROM handle_outbox WHERE project=?", (self.project,))
            self._execute("DELETE FROM outbox_batches WHERE project=?", (self.project,))

    def compact(self):
        if (
            self.read_only
            or self._active_transaction is not None
            or self._read_connections
        ):
            raise CatalogError("Cannot compact a read-only or active database")
        if self._execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]:
            raise CatalogError(
                "Cannot compact while another connection holds a WAL snapshot"
            )
        self._execute("VACUUM")

    def close(self):
        for reader in self._read_connections:
            reader.close()
        self._read_connections.clear()
        if self._connection is not None:
            self._connection.close()
        self._connection = None
        self._active_transaction = None


class SQLiteCatalogTransaction(BaseCatalogTransaction):
    def __init__(self, catalog):
        self._catalog = catalog
        self._failed = False

    def _require_active(self):
        self._catalog._require_connection()
        if self._catalog._active_transaction is not self:
            raise CatalogError("Catalog transaction is no longer active")

    def get_item(self, *args):
        self._require_active()
        return self._catalog.get_item(*args)

    def find_citation(self, *args, **kwargs):
        self._require_active()
        return self._catalog.find_citation(*args, **kwargs)

    def find_previous_version(self, *args):
        self._require_active()
        return self._catalog.find_previous_version(*args)

    def find_versions(self, *args, **kwargs):
        self._require_active()
        return self._catalog.find_versions(*args, **kwargs)

    def get_checkpoint(self, *args):
        self._require_active()
        return self._catalog.get_checkpoint(*args)

    def latest_event_date(self):
        self._require_active()
        return self._catalog.latest_event_date()

    def pending_work(self, *args):
        self._require_active()
        return self._catalog.pending_work(*args)

    def iter_pending(self, *args, **kwargs):
        self._require_active()
        return self._catalog.iter_pending(*args, **kwargs)

    def put_item(self, entry):
        self._require_active()
        try:
            blob = _encode(entry)
            self._catalog._execute(
                "INSERT INTO catalog_items VALUES (?,?,?,?,?,?,?) "
                "ON CONFLICT(project,collection_id,item_id) DO UPDATE SET dataset_id=excluded.dataset_id,"
                "version_number=excluded.version_number,stac_blob=excluded.stac_blob,last_update=excluded.last_update",
                (
                    self._catalog.project,
                    entry.collection_id,
                    entry.item_id,
                    entry.dataset_id,
                    entry.version_number,
                    blob,
                    _now(),
                ),
            )
        except (
            ValueError,
            TypeError,
            OverflowError,
            UnicodeError,
            CatalogError,
        ) as exc:
            self._failed = True
            raise CatalogError(f"Could not store catalog item: {exc}") from exc

    def add_work(self, entry, source, *, event_type="full"):
        self._require_active()
        try:
            if event_type not in ("full", "patch"):
                raise ValueError("Work event_type must be full or patch")
            timestamp = _now()
            self._catalog._execute(
                "INSERT INTO work_items "
                "(project,topic,partition,offset,stac_blob,event_type,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (
                    self._catalog.project,
                    source.topic,
                    source.partition,
                    source.offset,
                    _encode(entry),
                    event_type,
                    timestamp,
                    timestamp,
                ),
            )
        except (ValueError, TypeError, OverflowError, CatalogError) as exc:
            self._failed = True
            raise CatalogError(f"Could not store work snapshot: {exc}") from exc

    def set_checkpoint(self, checkpoint):
        self._require_active()
        previous = self.get_checkpoint(checkpoint.topic, checkpoint.partition)
        if previous is not None and checkpoint.next_offset < previous.next_offset:
            self._failed = True
            raise CatalogError("Checkpoint cannot move backwards; reset before replay")
        self._catalog._execute(
            "INSERT INTO kafka_checkpoints VALUES (?,?,?) "
            "ON CONFLICT(topic,partition) DO UPDATE SET next_offset=excluded.next_offset",
            (checkpoint.topic, checkpoint.partition, checkpoint.next_offset),
        )
