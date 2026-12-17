# Configuration

Copy `etc/esgf-example.toml` to `custom.toml` and fill in your site settings.
Keep credentials out of version control.

## Configuration files

Piddi loads packaged defaults, then `/etc/piddi/piddi.toml`, then local
`custom.toml`. Later values override earlier ones. `--config PATH` selects a
different local file. Relative paths start at the current working directory.

Ansible installs the checkout's `custom.toml` as `/etc/piddi/piddi.toml` and adds
production paths where omitted. Services run from `/var/lib/piddi`.

```bash
piddi config validate
piddi config explain --project cmip6
piddi config show --section consumer
```

Validation runs offline; it does not test connections. Inspection hides known
credentials. `explain` shows the resolved service, prefix, paths, and settings.

## Connections and projects

In the example file, set:

| Section | Required site settings |
| --- | --- |
| `[consumer]` | `topic` and `projects`. |
| `[kafka]` | Broker, a stable unique group ID, client ID, and credentials. |
| `[handles]` | Default profile name. |
| `[handles.profiles.<name>]` | Server URL, prefix, username, and password. |

Kafka defaults to `SASL_SSL` with `PLAIN` authentication. Quote dotted Kafka keys,
such as `"bootstrap.servers"`. Local Docker tests use `tests/config.toml`, which
selects `PLAINTEXT` and a mock Handle server.

Supported project names are `cmip6`, `cmip6plus`, `cmip7`, `cordex-cmip6`, and
`obs4mips`. The obs4MIPs plugin accepts the `obs4MIPs` collection, uses
`obs4mips:pid` for dataset PIDs and `obs4mips:tracking_id` for file PIDs, and
indexes the final `.v<digits>` item ID component as the dataset version. Missing
source PIDs use the shared deterministic UUID fallback. Source PID suffixes
are written under the configured Handle prefix, as for the other plugins.
Configure overrides under `[plugins.obs4mips]`; its STAC collection defaults to
`obs4MIPs`. Mapping and sync include it in `"all"`.

Catalogs created by the earlier catalog-only obs4MIPs placeholder used opaque
item IDs and version zero. Repair those derived indexes before using obs4MIPs
version history with `piddi admin repair --project obs4mips` (preview), then
`--apply` after stopping harvest and sync. No event replay is needed; see
[Repair catalog indexes](admin.md#repair-catalog-indexes).

`consumer.projects` selects mapping and sync projects; `"all"` selects all plugins with PID mapping.
Harvest stores every registered project it encounters. Unknown projects stop
harvest by default; `catalog.ignore_unknown_projects = true` archives and skips
them. Malformed events still stop harvest.

Projects inherit the default Handle profile. Set `handle = "profile-name"` or
`handle_prefix` under `[plugins.<project>]` to override it. Keep HTTPS verification
enabled. Changing a profile does not change PIDs already prepared by mapping.

`[stac].base_url` supplies the remote service used when harvest needs a missing
PATCH base. Override it under `[plugins.<project>.stac]` if needed. Map stays offline.

## PATCH compatibility rules

Harvest applies strict JSON Patch by default. Known event-stream differences can
be handled by explicitly enabling named compatibility rules:

```toml
[catalog]
patch_compatibility_rules = ["missing_asset_alternate", "empty_asset_alternate_reset"]
```

Rules apply to PATCH events across all projects and during dump recovery. They
run in configured order immediately before each operation; POST events are
unchanged. The `missing_asset_alternate` rule creates an empty `alternate` object
only for an `add` to `/assets/<existing-asset>/alternate/<replica>`. Missing assets,
existing `alternate` values (including `null`), and unrelated paths are not
repaired by that rule.

Use `empty_asset_alternate_reset` only when clearing alternates on an absent
asset can be treated as redundant. It matches only `replace` operations with
value `{}` at `/assets/<asset>/alternate`. If the asset is absent from an existing
assets object, the rule skips that operation and records a repair. It never
creates a file or restores missing file metadata. If the asset exists but lacks
`alternate`, the rule creates the field before replacement. Existing fields are
replaced normally. Each skipped reset or created field counts as one repair.
Unknown rule names are configuration errors. Use `[]` to restore strict mode.

The complete patch must still pass normal application and item validation.
Compatibility never fetches remote state. Catalog snapshots and checkpoints
commit together; a failure leaves both unchanged. After a successful commit,
warnings identify each rule, repaired path, and Kafka topic/partition/offset.
The original dump event is not modified. `piddi top` shows repair counts by rule
and project for retained monitoring runs; `top --json` exposes the counters.

To add another rule, implement and register a narrowly scoped preparation function
in `catalog/patches.py`, then test its matching conditions, non-matching cases,
operation order, and failed-patch rollback. Rules are built into Piddi rather than
arbitrary executable expressions loaded from configuration.

## Citation cache

```toml
[citations]
enabled = true
url = "https://cmip7-citations.ceda.ac.uk/api/citations/"
timeout = 30
```

Run `piddi citations update` to fetch all projects from the CEDA service and
upsert DOI-bearing records into the shared `piddi.db` in `catalog.directory`
(or `consumer.output_dir`). The deployed daily maintenance service runs this
command after storage maintenance, using its existing 02:00 UTC timer and up to
15 minutes of randomized delay. Set `citations.enabled = false` to disable updates.

The `citations` table uses the service's `id` as its text primary key. It stores
the DOI URL, project/activity/institution/source/experiment facets, optional
CORDEX `domain_id`, citation version, and publication timestamp. Citation versions
are separate from dataset publication versions; all DOI-bearing versions are kept.
Related papers in `cites` are not dataset DOIs and are excluded.

Each refresh compares the fetched values with the cache and reports new, changed,
unchanged, and missing records. `last_seen_at` tracks the latest sighting.
Records absent from the DOI-bearing response are retained
with `missing_since` set for review; reappearing records clear that flag.
Successful refresh counts and the source URL are recorded in `citation_refreshes`.

The complete response is fetched and validated before writing. Cache changes and
refresh history commit together; network, validation, or database failures leave
the previous cache intact and return a nonzero exit status. Overlapping refreshes
are rejected. After committing the cache, this command scans catalog IDs and
queues matching datasets for DOI refresh. It does not publish directly.
Mapping continues to work offline.

During `map` and the mapping phase of `sync`, dataset Handles receive a `DOI`
URL when the local cache contains a matching citation. Each project plugin
converts the item ID to an experiment-level citation dataset ID. The shared
lookup matches cached IDs of the form `<citation_dataset_id>_v<version>` and
selects the highest numeric citation version. The optional conversion hook is
named `citation_dataset_id` on the plugin specification.
CMIP7 IDs with the `MIP-DRS7` prefix are supported. For CORDEX, source means the
regional model, rather than the driving model. The same citation covers members,
variables, grids, and dataset publication versions. CMIP6 IDs use the same
matching rules if CMIP6 citations are present in the cache. Unsupported projects
and absent citations omit `DOI`.

Citation lookup uses the same database snapshot as mapping, including when
`map --catalog-dir` selects another directory. Empty caches and older databases
without the citation table require no network fallback. Retained citations marked
as missing remain usable until reviewed. Database read errors stop mapping through
the normal error path. `citations.enabled` controls refreshes only; existing
cached citations remain available to mapping when refreshes are disabled.

Only dataset Handles receive `DOI`; file and alias Handles are unchanged.
Prepared batches keep the DOI resolved during mapping, even if the cache changes
before publication.

After every successful cache refresh, a single scan reads catalog IDs and applies
the plugin conversion to match against the highest cached citation versions in
memory. It does not decompress STAC payloads or add a citation column to the
catalog. Progress logs report scan duration, scanned IDs, matches, and new refresh
requests. All cached citations are considered on every scan, including unchanged
ones, so the first run backfills existing datasets and interrupted scans can resume.

The small `citation_work` table stores one desired/applied DOI per matching catalog
item and an optional active work ID. Repeated scans do not duplicate requests.
After a project's pending and mapped work has finished, sync queues fresh catalog
snapshots in bounded batches. These map only the dataset Handle, preserving file
and alias Handles, Kafka checkpoints, and previous publication history. The
existing ordered outbox handles publication retries. A DOI is marked applied
only when its batch completes publication; normal publications also satisfy
matching requests. New source events retain their order after refresh snapshots.
Refresh work does not count as additional Kafka full/patch events.

The configured project selection, sync priorities, and enabled publication timer
still control publication. The citation command never enables sync. Undated
`map` can prepare refreshes without publishing; date-filtered mapping does not
activate new refresh requests. Mapping failures remain in the usual failure
reports; harvest corrected source metadata before retrying affected items.

Cache and scan commits are separate: if a scan fails, the new cache and already
queued requests are retained. The command reports this explicitly; rerun
`piddi citations update` to complete reconciliation. `citations.enabled = false`
skips both fetching and scanning, while already queued work remains available.

## Scheduled batches

```toml
[batch]
trigger_items = 100
max_wait_seconds = 600
max_items = 2000
publish_workers = 4
publish_retries = 3
```

Sync starts mapping when either event count or waiting time reaches its threshold.
Each batch contains at most `max_items` events; each event may produce many Handles.
Manual map starts immediately and defaults its total event limit to `max_items`.

Projects run sequentially. `plugins.<project>.priority` is a weight from 0 to 255
(default 100); higher weights give more chances at batch boundaries. Zero disables
sync for that project. Manual map/publish still work. The Ansible timer checks
again 20 seconds after each sync run finishes.

## Common options

| Setting | Default and purpose |
| --- | --- |
| `consumer.output_dir` | `outputs`; root for local runtime files. |
| `catalog.directory` | Defaults to the output directory; contains shared `piddi.db`. |
| `catalog.version_history` | `true`; link to the nearest older version in the local catalog for all projects. Disable per run with `map --no-version-history`. |
| `plugins.<project>.max_errors` | `1`; mapping stops at the first error. `-1` allows unlimited errors. Harvest remains fail-fast. |
| `plugins.<project>.max_parts` | Maximum dataset file links; `0` omits them, `-1` is unlimited. |
| `plugins.<project>.force_dataset_pid` | `false`; generate dataset PIDs from versioned item IDs, with aliases for differing source PIDs. |
| `logging.level` | `INFO`; progress summaries. |
| `logging.file` | `pid.log` locally; also creates `pid.error.log`. |
| `stats.enable_db` | `true`; enables live heartbeats and rates for `top`, and daily activity for `insights`. |
| `stats.sample_retention_days` | `30`; retention for daily counters and completed monitoring runs. `0` keeps history indefinitely. |
| `disk.warn_free_gib` / `disk.stop_free_gib` | `40` / `20`; warn or persistently stop on low space. |

## Retention

Maintenance compresses closed raw dumps and completed output by default.
Set `maintenance.deduplicate_dumps = true` to remove identical coordinate-bearing
Kafka events from closed raw dumps during daily maintenance. Today's UTC files,
legacy records without coordinates, and conflicting payloads are retained.
Automatic deletion is disabled:

- `batch.retention_days = 0` keeps published database work history.
- `maintenance.output_retention_days = 0` keeps completed batches and receipts.

Positive day values enable the corresponding cleanup. Pending and invalid work,
catalog records, and batch summaries are preserved. Kafka dumps are not deleted
by maintenance. Review planned changes with `piddi maintain --dry-run`.

For all settings, see the commented
[packaged defaults](https://github.com/ESGF/piddiplatsch/blob/main/src/piddiplatsch/config/default.toml).
