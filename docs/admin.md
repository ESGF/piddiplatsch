# Admin

Check progress, read logs, and control the deployed services.
Commands below use the default installation paths.

## Progress

Open a root shell with `sudo -i`, or use an existing root login:

```console
sudo -i
piddi top
```

`piddi top` works from any directory and loads the installed configuration.
The full command path is `/usr/local/sbin/piddi`. Ctrl+C closes the display
without stopping the services. Use `piddi top --once` for a single snapshot.

The citation summary distinguishes **cached DOI records** from **matched datasets**:
one citation can cover many catalog datasets. Matched datasets are the items
tracked in `citation_work`, including ordinary publications with a cached DOI.
It also shows datasets awaiting an update and those up to date. A dataset is up
to date when its recorded published DOI matches the requested DOI and it has no
active refresh work. Live counts are sampled in the background about once a
minute; `--once` reads current counts. `--project NAME` filters the summary, and
`--json` exposes it under `citations`. Older databases show unavailable counts
without being upgraded by monitoring.

Successful dataset mapping with a DOI writes an INFO message to the normal log:

```text
[map] Mapped DOI | project=cmip7 | dataset_id=MIP-DRS7.CMIP7.…v20261209 | doi=https://doi.org/…
```

The dataset ID includes its version. This reports mapping; publication may still
be pending. Datasets without a DOI and failed mappings do not produce this line.

| Status | Meaning |
| --- | --- |
| Harvest heartbeat updating | Harvest is running, including when Kafka is idle. |
| `idle` | No pending work. |
| `waiting` | Waiting for the batch count or time threshold. |
| `ready` | Work is eligible for the next batch. |
| `queued` | Mapped Handles are waiting to publish. |
| `preparing`, `mapping`, `sealing`, `verifying`, `publishing`, `finalizing` | A batch is being processed. |
| `sampling` | Counts are loading. |
| `disabled` | Automatic processing is disabled for the project. |
| `stale` | The heartbeat has stopped updating. Check the logs. |

Batches start at 100 pending events or after 10 minutes by default. Projects
may wait while another batch finishes. Pending work can grow during catch-up.

**Errors** includes earlier failures; increases indicate new errors. Check log
timestamps to match them to the current run. Rates and completion times are estimates.
Rejected harvest events count alongside mapping/publication errors. A failed
harvest shows `Harvest: failed` with its saved error summary until a newer
harvest run supersedes it; completed mapping or publication does not hide it.

Disk warnings start below **40 GiB** free; processing stops below **20 GiB** by
default. See [Recovery](recovery.md#disk-safety-stop) for resuming after a disk stop.

## History

Show daily processing activity per project for the last 30 UTC calendar days,
including today:

```console
piddi insights
piddi insights --days 7 --project cmip7
piddi insights --days 90 --summary
piddi insights --json
```

`--summary` shows totals per project instead of daily rows. JSON includes both.
Use `--db /path/to/piddi.db` to inspect another database. The command reads the
database without starting Kafka or contacting the Handle service.

Events counts messages observed by harvest; Mapped counts successful mapping
results. Prepared handles includes aliases, and Published handles counts successful
Handle writes. Errors counts failed processing/publication attempts, so retries
can contribute more than one error. These are monitoring counters, including
replays and explicit file publications, rather than unique datasets or Handles.
Each processing phase contributes only its own counters.

Daily counters require `stats.enable_db = true` and are recorded with each
heartbeat, using its UTC day. Activity between heartbeats around midnight is
assigned to the later day. Detailed rate samples still cover only the last hour.
Daily counters and completed run history follow `stats.sample_retention_days`
(default 30; 0 keeps history indefinitely); increase retention before collecting
longer histories. A larger `--days` window cannot recover deleted history.
Missing days may indicate inactivity or unavailable monitoring data. Older runs
without daily counters appear on their last heartbeat day with a warning;
their original daily split cannot be reconstructed.

## Logs

Show the latest errors:

```console
tail -n 100 /var/log/piddi/piddi.error.log
```

Follow progress live (Ctrl+C to exit):

```console
tail -f /var/log/piddi/piddi.log
```

Logs show connection and authentication failures, rejected records, publication
errors, and disk warnings. For system messages from today:

```console
journalctl -u piddi.service -u piddi-sync.service --since today --no-pager
```

## Services

From the root shell, go to the install folder:

```console
cd /opt/piddiplatsch
```

| Command | Action |
| --- | --- |
| `make status` | Show service and timer states. |
| `make start` | Start services and timers. |
| `make stop` | Stop services and timers. |
| `make restart` | Stop and start services and timers. |

Harvest runs continuously; the sync timer schedules mapping and publication.
The sync service is normally inactive between runs.
Start and restart also trigger sync, which can publish Handles.

## Repair catalog indexes

Use `repair` after a plugin's dataset/version indexing rules change, including
upgrading obs4MIPs from the catalog-only placeholder. It works for any registered
project and derives the index from retained STAC item IDs using that plugin's
current rules.

```console
piddi admin repair --project obs4mips
```

The preview reports catalog items checked and indexes needing repair. To apply,
stop processing from the installation directory:

```console
cd /opt/piddiplatsch
make stop
piddi admin repair --project obs4mips --apply
make start
```

Only the selected project's catalog index metadata changes. STAC items, event
snapshots, work states, Kafka checkpoints, summaries, prepared/published output,
and publication acknowledgements remain intact. The repair scans that project's
catalog, writes only changed rows, and commits atomically. Invalid items abort
the operation without partial index changes. Repeating it is safe.

`reset` requeues retained work and archives its output so it can be mapped again.
It does not repair catalog indexes. If both are needed, repair first, then reset
while services remain stopped. For obs4MIPs events already pending, repair is
enough; normal sync maps them after restart. Starting services can publish Handles.

## Switch CMIP7 to the production PID service

With complete CMIP7 work history retained, run as root (default paths):

```bash
cd /opt/piddiplatsch
make stop
# Optional backup:
# tar -czf "/root/piddi-backup-$(date +%Y%m%dT%H%M%S).tar.gz" \
#     /etc/piddi /var/lib/piddi custom.toml

# Preview, then reset CMIP7.
piddi admin reset --project cmip7
piddi admin reset --project cmip7 --apply

# Set the production Handle server, credentials, and prefix.
vim custom.toml

piddi config explain --project cmip7
# Optional: map and inspect a sample.
# piddi map --project cmip7 --limit 1
# less /var/lib/piddi/batches/cmip7/ready/*/handles.jsonl

# Deploy the changes and restart.
make play
make restart
```

The final commands can publish immediately. For custom data paths, adjust the
backup and sample inspection paths; see [Backups](deployment-reference.md#backups).

Reset keeps the dumps and database, preserving STAC records and Kafka checkpoints;
no Kafka replay is needed.
It remaps retained work and does not delete Handles from the old service.
If needed, stop the services and repeat the reset.
