# Inventory and repair historical file media ownership

Use this procedure to find and replace references to foreign or missing `file_media_object.id` values in saved designs and retained snapshots, including rows marked for deletion. It does not mutate redo, shared fragment rows, source media rows, or deletion deadlines. The tool is not a Penpot migration or a service. This procedure does not authorize a production run.

## Prepare the package and a rehearsal

1. Use the exact backend build serving each database. Rehearse inventory and repair on a writable, isolated copy with matching PostgreSQL schema, Storage bytes, and backend settings. The legacy adapter follows the `2.20.1-RC1` layout and uses labels to identify snapshots. The 2.21 adapter uses `file_change.kind`. Do not use a 2.21 JAR on a 2.20 database or run during a mixed-version deployment. Rehearse the normal upgrade from a repaired 2.20 copy and repeat the inventory after migration.
2. Verify that a recoverable backup covers PostgreSQL and Storage. Use a restricted operator account and keep the table and output private: the operation uses exact references regardless of team membership. Protect the temporary blank PNG with an active `file_media_object.media_id` reference throughout the operation. Confirm that PostgreSQL and Storage are both the intended instances, the PNG is visually blank, and it lives in `file-media-object`. The tool checks the PNG's type and dimensions, not its appearance.
3. For 2.20, leave `file-gc` paused and verify its submissions and executions are still drained. `disable-file-gc-scheduler` alone does not cancel already admitted jobs or manual calls. Independently coordinate purgers and relevant Storage collectors, especially `storage-gc-touched`; do not assume the file scheduler flag pauses Storage. For 2.21, also coordinate historical reference indexing and media marking before changing certified history. Verify that paused operations have actually drained; re-enable only the jobs approved for the target rollout after verification. Do not change deletion deadlines.
4. Before the first write pilot, drain concurrent writers for the pilot targets and choose a small UUID range. Inspect PostgreSQL query plans and measure projected reads, Storage I/O, application latency, lock waits, and connections. Start at one worker. Do not run alongside a migration or a data-copy process that uses history modification timestamps as watermarks.

From the implementation checkout, make an operational bundle outside the checkout. The JAR already contains the backend and dependencies; the bundle contains only the maintenance sources and the one shared image traversal missing from the old JAR:

```sh
mkdir -p "$BUNDLE/maintenance" "$BUNDLE/app/common/files"
cp -R backend/dev/maintenance/file_media "$BUNDLE/maintenance/"
cp common/src/app/common/files/media_refs.cljc "$BUNDLE/app/common/files/"
```

Use the same JVM options as the deployed backend where required for its libraries. Define these shell functions with absolute paths for `JAR` and `BUNDLE`:

```sh
inventory() { java -cp "$JAR:$BUNDLE" clojure.main -m maintenance.file-media.inventory "$@"; }
repair()    { java -cp "$JAR:$BUNDLE" clojure.main -m maintenance.file-media.repair "$@"; }
```

From `backend/` in the implementation checkout, the local development equivalents are `clojure -M:dev -m maintenance.file-media.inventory` and `clojure -M:dev -m maintenance.file-media.repair`. To use Clojure CLI with the old runtime, obtain the matching 2.20 checkout's classpath (`clojure -Spath` from its `backend/`) and append `:$BUNDLE` with `clojure -Scp "$LEGACY_CP:$BUNDLE" -M -m maintenance.file-media.inventory` (or `maintenance.file-media.repair`). Do not add the implementation checkout's backend sources to the old classpath.

Use the deployed `PENPOT_DATABASE_*` and Storage settings via the protected environment. Do not pass credentials on the command line. Obtain `TARGET` from the intended PostgreSQL instance and `VERSION` from the verified backend artifact (the embedded `version.txt`, using its parsed version string). `RUN` is a new UUID and `BLANK` is the approved placeholder's Storage UUID.

```sql
SELECT current_database() || '@' || COALESCE(host(inet_server_addr()), 'local')
       || ':' || current_setting('port') AS target,
       pg_is_in_recovery() AS standby;
```

## Inventory and inspect

The first inventory with `--init` explicitly creates the table and its index in `penpot_ops`. Use an operator-owned schema with no public grants; after setup, use a role with only the access required for each phase. Inventory writes only the operational table, so it cannot publish findings on a read-only replica. It checkpoints each bounded page and does not hold one transaction for the whole scan.

```sh
inventory --init --expect-target "$TARGET" --expect-version "$VERSION" --run-id "$RUN" \
  --lower-file-id "$LOWER" --upper-file-id "$UPPER" --page-size 8
```

Omit both UUID bounds for a full scan. Resume with the same `RUN`, bounds and `--max-payload-mib` (128 by default); `--page-size` may change. A failed read is not a clean target and is not classified as a missing media row. Review failures separately. Inspect the run and render results with SQL (bind `:run_id` in the SQL client):

```sql
SELECT type, status, count(*)
FROM penpot_ops.file_media_repair_work
WHERE run_id = CAST(:run_id AS uuid)
GROUP BY type, status ORDER BY type, status;

SELECT type, file_id, id, foreign_media_ids, missing_media_ids, last_error_code, attempts, result
FROM penpot_ops.file_media_repair_work
WHERE run_id = CAST(:run_id AS uuid) AND type IN ('file', 'snapshot')
ORDER BY type, file_id, id;
```

The `run` row records the range, layout, scan bound, cursor, and phase. `ready` means the scan ran to the end of its range, not that every read succeeded. A scan is not one consistent snapshot of the whole database: a concurrent change can appear or be missed between pages.

## Pilot, resume, and verify

Without `--apply`, `repair` reports counts only. With `--apply`, it verifies the pinned blank PNG before claiming work. Each job that needs the substitute locks and checks an active pin and the live Storage object again before attaching it. The blank ID and the inventory's payload budget are fixed for the run. Inspect the state and run one approved job first:

```sh
repair --expect-target "$TARGET" --expect-version "$VERSION" --run-id "$RUN"
repair --expect-target "$TARGET" --expect-version "$VERSION" --run-id "$RUN" \
  --apply --blank-storage-id "$BLANK" --type snapshot --file-id "$FILE" --id "$SNAPSHOT"
```

Select a single `file` with `--type file --file-id "$FILE" --id "$FILE"`. Give only `--type file` or `--type snapshot` for that class, or omit selection flags for the whole run. The following starts a batch with one worker; resume with the same arguments. Increase `--concurrency` only after the pilot, keeping within the approved pool, I/O and latency budget. The tool opens a pool of `N + 2` connections at most, with `N` between 1 and 16.

```sh
repair --expect-target "$TARGET" --expect-version "$VERSION" --run-id "$RUN" \
  --apply --blank-storage-id "$BLANK" --concurrency 1
```

Each claimed row commits with its repair. A stopped process releases its uncommitted claims; a rerun checks all current references in the selected target instead of trusting old findings. Approve the target with that scope in mind: the repair may resolve an exact foreign ID that was not present when the inventory ran. A purged target is `skipped` and is never recreated. If a source exists but its original bytes cannot be verified, the job is `failed` and no data change is published. SQL lock and serialization conflicts become eligible on a later invocation after a short delay. To retry a permanent failure or a failed inventory read after resolving its cause, add `--retry-failed`. The tool never claims `done` or `skipped` again in the same run. Exit status `1` means command or environment failure; `2` means inventory had read failures or repair still has pending/failed work. An empty claim is not proof of completion, since another worker may hold the next row.

The file's `revn` and `vern` change only when its `main` is repaired. If an older file only records its applied migrations as a numeric version, the writer records the equivalent migration IDs without applying pending migrations. Editors with the old version must reload. The old preview may not match the new revision until regenerated. Snapshot jobs keep the snapshot metadata and leave `main` unchanged. A failed transaction cannot leave attached media rows or a partial design; an offloaded payload uploaded before rollback can leave an unreferenced `touched` object for normal Storage cleanup.

`UNLOGGED` keeps state across a normal restart of the tool, not across an unclean PostgreSQL shutdown or a failover; standby servers do not receive the table contents. If the run row disappears, the tool stops. Start a new inventory. Losing the queue does not undo product repairs: their survival follows the ordinary PostgreSQL durability and replication settings. The new inventory does not enqueue targets that are still healthy. Do not recreate only the run row or truncate the table to clear errors.

Verify both `main` and snapshot results with a new inventory. Run most repairs on 2.20 before the 2.21 deployment. Run a new inventory and repair only remaining findings after 2.21 is stable, not in the deployment window. Scan all ranges again unless another verified inventory can detect unavailable media rows even when the consuming design has not changed. Do not report full coverage while any targets are unreadable.
