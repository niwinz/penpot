---
title: 3.06. Backend Guide
desc: "Penpot Technical Guide: Backend basics - REPL setup, loading fixtures, database migrations, and clj-kondo linting to speed development workflows."
---

# Backend guide #

This guide collects some basic information on the backend application.

## REPL ##

_Note:_ When in development mode, the backend spins up a traditional nREPL socket on port 6064.
If you are experimenting locally, you can connect to it using your Clojure editor or
with `backend/scripts/nrepl`, which starts a [REPLy client](https://github.com/trptcolin/reply),
[see here][1] for more information.

[1]: /technical-guide/developer/devenv/#backend

In the devenv environment you can execute `backend/scripts/repl` to open a
Clojure interactive shell ([REPL](https://codewith.mu/en/tutorials/1.0/repl)) (this is not a socket-based
REPL, but a local, in-process console (over stdin/stdout) with some fancy line-editing and colors). Note
that the backend must be stopped before executing this script, otherwise it will fail with `Port already
in use: 9090`.

Once there, you can execute <code class="language-clojure">(restart)</code> to load and execute the backend
process, or to reload it after making changes to the source code.

Then you have access to all backend code. You can import and use any function
o read any global variable:

```clojure
(require '[app.some.namespace :as some])
(some/your-function arg1 arg2)
```

There is a specific namespace <code class="language-clojure">app.srepl</code> with some functions useful to be
executed from the repl and perform some tasks manually. Most of them accept
a <code class="language-clojure">system</code> parameter. There is a global variable with this name, that contains
the runtime information and configuration needed for the functions to run.

For example:

```clojure
(require '[app.srepl.main :as srepl])
(srepl/send-test-email! system "test@example.com")
```


## Fixtures ##

This is a development feature that allows populating the database with a
good amount of content (typically used to test the application or to run
performance tweaks on queries).

In order to load fixtures, enter the REPL environment with the <code class="language-clojure">backend/scripts/repl</code>
script, and then execute <code class="language-clojure">(app.cli.fixtures/run {:preset :small})</code>.

You also can execute this as a standalone script with:

```bash
clojure -Adev -X:fn-fixtures
```

_NOTE:_ This is an optional step because the application can start with an
empty database.

The above will create several users that can be used to login
into the application. All of them follow the pattern:

- Username: <code class="language-text">profileN@example.com</code>
- Password: <code class="language-text">123123</code>

Where <code class="language-text">N</code> is a number from 0 to 5 on the default fixture parameters.


## Durable jobs

`app.jobs/submit` inserts durable work into PostgreSQL. An internal runner calls `app.jobs/claim-next` only when it can start another job. A worker using `app.rpc.management.jobs` calls `claim-job` for the same operation. The backend sets which tenant, queue and job types the worker can claim. External workers do not connect to the database.

`scheduled_at` controls when a job becomes eligible. Waiting does not use an attempt or cause a job to expire. A producer can set `start_before` if the work becomes invalid after a known time. A running attempt has a lease, a time limit the worker renews as it makes progress. Only the current attempt can report progress or record a result. The management methods `report-job-progress`, `complete-job` and `fail-job` require the token returned by `claim-job`. `report-job-progress` can renew the lease without a progress payload. `complete-job` accepts an optional `resource-id` for a valid storage object in the `job-resource` bucket, owned by the job's profile and not marked for deletion. This checks access and availability, not which attempt produced the object.

The reconciler checks expired leases and deadlines independently of runner capacity. It can replay a lost attempt only if the producer declared the job safe to repeat. For example, if the worker cannot tell whether it sent an email, the system does not send it again automatically. An import or export that reports `:job-owner-busy` before consuming its input or publishing its result can reschedule without spending its retry budget. That does not allow replay if the attempt loses its lease.

Hierarchy purge and durable trash restore jobs commit their result with their business writes. If the attempt is no longer current, the transaction rolls back. `index-file-data-refs` and `file-fragments-gc` check the attempt in their write transaction with `app.jobs/protect-attempt`; the runner records their result separately. The retention period for a user job's result starts when the job becomes terminal, not when it enters the queue. If a PostgreSQL import terminates without consuming its upload, it releases that upload and its quota slot only when no active import still needs it.

`offload-file-data-history-scheduler` scans eligible history once a day when `enable-tiered-file-data-storage` is on. It runs on `:cron` and submits `offload-file-data-history` once per payload to `:maintenance`. The scan and submits share a transaction, so the runner cannot claim partial results. A failed or interrupted move leaves the payload eligible for a later pass; an active exclusive job blocks another submit for the same payload, not for the rest of the file.

The `:maintenance` queue also runs `purge-file-snapshot`, `purge-fragment`, `storage-gc-deleted`, `storage-gc-touched` and `storage-pending-gc`. Each worker process has one general slot and one slot that claims only these cleanup jobs. Ready cleanup jobs outrank history offload in the general slot. Priority does not interrupt an active job, and the two slots still share the database and storage pools. Hierarchy purge and trash restore stay on `:purge` and `:restore`. Because exclusive keys include the queue, follow the [maintenance queue handover](https://github.com/penpot/penpot/blob/develop/operations/2.21.0-unified.md#switch-to-the-maintenance-queue) when upgrading from an earlier PostgreSQL worker.

`offload-file-data-history` moves canonical snapshot and revision payloads for active files from PostgreSQL to object storage, at least one hour after `file_data.created_at`. It uploads without file locks and checks the current attempt, the exact payload row and its history owner before publishing the reference. Offload does not change retention, reference coverage or `file_change.changes`. Direct invocation by file alone runs one bounded batch; a failing payload does not roll back other attachments. The legacy `offload-file-data` job keeps its own contract.

During an upgrade from a version that delivers durable jobs through Valkey, the previous binary still serves its own queue. The new binary neither consumes those deliveries nor moves pending jobs to PostgreSQL. The previous dispatcher does not understand `delivery_mode` and can still change a PostgreSQL row during the overlap. Some jobs may be lost during the change. The old storage collector can also mark a newly attached output for deletion during this interval. `:jobs-gc` closes abandoned Valkey jobs without replay and keeps their history until retention expires. The upgrade runbook covers optional cleanup of verified Valkey import uploads after old workers stop; traffic does not wait for this cleanup. Valkey still serves unrelated paths such as Pub/Sub and `app.jobs/request`.

Use `penpot_jobs_claim_wait_ms` to measure time from eligibility to claim, and `penpot_jobs_reconciled_total` to distinguish lease recovery, missed deadlines and attempts with an unknown result. When inspecting backlog in SQL, filter by tenant and physical queue (`postgres/` followed by the logical queue name). Separate ready rows from future rows by `scheduled_at` and exclude expired `start_before` deadlines from ready counts.

## Migrations ##

The database migrations are located in two directories:

- <code class="language-text">src/app/migrations</code> (contains migration scripts in clojure)
- <code class="language-text">src/app/migrations/sql</code> (contains the pure SQL migrations)

The SQL migration naming consists in the following:

```bash
XXXX-<add|mod|del|drop|[...verb...]>-<table-name>-<any-additional-text>
```

Examples:

```bash
0025-del-generic-tokens-table
0026-mod-profile-table-add-is-active-field
```

**NOTE**: if table name has more than one word, we still use <code class="language-text">-</code> as a separator.

### Large tables

A migration runs inside a single transaction, so it cannot use `CONCURRENTLY`,
and a `CREATE INDEX` in a migration locks the table against writes until the
whole run commits.

Write the migration as plain, idempotent SQL: `ADD COLUMN IF NOT EXISTS`,
`CREATE INDEX IF NOT EXISTS`, and `DROP CONSTRAINT IF EXISTS` followed by
`ADD CONSTRAINT`. Do not encode shape checks as `pg_catalog` introspection.
They are easy to get wrong (forgetting `NOT condeferred` accepts an
`INITIALLY DEFERRED` foreign key, which moves the integrity check to commit) and
they duplicate what the runbook can verify by hand.

On a large table, build the column and the index out of band before deploying,
with `CREATE INDEX CONCURRENTLY` on its own (never inside a transaction block).
A partitioned table cannot take `CREATE INDEX CONCURRENTLY` on the parent: build
the index on each partition, create the parent index with
`CREATE INDEX ... ON ONLY`, and attach every partition with
`ALTER INDEX ... ATTACH PARTITION`. An interrupted concurrent build can leave the index `INVALID`: verify its state before dropping it and retrying. `CREATE INDEX IF NOT EXISTS` matches the name, not the definition. The runbook checks `pg_index.indisvalid`, the expected index definition, including the predicate on a partial index, and that each partition has an attached, valid index.

A validated foreign key is the other expensive DDL: `ADD FOREIGN KEY` runs as an
`ALTER TABLE`, so it takes `ACCESS EXCLUSIVE` on the referencing table and
`SHARE ROW EXCLUSIVE` on the referenced one, and it scans the whole referencing
table. `NOT VALID` on a partitioned table is only available since PostgreSQL 18.
A reference that a GC task resolves must be `DEFERRABLE INITIALLY IMMEDIATE`,
never `INITIALLY DEFERRED`: the immediate check fires inside the transaction
that catches the violation and retries; the deferred one fires at commit,
outside the catch.

The marker in `migrations` is what makes the runner skip a step. A standalone procedure normally records it after verifying the column, pending rows, index and constraints. A unified release runbook may pre-register a step before doing the work only if it can block every new backend, worker and migration runner until the full schema is verified. A pre-registered marker alone does not prove that the work ran.

A backfill that removes a key an old reader uses (for example a JSONB pointer
that the previous GC scans) must run with the old code stopped. Otherwise the
old reader loses the reference and can delete a live object, and the rows it
writes in the meantime miss the backfill.

`ADD COLUMN` takes a brief `ACCESS EXCLUSIVE` even when it changes nothing. A
migration accepts that lock; a deployment that cannot take it runs the runbook
and marks the step as applied.

If you need to have a global overview of the all schema of the database you can extract it
using postgresql:

```bash
# (in the devenv environment)
pg_dump -h postgres -s  > schema.sql
```

### File data migrations

`app.binfile.common/get-file` reads the stored payload and its applied migration IDs in the same PostgreSQL statement. This keeps the payload paired with the migration set that describes it, even when another reader commits a migration without changing the numeric version. If the read can persist a pending migration, it first locks the file row, then reads the payload and IDs again before deciding whether to write. Read-only requests can apply migrations in memory but do not persist them.

### File history kinds

`file_change.kind` is a required `smallint` with no default: `1` identifies a snapshot and `2` identifies a revision. Use `kind` to select, count or modify snapshots, not `label`. The label remains a display name or a lookup key when searching snapshots by name. Snapshot payloads use `file_data.type = 'snapshot'`; readers still accept legacy snapshot data in `file_change.data` when the canonical payload row is absent.

`restore-file-snapshot` records the restore time on the live file and its `main` payload. It does not change the snapshot's date or retention. List ordering and `get-file` use the new live-file date, including its contribution to the ETag. A check waiting for inactivity before running `file-fragments-gc` can defer to the new date.

`get-file-snapshots` returns an empty string for a snapshot whose stored label is `NULL`. This is only a list response: it does not change the stored value or make the snapshot searchable by an empty name. Rename and pin requests still require a non-empty name. When restoring an unnamed snapshot, the `file-restored` notification carries its creation time and omits the label, so the notice uses the date. Named user snapshots still supply their stored name; system snapshots still use the date.

Both snapshot quotas use the partial index `file_change__user_snapshots__idx` on `(file_id)`, with `kind = 1 AND created_by = 'user' AND deleted_at IS NULL`. The snapshot deadline belongs to `file_change`; snapshot payload rows carry no separate deadline. `file-snapshots-gc` admits expired snapshots. `purge-file-snapshot` deletes one snapshot and its matching payload and submits the `purge-file-snapshot` audit action in the same transaction, regardless of label. Whole-file purge does not produce this signal. `file-change` (cursor ID `5`) records pending fragment work for this action if the file has any unmarked fragments.

Migration `0160-ensure-file-change-kind-and-revision-uniqueness` preserves explicit kinds. It fills only `NULL` kinds: a label or inline `file_change.data` identifies a legacy snapshot, and the remaining untyped rows are revisions. It then requires `kind` and builds a unique index on `(file_id, kind, revn)`. It has no size guard. `0163-require-file-change-kind` switches the quota index to `kind`; it does not backfill rows. [Check the history and quota index before upgrading](https://github.com/penpot/penpot/blob/develop/operations/file-change-kind.md). Stop builds that omit `kind`; they cannot write after the upgrade. Drain readers that still classify rows by `label` before switching to the new quota index. For large instances, see the [unified 2.21.0 runbook](https://github.com/penpot/penpot/blob/develop/operations/2.21.0-unified.md). Retiring pointer maps does not undo this schema change.

### File fragment identity

Every persisted pointer must match `app.util.pointer-map/schema:metadata`. It requires a UUID `:file-id`, an instant `:created-at`, and either `:kind :page` with a UUID `:page-id` or `:kind :components` without `:page-id`. The backend does not infer a missing owner or accept incomplete metadata when decoding a pointer.

The file writer assigns each new fragment its identity from the destination file and its position in the payload. The `file_id` column records the owner and the row metadata records the kind and, for pages, the page ID. File and snapshot writes check the pointer against its position and check the row identity when present. Moving a fragment to object storage preserves the row metadata.

The snapshot writer stores inline data or reuses clean pointers to live fragments. It does not write fragment bodies. It rejects a modified pointer even if the database already has that ID, because reading the snapshot would return the stored fragment rather than the edit in memory. To reuse a fragment you just published, read a fresh pointer while still holding the file row lock.

`get-file-fragment` uses the row's identity to check share-link access. A link can read an older, unmarked fragment of a page it still allows, even after a save replaces that page's pointer. The file must be live, and the link cannot read a components fragment. If the row has neither identity key, the fragment must still be referenced by an allowed page in the current file. An older writer may copy identity into a pointer without saving it in the row; the backend does not infer row identity from the pointer or backfill it. Share-link requests receive the same 404 body for missing, marked and out-of-scope fragments and when invalid pointer metadata or an unsupported blob version prevents the fallback from checking scope. I/O errors still propagate. The success response fields, HTTP cache policy and retention stay the same.

`get-linked-library-fragment` is a separate authenticated route. It checks access to the live source file and the current dependency path within the source team. It serves only fragments belonging to the library and referenced by its current main payload; only a marked dependency can expose a marked fragment. The response uses `Cache-Control: no-store`.

Before upgrading, [verify retained blobs and pointers](/technical-guide/getting-started/docker/#check-stored-data-before-upgrading-to-a-backend-that-requires-blob-v4-or-v5) with a compatible tool. `app.srepl.pointer-map-maintenance/retire-pointer-maps` remains available as a rollback tool: it replaces valid pointers with their inline contents in the main data and snapshots of selected active files, and clears the pointer-map features. It skips files in trash and cannot repair unsupported pointers on this version. Its counts do not certify the upgrade.

## Linter ##

There are no watch process for the linter; you will need to execute it
manually. We use [clj-kondo][kondo] for linting purposes and the
repository already comes with base configuration.

[kondo]: https://github.com/clj-kondo/clj-kondo

You can run **clj-kondo** as-is (is included in the devenv image):

```bash
cd penpot/backend;
clj-kondo --lint src
```
