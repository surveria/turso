# Native daily table partitions

Native time partitions keep one logical database interface while storing table
rows in ordinary SQLite database files grouped by UTC day. Every partitioned
table in the logical database shares the same file for a given day.

```sql
CREATE TABLE events (
    id INTEGER PRIMARY KEY,
    ts INTEGER NOT NULL,
    status TEXT NOT NULL,
    result BLOB
) PARTITION BY (ts);
```

The partition column is an integer Unix timestamp in microseconds. It must have
INTEGER affinity and be `NOT NULL`; an `INTEGER PRIMARY KEY` may itself be the
partition column. Negative timestamps use days before the Unix epoch. Files use
UTC names such as `<database>.partitions/2026-08-21.db`.

`SELECT`, `INSERT`, `UPDATE`, `DELETE`, indexes, triggers, foreign keys,
savepoints, `RETURNING`, and explicit transactions continue to operate on the
logical table. Updating the partition timestamp moves the row between daily
files. Rowids and unique indexes are checked across every visible day, not only
inside the target file. Tables and indexes added later are reconciled into all
daily databases when they are next opened. `Connection::cacheflush()` flushes
the main pager and every daily pager already opened by that connection.

## Transactions and recovery

A transaction may update the main database and several daily files. Each WAL is
first synced without a commit marker. A database-level commit manifest is then
written to a temporary file, synced, atomically renamed into place, and followed
by a parent-directory sync. Only then are all participant WAL commit frames
published. Database open discards an incomplete temp file and replays a
surviving published manifest before ordinary WAL recovery. This gives one
durable commit decision across all files.

Daily database files contain an identity-and-range marker. A same-named SQLite
file without the marker, or with a marker for another logical database or day,
is rejected before its schema is changed.

## Retention

Rust callers can inspect `Connection::time_partitions()` and request retention
with `Connection::delete_time_partition(timestamp_micros)`. The first request
hides that day from new transactions. It returns `Busy` while an older statement
or transaction still has the file pinned; retrying after that work finishes
renames and directory-syncs a tombstone, removes the database and WAL sidecars,
and completes catalog removal. A transaction that pinned the day before the
request is allowed to finish.

Removing a daily `.db` file externally is detected when the next partitioned
cursor refreshes the directory. Orphaned WAL/SHM files are removed, and a later
insert for that day creates a clean database again.

## Current boundaries

Native time partitions currently require a file-backed, unencrypted WAL
database on a Unix host-filesystem IO backend with durable parent-directory
sync; Windows, custom, and in-memory VFS backends are rejected. They reject
MVCC, multiprocess WAL,
`WITHOUT ROWID`, custom index methods, partitioned tables outside `main`, and a
transaction that also writes a persistent attached database. `ALTER TABLE` on
a partitioned table is rejected until a crash-safe distributed schema migration
is available. TEMP writes may share the transaction because TEMP data is not
durable.

`VACUUM`, `VACUUM INTO`, explicit WAL checkpoints, `PRAGMA integrity_check`,
and `PRAGMA quick_check` currently fail closed when the main schema contains a
partitioned table. Their ordinary single-file implementations cannot yet
rebuild, checkpoint, or verify every daily database, and returning a partial
result would be unsafe. Daily WALs still use automatic passive checkpoints.

The journal mode cannot be changed and encryption cannot be enabled while a
partitioned table exists. Drop all partitioned tables before changing either
storage mode.

Coordination between logical readers and writers is process-local. Applications
must use one `Database` instance per logical database and must not open the same
files from another process. The current access gate favors correctness and may
serialize a partition writer with partition readers; recorder deployments
should measure this limit under their expected query load.

The daily-file marker currently includes the canonical path of the main
database. Move or restore the main database and its partition directory only to
the same canonical path. A stable database identifier is required before
arbitrary relocation can be supported safely.

The partition directory is currently fixed at `<database>.partitions`. Commit
recovery accepts only the explicitly configured main WAL and date-named WALs in
that directory, so an untrusted manifest cannot redirect recovery writes to an
unrelated file. The entire directory is reserved for the partition engine;
attempting to expose one of its files through SQL `ATTACH` is rejected.

## Production-readiness checks

The opt-in harness in
[`testing/time-partition`](../../testing/time-partition/README.md) adds
deterministic single-file differential checks, exact cursor/retention schedules,
group-commit and retirement `SIGKILL` matrices, injected failures, and
configurable recorder soaks. Its campaign supervisor runs several seeds in a
detached, resumable worker and publishes heartbeat, free-space, per-attempt, and
final evidence. It is kept out of the per-PR test path because the qualification
profile is intentionally long. Run it against the exact release revision and
recorder filesystem; its README defines commands, monitoring, acceptance
criteria, and the failure models it does not cover.
