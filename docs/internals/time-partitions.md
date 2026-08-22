# Native time-partitioned tables

Native time partitions keep one logical database interface while storing table
rows in ordinary SQLite database files grouped by exact half-open timestamp
ranges. Every partitioned table in the logical database shares the same file
for a given range. The default interval is one UTC day, but applications may
select any positive number of microseconds and change it while the database is
running.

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
partition column. Negative timestamps are supported. Legacy UTC-day files keep
readable names such as `<database>.partitions/2026-08-21.db`. Other intervals
encode their exact range, for example
`<database>.partitions/segment-0_900000000.db` for `[0, 900000000)`.

Configure an initial interval through the Rust builder, then change it through
the database or connection API:

```rust,ignore
const FIFTEEN_MINUTES: i64 = 15 * 60 * 1_000_000;
const HOUR: i64 = 60 * 60 * 1_000_000;

let db = turso::Builder::new_local("plugin.db")
    .time_partition_interval_micros(FIFTEEN_MINUTES)
    .build()
    .await?;
let connection = db.connect()?;
connection.set_time_partition_interval_micros(HOUR)?;
```

The physical path is configurable independently of the interval. The template
is relative to a configured root and may contain `{partition}`, `{date}`,
`{year}`, `{month}`, `{day}`, `{hour}`, `{minute}`, `{second}`,
`{range_start}`, `{range_end}`, `{range_suffix}`, `{timestamp}`, and the duration
fields below.

| Placeholder | Value |
|---|---|
| `{timestamp}` | Signed Unix timestamp in whole UTC seconds at the range start |
| `{range_duration}` | Compact exact duration such as `1d`, `2h`, `15m`, `30s`, `500ms`, or `7us` |
| `{range_duration_seconds}` | Integer number of seconds |
| `{range_duration_minutes}` | Integer number of minutes |
| `{range_duration_hours}` | Integer number of hours |
| `{range_duration_days}` | Integer number of days |

The compact duration is a stable, case-sensitive filename format rather than
ISO 8601. It matches `^[1-9][0-9]*(us|ms|s|m|h|d)$`; the renderer chooses the
largest unit that represents the range exactly. Numeric unit placeholders
contain no suffix, so a template can write
`{range_duration_minutes}m` when that form is preferred. A numeric placeholder
is rejected if the configured interval is not a whole number of that unit.
Discovery does not reconstruct a range from this human-readable text: the
durable sidecar remains the authority for the exact microsecond boundaries.

`{range_suffix}` is not a duration. It is empty for an exact UTC day and
contains both microsecond boundaries for every other range. Keeping this exact
identity preserves existing templates and prevents collisions. A template must
identify the exact range using `{partition}`, both boundary placeholders, a UTC
date plus `{range_suffix}`, or `{timestamp}` plus a duration. When the latter
pair supplies the identity, the interval must be a whole number of seconds.
For example, this mask is both readable and safe across interval changes:

```rust,ignore
let path_template =
    "{timestamp}/plugin-7/data-{range_duration}-{range_duration_minutes}m.db";
```

A 15-minute range beginning at Unix timestamp `1787410800` becomes
`1787410800/plugin-7/data-15m-15m.db`; a two-hour range with the same start uses
`data-2h-120m.db`, so the overlapping ranges remain distinct. The original
date-oriented form also remains available:

```rust,ignore
let plugin_id = validated_plugin_id();
let path_template = format!("{{date}}/{plugin_id}/data{{range_suffix}}.db");

let db = turso::Builder::new_local("plugin.db")
    .time_partition_paths("recorder-data", path_template)
    .time_partition_interval_micros(DAY_MICROS)
    .build()
    .await?;
```

For plugin `analytics-7`, daily files use paths such as
`recorder-data/2026-08-22/analytics-7/data.db`. If the interval changes to one
hour during that day, new rows use a non-colliding path such as
`data-segment-1787410800000000_1787414400000000.db`; the daily file remains
queryable. Treat application values embedded in the template as path
components and validate them before constructing the template. Absolute paths,
`.` and `..` components, unknown placeholders, and masks that can reuse a path
for different ranges are rejected.

The root and template are runtime configuration. Apply the same values on every
fresh open, before loading a time range. They cannot be changed on a live
`Database`; create a new `Database` instance to use another path layout. The
interval itself remains runtime-changeable.

## Bounded physical files

The Rust builder can expose each database and WAL as one logical file while
keeping every physical file below a configured limit:

```rust,ignore
let db = turso::Builder::new_local("plugin.db")
    .max_physical_file_size_bytes(2 * 1024 * 1024 * 1024)
    .time_partition_paths("recorder-data", path_template)
    .time_partition_interval_micros(DAY_MICROS)
    .build()
    .await?;
```

The limit must be at least 64 KiB and a multiple of 64 KiB. The first physical
chunk keeps the logical path; later chunks append `.001`, `.002`, and so on.
For example, one range may consist of `data.db`, `data.db.001`, and
`data.db.002`. WAL files use the same rule. SQL, transactions, encryption,
checkpointing, discovery, and retention continue to address the complete chunk
family as one database.

Use the same limit on every reopen after a file has rolled over. Removing a
middle chunk manually is corruption, just as removing bytes from the middle of
an ordinary SQLite file would be. Delete a time range through the retention API
or remove the whole logical database family while it is closed. Multiprocess
WAL and custom `DatabaseStorage` are not supported with a physical-file limit.
A group-commit manifest is atomically renamed and therefore must fit in one
physical chunk; if an unusually small limit and a transaction spanning many
time ranges exceed it, the transaction fails before publishing any commit.

Encryption is configured on the same builder before the first connection. Load
the key from recorder-managed secret storage rather than embedding it in source:

```rust,ignore
let db = turso::Builder::new_local("plugin.db")
    .experimental_encryption(true)
    .with_encryption(turso::EncryptionOpts {
        cipher: "aegis256".to_owned(),
        hexkey: load_plugin_database_key()?,
    })
    .time_partition_interval_micros(FIFTEEN_MINUTES)
    .build()
    .await?;
```

The interval is runtime configuration rather than database contents. Recorder
configuration must therefore apply the selected value on every open. A change
only controls newly routed writes. Existing files retain their exact ranges
and remain part of all logical queries; no rewrite or rename is performed. A
change can create overlapping historical and current ranges, including ranges
with the same start, and the catalog identifies them by the complete
`[start, end)` pair. Updating other columns without changing the timestamp keeps
the row in its existing range. Changing the timestamp routes the row using the
current interval and moves all of its physical index entries with it.

`SELECT`, `INSERT`, `UPDATE`, `DELETE`, indexes, triggers, foreign keys,
savepoints, `RETURNING`, and explicit transactions continue to operate on the
logical table. Updating the partition timestamp moves the row between physical
range files. Rowids and unique indexes are checked across every visible range,
not only inside the target file. Tables and indexes added later are reconciled
into all physical databases when they are next opened.
`Connection::cacheflush()` flushes the main pager and every partition pager
already opened by that connection.

## Transactions and recovery

A transaction may update the main database and several range files. Each WAL is
first synced without a commit marker. A database-level commit manifest is then
written to a temporary file, synced, atomically renamed into place, and followed
by a parent-directory sync. Only then are all participant WAL commit frames
published. Database open discards an incomplete temp file and replays a
surviving published manifest before ordinary WAL recovery. This gives one
durable commit decision across all files.

Physical range files contain an identity-and-range marker. A same-named SQLite
file without the marker, or with a marker for another logical database or
range, is rejected before its schema is changed.

## Retention

Rust callers can inspect `Connection::time_partitions()` and request retention
with `Connection::delete_time_partition(timestamp_micros)`. If interval changes
leave more than one range containing that timestamp, the timestamp form fails
as ambiguous and the caller must use
`Connection::delete_time_partition_range(range)`. The first request hides that
range from new transactions. It returns `Busy` while an older statement or
transaction still has the file pinned; retrying after that work finishes
renames and directory-syncs a tombstone, removes the database and WAL sidecars,
and completes catalog removal. A transaction that pinned the range before the
request is allowed to finish.

Removing a physical `.db` file externally is detected when the next partitioned
cursor refreshes the directory. Orphaned WAL/SHM files are removed, and a later
insert for that exact current range creates a clean database again.

## Current boundaries

Native time partitions currently require a file-backed WAL database on a Unix
host-filesystem IO backend with durable parent-directory sync; Windows, custom,
and in-memory VFS backends are rejected. Built-in AES-GCM and AEGIS page
encryption is supported and inherited by every physical database and WAL. The
cipher and key must be supplied when the logical database is opened. Database
page contents and WAL page payloads are encrypted and authenticated; file names,
range boundaries, file headers, and group-commit manifest metadata are not
secret. External page codecs remain unsupported. Time partitions also reject
MVCC, multiprocess WAL, `WITHOUT ROWID`, custom index methods, partitioned
tables outside `main`, and a transaction that also writes a persistent attached
database. `ALTER TABLE` on a partitioned table is rejected until a crash-safe
distributed schema migration is available. TEMP writes may share the
transaction because TEMP data is not durable.

`VACUUM`, `VACUUM INTO`, explicit WAL checkpoints, `PRAGMA integrity_check`,
and `PRAGMA quick_check` currently fail closed when the main schema contains a
partitioned table. Their ordinary single-file implementations cannot yet
rebuild, checkpoint, or verify every physical range database, and returning a
partial result would be unsafe. Partition WALs still use automatic passive
checkpoints.

The journal mode and encryption settings cannot be changed while a partitioned
table exists. Configure encryption while opening the logical database, before
creating partitioned tables. Drop all partitioned tables before converting an
existing plaintext database to encrypted storage or changing its cipher.

Coordination between logical readers and writers is process-local. Applications
must use one `Database` instance per logical database and must not open the same
files from another process. The current access gate favors correctness and may
serialize a partition writer with partition readers; recorder deployments
should measure this limit under their expected query load.

The range-file marker currently includes the canonical path of the main
database. Move or restore the main database and its partition directory only to
the same canonical path. A stable database identifier is required before
arbitrary relocation can be supported safely.

Without explicit path configuration, the partition root remains
`<database>.partitions` and the default `{partition}` template preserves the
legacy date or exact-range names. Commit recovery accepts only the configured
main WAL and range paths recalculated from the exact range identities in the
checksummed commit manifest, so an untrusted manifest cannot redirect recovery
writes to an unrelated file. Version-one manifests remain accepted only for the
strict legacy default layout. Paths matched by this database are reserved for
the partition engine; attempting to expose one of its files through SQL
`ATTACH` is rejected.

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
