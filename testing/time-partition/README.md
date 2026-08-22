# Native time-partition readiness harness

This directory contains opt-in checks for recorder workloads that store one
logical database in a main file plus UTC-day files. It is deliberately not a
per-PR CI job: the normal integration tests stay fast, while this harness can
run for an hour or longer on the filesystem used by a recorder.

The harness is a workspace member so `cargo check --workspace` still compiles
it. It has no Rust `#[test]` entry points, so ordinary `cargo test` commands do
not start the long checks.

## What it checks

- `differential`: generates repeatable recorder operations and applies each one
  to two Turso databases. One uses ordinary single-file tables and one uses
  `PARTITION BY (ts)`. It compares error classes, full logical table contents
  after every operation, and rotating joins, aggregates, correlated subqueries,
  CTEs, windows, collations, expression indexes, BLOB and string functions.
  The generated writes include insert, update, timestamp moves, delete, upsert,
  replace, `RETURNING`, foreign keys, triggers, explicit transactions, nested
  savepoints, rollback, and constraint failures.
- `concurrency`: executes fixed schedules instead of depending on timing. It
  pauses a multi-day `SELECT` and an `UPDATE ... RETURNING` between rows while
  another connection retires a day. It also covers `DEFERRED`, `IMMEDIATE`, and
  `EXCLUSIVE` transactions, writer/readers, external unlink, and day recreation.
- `crash`: starts a child process, waits until an exact test-only engine boundary,
  sends `SIGKILL`, reopens the database, and checks the required before/after
  state. One transaction changes the main file and three daily files. The
  matrix covers prepared WALs, manifest write/sync/publish/directory sync, each
  participant finalization, manifest clear/sync, and all retirement phases.
- `faults`: injects storage-style errors at every recoverable pre-decision
  commit boundary and every retirement boundary, then reopens and validates the
  result.
- `soak`: runs concurrent recorder lifecycles with large BLOB placeholders,
  multi-stage analysis updates, triggers, foreign keys, savepoint rollbacks,
  retention, recreation, periodic reopen, complex queries, and physical
  SQLite `integrity_check` over the main and every daily file.

All commands print JSON. `--report PATH` also saves the same report, including
the seed, Git revision, whether the worktree was dirty when the run started,
elapsed time, counts, and a reproduction command.

## Commands

Run the short release-candidate gate (normally about one minute after build):

```bash
cargo run -p time-partition-readiness -- \
  --seed 6840356642700009510 \
  --report target/time-partition-dev.json \
  all --profile dev
```

Run the long host qualification profile:

```bash
cargo run -p time-partition-readiness -- \
  --seed 6840356642700009510 \
  --report target/time-partition-hour.json \
  all --profile hour
```

Run or reproduce one component:

```bash
cargo run -p time-partition-readiness -- --seed 42 differential --steps 5000
cargo run -p time-partition-readiness -- concurrency --iterations 250
cargo run -p time-partition-readiness -- crash --iterations 10
cargo run -p time-partition-readiness -- faults --iterations 25
cargo run -p time-partition-readiness -- --seed 42 soak \
  --duration 2h --workers 8 --active-days 90 --retention-days 30
```

Use several unrelated seeds. A failure report is intended to be copied into the
same command unchanged.

## Release evidence and acceptance criteria

For a recorder release candidate, preserve these artifacts for the exact Git
revision and target storage/filesystem:

1. The ordinary Turso test and lint gates pass.
2. `all --profile dev` passes on every supported build target.
3. `all --profile hour` passes on the recorder hardware and filesystem for at
   least three fixed, recorded seeds.
4. A separate soak of at least 24 hours passes before first production rollout,
   and again after changes to partition routing, WAL, checkpoint, filesystem I/O,
   transaction, trigger, foreign-key, or cursor code.
5. Every accepted report names the intended Git revision and has
   `"git_worktree_dirty": false`; evidence from uncommitted source is only a
   development result.
6. Every report has `"passed": true`, no worker panic, no exhausted Busy retry,
   no logical differential, and no failed physical integrity check.
7. The crash matrix reports every boundary. Do not accept a run that skipped a
   point because the child exited or timed out before its marker.
8. Retention and disk-full operational drills are also completed on the actual
   deployment image, including monitoring, free-space alarms, backup/restore,
   and recovery after the recorder service is killed.

Passing these checks is strong evidence for the behavior in scope; it is not a
mathematical proof and does not remove the deployment limits below.

## Scope and limits

- Native time partitions currently require a Unix host filesystem, WAL mode,
  and one `Database` instance in one process. The harness does not qualify
  multiprocess access, MVCC, encryption, custom index methods, or
  `WITHOUT ROWID` partitioned tables.
- `SIGKILL` proves process-crash recovery. It cannot emulate loss of volatile
  device caches. Power-loss durability still depends on the filesystem/device
  honoring file and directory `fsync`; qualify the real storage stack with a
  power-cut or block-device fault lab when that failure model matters.
- Logical `integrity_check`, online backup/restore, `VACUUM`, and explicit WAL
  checkpoint remain intentionally rejected for partitioned databases. The
  harness checks physical files separately; an operational backup procedure
  must be designed and validated before production use.
- External deletion is recognized and tested, but managed
  `delete_time_partition` is the safe retention API because it coordinates with
  active statements and transactions.
