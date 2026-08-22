# Native time-partition readiness harness

This directory contains opt-in checks for recorder workloads that store one
logical database in a main file plus physical time-range files. It is
deliberately not a per-PR CI job: the normal integration tests stay fast, while
this harness can run for an hour or longer on the filesystem used by a recorder.

The harness is a workspace member so `cargo check --workspace` still compiles
it. Its Rust unit tests cover only the quick progress and campaign control
code; ordinary `cargo test` commands never start a workload profile.

## What it checks

- `differential`: generates repeatable recorder operations and applies each one
  to two Turso databases. One uses ordinary single-file tables and one uses
  `PARTITION BY (ts)`. It compares error classes, full logical table contents
  after every operation, and rotating joins, aggregates, correlated subqueries,
  CTEs, windows, collations, expression indexes, BLOB and string functions.
  During the run it rotates the write interval through one day, one hour,
  15 minutes, and one minute without rewriting old files.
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
the canonical workload root and filesystem device, elapsed time, counts, and a
reproduction command. `--progress PATH` publishes an atomic heartbeat every
five seconds with the current check, elapsed time, PID, and completed checks.

`--work-root PATH` controls where temporary workload databases are created.
Omitting it uses the system temporary directory and is suitable only for local
development. Qualification evidence must name a path on the recorder storage
stack being tested.

## Commands

Run the short release-candidate gate (normally about one minute after build):

```bash
cargo run -p time-partition-readiness -- \
  --seed 6840356642700009510 \
  --work-root /mnt/recorder-readiness \
  --report target/time-partition-dev.json \
  --progress target/time-partition-dev-progress.json \
  all --profile dev
```

Run the long host qualification profile:

```bash
cargo run -p time-partition-readiness -- \
  --seed 6840356642700009510 \
  --work-root /mnt/recorder-readiness \
  --report target/time-partition-hour.json \
  --progress target/time-partition-hour-progress.json \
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

The soak configures the engine's native five-second busy timeout on every writer.
Plain `Busy` never enters an application-level retry loop. Snapshot-invalidating
conflicts, which cannot continue inside the same transaction, get at most eight
whole-transaction restarts with a 1–100 ms sleep backoff. Reports include
`busy_errors`, `transaction_retries`, average and maximum operation latency, and
the count of operations slower than 10 ms.

## Write-contention diagnostics

`write_contention` runs the recorder's `BEGIN IMMEDIATE` transaction without
retention or catalog maintenance. This isolates ordinary WAL writer contention
from time-partition lifecycle work and emits Busy kinds, retry and latency
distributions, per-worker completion times, CPU use, and context switches.

```bash
# Model the soak workload's immediate yield-and-retry behavior.
cargo run -p time-partition-readiness --bin write_contention -- \
  workload --layout single-file --retry yield --workers 8

# Identical SQL routed to daily files.
cargo run -p time-partition-readiness --bin write_contention -- \
  workload --layout partitioned --retry yield --workers 8

# Deterministically hold the writer lock and inspect the built-in busy timeout.
cargo run -p time-partition-readiness --bin write_contention -- \
  hold --retry busy-timeout --hold-ms 200 --busy-timeout-ms 1000
```

Use `--retry backoff` to compare the spin loop with bounded application-level
sleep, and `--retry custom-handler` to count invocations of Turso's custom busy
handler. `--cold-partitions` includes daily-file creation in the contended part
of the workload; by default all active days are materialized before workers are
released.

## Long-running campaigns

A campaign runs several fixed seeds sequentially in a detached worker. It
refuses a dirty worktree by default, holds an OS lock against duplicate workers,
checks that the Git revision remains unchanged, updates `campaign.json` every
five seconds, records free space, and stops before crossing `--min-free-gib`.
Every attempt has its own report, progress snapshot, stdout, and stderr, so a
failed or interrupted seed never overwrites earlier evidence.

Build once, then start the three-seed hour qualification:

```bash
cargo build -p time-partition-readiness
target/debug/time-partition-readiness \
  --work-root /mnt/recorder-readiness \
  campaign start \
  --profile hour \
  --seeds 6840356642700009510,42,16045690984503098046 \
  --output-dir testing/time-partition/runs/hour-candidate \
  --min-free-gib 20
```

Read one concise status snapshot or follow JSON Lines until completion:

```bash
target/debug/time-partition-readiness campaign status \
  --output-dir testing/time-partition/runs/hour-candidate

target/debug/time-partition-readiness campaign status \
  --output-dir testing/time-partition/runs/hour-candidate \
  --watch 30s
```

Cancellation is cooperative: the monitor writes a request, and the worker
terminates the exact process group it owns before marking the attempt cancelled.

```bash
target/debug/time-partition-readiness campaign stop \
  --output-dir testing/time-partition/runs/hour-candidate
```

Restart the same command with `--resume` after a failed, cancelled, or
interrupted worker. Successful seeds are preserved and skipped. Resume is
rejected if the revision, seed list, profile, workload root, or free-space
threshold differs. `--allow-dirty` exists for development checks only; its
reports do not satisfy the release criteria below.

## Release evidence and acceptance criteria

For a recorder release candidate, preserve these artifacts for the exact Git
revision and target storage/filesystem:

1. The ordinary Turso test and lint gates pass.
2. `all --profile dev` passes on every supported build target.
3. `all --profile hour` passes on the recorder hardware and filesystem for at
   least three fixed, recorded seeds. Prefer `campaign start` so the placement,
   heartbeat, free-space history, and per-attempt evidence are retained.
4. A separate soak of at least 24 hours passes before first production rollout,
   and again after changes to partition routing, WAL, checkpoint, filesystem I/O,
   transaction, trigger, foreign-key, or cursor code.
5. Every accepted report names the intended Git revision and has
   `"git_worktree_dirty": false`, and its `work_root` resolves to the intended
   recorder filesystem; evidence from uncommitted source or `/tmp` is only a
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
  and one `Database` instance in one process. Built-in page encryption is
  supported by the engine and covered by focused integration tests, but this
  long-running harness still uses plaintext files so stock SQLite can perform
  its independent physical integrity checks. The harness does not qualify
  multiprocess access, MVCC, custom index methods, or `WITHOUT ROWID`
  partitioned tables.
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
