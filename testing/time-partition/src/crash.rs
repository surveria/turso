use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use clap::ValueEnum;
use serde_json::json;
use turso_core::{PartitionTestHook, PartitionTestPoint};

use crate::db::{
    assert_physical_integrity, assert_physical_integrity_in, create_recorder_schema,
    partition_directory, query_i64, OpenDatabase, DAY,
};

const COMMIT_PATH_TEMPLATE: &str = "{date}/plugin-crash/data{range_suffix}.db";

fn commit_partition_root(database_path: &Path) -> PathBuf {
    database_path.with_extension("ranges")
}

fn open_commit_database(database_path: &Path) -> Result<OpenDatabase> {
    OpenDatabase::open_with_partition_paths(
        database_path,
        &commit_partition_root(database_path),
        COMMIT_PATH_TEMPLATE,
    )
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum ChildKind {
    Commit,
    Retire,
}

#[derive(Clone, Copy)]
struct CrashCase {
    point: &'static str,
    participant: Option<usize>,
    expected: ExpectedState,
}

#[derive(Clone, Copy)]
enum ExpectedState {
    BeforeCommit,
    AfterCommit,
    DayPresent,
    DayAbsent,
}

pub fn run(iterations: u32, work_root: &Path) -> Result<serde_json::Value> {
    let mut process_crashes = 0_u64;
    let commit_cases = commit_cases();
    let retirement_cases = retirement_cases();
    for _ in 0..iterations {
        for case in &commit_cases {
            run_commit_case(*case, work_root)
                .with_context(|| format!("commit crash case {}", case_label(*case)))?;
            process_crashes += 1;
        }
        for case in &retirement_cases {
            run_retirement_case(*case, work_root)
                .with_context(|| format!("retirement crash case {}", case_label(*case)))?;
            process_crashes += 1;
        }
    }
    Ok(json!({
        "iterations": iterations,
        "child_processes_killed": process_crashes,
        "group_commit_boundaries": commit_cases.len(),
        "retirement_boundaries": retirement_cases.len(),
        "commit_participants": 4,
        "note": "SIGKILL validates process-crash recovery, including configured nested partition paths; filesystem power-loss durability still requires the documented storage contract"
    }))
}

fn commit_cases() -> Vec<CrashCase> {
    let mut cases = vec![
        CrashCase {
            point: "participants-prepared",
            participant: None,
            expected: ExpectedState::BeforeCommit,
        },
        CrashCase {
            point: "participant-directories-synced",
            participant: None,
            expected: ExpectedState::BeforeCommit,
        },
        CrashCase {
            point: "manifest-written",
            participant: None,
            expected: ExpectedState::BeforeCommit,
        },
        CrashCase {
            point: "manifest-synced",
            participant: None,
            expected: ExpectedState::BeforeCommit,
        },
        CrashCase {
            point: "decision-published",
            participant: None,
            expected: ExpectedState::AfterCommit,
        },
        CrashCase {
            point: "decision-durable",
            participant: None,
            expected: ExpectedState::AfterCommit,
        },
    ];
    for participant in 0..4 {
        cases.push(CrashCase {
            point: "participant-finished",
            participant: Some(participant),
            expected: ExpectedState::AfterCommit,
        });
    }
    cases.extend([
        CrashCase {
            point: "manifest-cleared",
            participant: None,
            expected: ExpectedState::AfterCommit,
        },
        CrashCase {
            point: "manifest-clear-durable",
            participant: None,
            expected: ExpectedState::AfterCommit,
        },
    ]);
    cases
}

fn retirement_cases() -> Vec<CrashCase> {
    vec![
        CrashCase {
            point: "partition-hidden",
            participant: None,
            expected: ExpectedState::DayPresent,
        },
        CrashCase {
            point: "partition-renamed",
            participant: None,
            expected: ExpectedState::DayAbsent,
        },
        CrashCase {
            point: "partition-retirement-durable",
            participant: None,
            expected: ExpectedState::DayAbsent,
        },
        CrashCase {
            point: "partition-files-removed",
            participant: None,
            expected: ExpectedState::DayAbsent,
        },
        CrashCase {
            point: "partition-retirement-finished",
            participant: None,
            expected: ExpectedState::DayAbsent,
        },
    ]
}

fn run_commit_case(case: CrashCase, work_root: &Path) -> Result<()> {
    let directory = crate::db::create_work_directory(work_root, "crash-commit")?;
    let database_path = directory.path().join("commit.db");
    {
        let database = open_commit_database(&database_path)?;
        let connection = database.connect()?;
        create_recorder_schema(&connection, true)?;
    }

    kill_at_point(ChildKind::Commit, &database_path, case)?;
    let database = open_commit_database(&database_path)
        .with_context(|| format!("recover after crash at {}", case.point))?;
    let connection = database.connect()?;
    connection.execute("PRAGMA foreign_keys = ON")?;
    let analyses = query_i64(&connection, "SELECT count(*) FROM analyses")?;
    let audit = query_i64(&connection, "SELECT count(*) FROM audit")?;
    let revision = query_i64(
        &connection,
        "SELECT value FROM plugin_state WHERE key = 'revision'",
    )?;
    match case.expected {
        ExpectedState::BeforeCommit => ensure!(
            (analyses, audit, revision) == (0, 0, 0),
            "{} left partial state ({analyses}, {audit}, {revision})",
            case_label(case)
        ),
        ExpectedState::AfterCommit => ensure!(
            (analyses, audit, revision) == (3, 3, 3),
            "{} did not recover the full commit ({analyses}, {audit}, {revision})",
            case_label(case)
        ),
        _ => unreachable!(),
    }
    let manifest = PathBuf::from(format!("{}-partition-commit", database_path.display()));
    ensure!(
        !manifest.exists() || std::fs::metadata(&manifest)?.len() == 0,
        "recovery left a live commit manifest after {}",
        case_label(case)
    );
    drop(connection);
    drop(database);
    assert_physical_integrity_in(&database_path, &commit_partition_root(&database_path))?;
    Ok(())
}

fn run_retirement_case(case: CrashCase, work_root: &Path) -> Result<()> {
    let directory = crate::db::create_work_directory(work_root, "crash-retire")?;
    let database_path = directory.path().join("retire.db");
    {
        let database = OpenDatabase::open(&database_path)?;
        let connection = database.connect()?;
        connection.execute(
            "CREATE TABLE events(
                 id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, status TEXT NOT NULL
             ) PARTITION BY (ts);
             INSERT INTO events VALUES(1, 1, 'complete')",
        )?;
    }

    kill_at_point(ChildKind::Retire, &database_path, case)?;
    let database = OpenDatabase::open(&database_path)
        .with_context(|| format!("recover retirement after {}", case.point))?;
    let connection = database.connect()?;
    let count = query_i64(&connection, "SELECT count(*) FROM events")?;
    match case.expected {
        ExpectedState::DayPresent => ensure!(
            count == 1,
            "{} made a non-durable retirement visible after restart",
            case_label(case)
        ),
        ExpectedState::DayAbsent => ensure!(
            count == 0,
            "{} resurrected the retired day after restart",
            case_label(case)
        ),
        _ => unreachable!(),
    }
    let active = partition_directory(&database_path).join("1970-01-01.db");
    let retired = active.with_extension("db.retired");
    ensure!(
        !retired.exists(),
        "retirement cleanup left '{}'",
        retired.display()
    );
    drop(connection);
    drop(database);
    assert_physical_integrity(&database_path)?;
    Ok(())
}

fn kill_at_point(kind: ChildKind, database: &Path, case: CrashCase) -> Result<()> {
    let marker = database.with_extension(format!("{}.marker", case_label(case)));
    let mut command = Command::new(std::env::current_exe()?);
    command
        .arg("crash-child")
        .arg("--kind")
        .arg(match kind {
            ChildKind::Commit => "commit",
            ChildKind::Retire => "retire",
        })
        .arg("--database")
        .arg(database)
        .arg("--marker")
        .arg(&marker)
        .arg("--point")
        .arg(case.point)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    if let Some(participant) = case.participant {
        command.arg("--participant").arg(participant.to_string());
    }
    let mut child = command.spawn().context("spawn crash child")?;
    wait_for_marker(&mut child, &marker, Duration::from_secs(30))?;
    child.kill().context("SIGKILL crash child")?;
    let status = child.wait().context("wait for killed crash child")?;
    ensure!(
        !status.success(),
        "crash child unexpectedly exited successfully"
    );
    Ok(())
}

fn wait_for_marker(child: &mut Child, marker: &Path, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if marker.exists() {
            return Ok(());
        }
        if let Some(status) = child.try_wait()? {
            let stderr = child
                .stderr
                .take()
                .and_then(|stderr| std::io::read_to_string(stderr).ok())
                .unwrap_or_default();
            anyhow::bail!("crash child exited at {status} before marker: {stderr}");
        }
        ensure!(
            Instant::now() < deadline,
            "timed out waiting for crash marker"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn case_label(case: CrashCase) -> String {
    case.participant.map_or_else(
        || case.point.to_string(),
        |index| format!("{}-{index}", case.point),
    )
}

#[derive(Debug)]
struct BlockingHook {
    marker: PathBuf,
    point: String,
    participant: Option<usize>,
}

impl PartitionTestHook for BlockingHook {
    fn at_point(&self, point: PartitionTestPoint) -> turso_core::Result<()> {
        let participant = match point {
            PartitionTestPoint::ParticipantFinished { index } => Some(index),
            _ => None,
        };
        if point.name() != self.point || participant != self.participant {
            return Ok(());
        }
        std::fs::write(
            &self.marker,
            format!("pid={} point={point:?}\n", std::process::id()),
        )
        .map_err(|error| {
            LimboIoError::new(error.kind(), "write partition crash marker").into_limbo()
        })?;
        loop {
            std::thread::park_timeout(Duration::from_secs(1));
        }
    }
}

struct LimboIoError {
    kind: std::io::ErrorKind,
    operation: &'static str,
}

impl LimboIoError {
    fn new(kind: std::io::ErrorKind, operation: &'static str) -> Self {
        Self { kind, operation }
    }

    fn into_limbo(self) -> turso_core::LimboError {
        turso_core::LimboError::CompletionError(turso_core::CompletionError::IOError(
            self.kind,
            self.operation,
        ))
    }
}

pub fn run_child(
    kind: ChildKind,
    database_path: &Path,
    marker: &Path,
    point: &str,
    participant: Option<usize>,
) -> Result<()> {
    let database = match kind {
        ChildKind::Commit => open_commit_database(database_path)?,
        ChildKind::Retire => OpenDatabase::open(database_path)?,
    };
    database
        .database
        .set_partition_test_hook(Some(Arc::new(BlockingHook {
            marker: marker.to_path_buf(),
            point: point.to_string(),
            participant,
        })));
    let connection = database.connect()?;
    match kind {
        ChildKind::Commit => {
            connection.execute("PRAGMA foreign_keys = ON")?;
            connection.execute(format!(
                "BEGIN IMMEDIATE;
                 INSERT INTO analyses(id, ts, camera, external_id, status)
                 VALUES(101, 1, 'camera-a', 'crash-101', 'received');
                 INSERT INTO analyses(id, ts, camera, external_id, status)
                 VALUES(102, {}, 'camera-b', 'crash-102', 'received');
                 INSERT INTO analyses(id, ts, camera, external_id, status)
                 VALUES(103, {}, 'camera-c', 'crash-103', 'received');
                 UPDATE analyses
                 SET status = 'in_progress', attempt = 1
                 WHERE id BETWEEN 101 AND 103;
                 COMMIT",
                DAY + 1,
                DAY * 2 + 1
            ))?;
        }
        ChildKind::Retire => {
            ensure!(
                connection.time_partitions()?.len() == 1,
                "retirement child did not discover its daily file"
            );
            connection.delete_time_partition(1)?;
        }
    }
    anyhow::bail!("requested crash point '{point}' was not reached")
}
