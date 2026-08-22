use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{ensure, Result};
use serde_json::json;
use turso_core::{CompletionError, LimboError, PartitionTestHook, PartitionTestPoint};

use crate::db::{assert_physical_integrity, create_recorder_schema, query_i64, OpenDatabase, DAY};

pub fn run(iterations: u32, work_root: &Path) -> Result<serde_json::Value> {
    let commit_points = [
        PartitionTestPoint::ParticipantsPrepared,
        PartitionTestPoint::ParticipantDirectoriesSynced,
        PartitionTestPoint::ManifestWritten,
        PartitionTestPoint::ManifestSynced,
    ];
    let retirement_points = [
        (PartitionTestPoint::PartitionHidden, true),
        (PartitionTestPoint::PartitionRenamed, false),
        (PartitionTestPoint::PartitionRetirementDurable, false),
        (PartitionTestPoint::PartitionFilesRemoved, false),
        (PartitionTestPoint::PartitionRetirementFinished, false),
    ];
    let mut injected = 0_u64;
    for _ in 0..iterations {
        for point in commit_points {
            commit_failure(point, work_root)?;
            injected += 1;
        }
        for (point, expected_present) in retirement_points {
            retirement_failure(point, expected_present, work_root)?;
            injected += 1;
        }
    }
    Ok(json!({
        "iterations": iterations,
        "injected_errors": injected,
        "recoverable_predecision_commit_points": commit_points.len(),
        "retirement_points": retirement_points.len(),
        "postdecision_commit_failures": "covered by fatal child-process crash matrix"
    }))
}

fn commit_failure(point: PartitionTestPoint, work_root: &Path) -> Result<()> {
    let directory = crate::db::create_work_directory(work_root, "fault-commit")?;
    let path = directory.path().join(format!("commit-{}.db", point.name()));
    {
        let database = OpenDatabase::open(&path)?;
        let connection = database.connect()?;
        create_recorder_schema(&connection, true)?;
        database
            .database
            .set_partition_test_hook(Some(Arc::new(FailOnceHook::new(point))));
        let result = connection.execute(format!(
            "BEGIN IMMEDIATE;
             INSERT INTO analyses(id, ts, camera, external_id, status)
             VALUES(1, 1, 'camera-a', 'fault-1', 'received');
             INSERT INTO analyses(id, ts, camera, external_id, status)
             VALUES(2, {}, 'camera-b', 'fault-2', 'received');
             UPDATE analyses SET status = 'in_progress', attempt = 1;
             COMMIT",
            DAY + 1
        ));
        ensure!(
            result.is_err(),
            "{} did not inject a commit error",
            point.name()
        );
    }

    let database = OpenDatabase::open(&path)?;
    let connection = database.connect()?;
    ensure!(
        query_i64(&connection, "SELECT count(*) FROM analyses")? == 0,
        "{} exposed part of an aborted group commit",
        point.name()
    );
    ensure!(
        query_i64(
            &connection,
            "SELECT value FROM plugin_state WHERE key = 'revision'"
        )? == 0,
        "{} committed the main file without daily files",
        point.name()
    );
    drop(connection);
    drop(database);
    assert_physical_integrity(&path)?;
    Ok(())
}

fn retirement_failure(
    point: PartitionTestPoint,
    expected_present: bool,
    work_root: &Path,
) -> Result<()> {
    let directory = crate::db::create_work_directory(work_root, "fault-retire")?;
    let path = directory.path().join(format!("retire-{}.db", point.name()));
    {
        let database = OpenDatabase::open(&path)?;
        let connection = database.connect()?;
        connection.execute(
            "CREATE TABLE events(
                 id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, status TEXT NOT NULL
             ) PARTITION BY (ts);
             INSERT INTO events VALUES(1, 1, 'complete')",
        )?;
        database
            .database
            .set_partition_test_hook(Some(Arc::new(FailOnceHook::new(point))));
        let result = connection.delete_time_partition(1);
        ensure!(
            result.is_err(),
            "{} did not inject a retirement error",
            point.name()
        );
    }

    let database = OpenDatabase::open(&path)?;
    let connection = database.connect()?;
    let count = query_i64(&connection, "SELECT count(*) FROM events")?;
    ensure!(
        count == i64::from(expected_present),
        "{} recovered {count} rows, expected {}",
        point.name(),
        i64::from(expected_present)
    );
    drop(connection);
    drop(database);
    assert_physical_integrity(&path)?;
    Ok(())
}

#[derive(Debug)]
struct FailOnceHook {
    point: PartitionTestPoint,
    fired: AtomicBool,
}

impl FailOnceHook {
    fn new(point: PartitionTestPoint) -> Self {
        Self {
            point,
            fired: AtomicBool::new(false),
        }
    }
}

impl PartitionTestHook for FailOnceHook {
    fn at_point(&self, point: PartitionTestPoint) -> turso_core::Result<()> {
        if point == self.point && !self.fired.swap(true, Ordering::AcqRel) {
            return Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::Other,
                "injected native partition storage failure",
            )));
        }
        Ok(())
    }
}
