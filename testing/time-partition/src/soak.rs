use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde_json::json;
use turso_core::{Connection, Database, LimboError};

use crate::db::{
    assert_physical_integrity, assert_recorder_invariants, complex_probe, create_recorder_schema,
    create_work_directory, query_i64, OpenDatabase, DAY,
};

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub duration: Duration,
    pub workers: usize,
    pub active_days: u32,
    pub retention_days: usize,
}

#[derive(Default)]
struct Counters {
    operations: AtomicU64,
    busy_retries: AtomicU64,
    commits: AtomicU64,
    rollbacks: AtomicU64,
    deletions: AtomicU64,
}

pub fn run(seed: u64, config: Config, work_root: &Path) -> Result<serde_json::Value> {
    ensure!(config.workers > 0, "soak requires at least one worker");
    ensure!(
        config.active_days > 0,
        "soak requires at least one active day"
    );
    ensure!(
        config.retention_days > 0,
        "retention-days must be greater than zero"
    );

    let directory = create_work_directory(work_root, "soak")?;
    let path = directory.path().join("recorder-soak.db");
    {
        let database = OpenDatabase::open(&path)?;
        let connection = database.connect()?;
        create_recorder_schema(&connection, true)?;
    }

    let started = Instant::now();
    let deadline = started + config.duration;
    let counters = Arc::new(Counters::default());
    let mut phase = 0_u64;
    let mut retired_days = 0_u64;
    let mut recreated_days = 0_u64;
    let mut physical_files_checked = 0_u64;
    loop {
        let database = OpenDatabase::open(&path)?;
        run_worker_phase(
            database.database.clone(),
            seed,
            phase,
            config,
            counters.clone(),
        )?;

        let maintenance = database.connect()?;
        assert_recorder_invariants(&maintenance)
            .with_context(|| format!("recorder invariants after soak phase {phase}"))?;
        assert_attempt_audit_alignment(&maintenance)?;
        let _ = complex_probe(&maintenance, phase)?;

        let mut partitions = maintenance.time_partitions()?;
        partitions.sort_by_key(|range| range.start);
        let mut last_retired = None;
        while partitions.len() > config.retention_days {
            let range = partitions.remove(0);
            maintenance.delete_time_partition(range.start)?;
            counters.deletions.fetch_add(1, Ordering::Relaxed);
            retired_days += 1;
            last_retired = Some(range.start);
        }

        if phase % 3 == 2 {
            if let Some(start) = last_retired {
                let id = 8_000_000_000_000_000_i64 + phase as i64;
                execute_with_retry(
                    &maintenance,
                    &format!(
                        "BEGIN IMMEDIATE;
                         INSERT INTO analyses(
                             id, ts, camera, external_id, status, attempt, score, payload, note
                         ) VALUES(
                             {id}, {}, 'retention-probe', 'retention-{phase}',
                             'received', 0, 1, zeroblob(8192), 'recreated old day'
                         );
                         UPDATE analyses
                         SET status = 'complete', attempt = 1
                         WHERE id = {id};
                         COMMIT",
                        start + 42
                    ),
                    &counters,
                )?;
                recreated_days += 1;
            }
        }

        drop(maintenance);
        drop(database);
        physical_files_checked += assert_physical_integrity(&path)? as u64;
        phase += 1;
        if phase > 0 && Instant::now() >= deadline {
            break;
        }
    }

    let database = OpenDatabase::open(&path)?;
    let connection = database.connect()?;
    assert_recorder_invariants(&connection)?;
    assert_attempt_audit_alignment(&connection)?;
    let live_analyses = query_i64(&connection, "SELECT count(*) FROM analyses")?;
    let live_detections = query_i64(&connection, "SELECT count(*) FROM detections")?;
    let live_audit = query_i64(&connection, "SELECT count(*) FROM audit")?;
    let live_partitions = connection.time_partitions()?.len();

    Ok(json!({
        "seed": seed,
        "requested_duration_ms": config.duration.as_millis(),
        "elapsed_ms": started.elapsed().as_millis(),
        "workers": config.workers,
        "phases_and_reopens": phase,
        "operations": counters.operations.load(Ordering::Relaxed),
        "commits": counters.commits.load(Ordering::Relaxed),
        "intentional_rollbacks": counters.rollbacks.load(Ordering::Relaxed),
        "busy_retries": counters.busy_retries.load(Ordering::Relaxed),
        "retired_days": retired_days,
        "recreated_days": recreated_days,
        "live_partitions": live_partitions,
        "live_analyses": live_analyses,
        "live_detections": live_detections,
        "live_audit_rows": live_audit,
        "physical_files_checked": physical_files_checked,
        "reproduce": format!(
            "cargo run -p time-partition-readiness -- --seed {seed} soak --duration {}s --workers {} --active-days {} --retention-days {}",
            config.duration.as_secs(), config.workers, config.active_days, config.retention_days
        )
    }))
}

fn run_worker_phase(
    database: Arc<Database>,
    seed: u64,
    phase: u64,
    config: Config,
    counters: Arc<Counters>,
) -> Result<()> {
    let mut workers = Vec::with_capacity(config.workers);
    for worker in 0..config.workers {
        let database = database.clone();
        let counters = counters.clone();
        workers.push(std::thread::spawn(move || -> Result<()> {
            let connection = database.connect()?;
            connection.execute("PRAGMA foreign_keys = ON")?;
            let worker_seed = seed
                ^ phase.rotate_left(17)
                ^ (worker as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut rng = ChaCha8Rng::seed_from_u64(worker_seed);
            let mut ids = Vec::new();
            for operation in 0..32_u64 {
                let id = (phase as i64)
                    .saturating_mul(1_000_000_000)
                    .saturating_add((worker as i64).saturating_mul(1_000_000))
                    .saturating_add(operation as i64 + 1);
                let day = phase as i64 + rng.random_range(0..config.active_days) as i64;
                let ts = day.saturating_mul(DAY) + rng.random_range(0..1_000_000_i64);
                let detection = id.saturating_mul(2);
                let confidence = rng.random_range(0..=1_000);
                execute_with_retry(
                    &connection,
                    &format!(
                        "BEGIN IMMEDIATE;
                         INSERT INTO analyses(
                             id, ts, camera, external_id, status, attempt, score, payload, note
                         ) VALUES(
                             {id}, {ts}, 'camera-{worker}', 'phase-{phase}-{id}',
                             'received', 0, {confidence}, zeroblob(4096), 'received'
                         );
                         INSERT INTO detections VALUES(
                             {detection}, {ts}, {id}, 'person', {confidence}
                         );
                         UPDATE analyses
                         SET status = 'in_progress', attempt = 1, note = 'remote analysis started'
                         WHERE id = {id};
                         COMMIT"
                    ),
                    &counters,
                )?;
                ids.push(id);

                if operation % 2 == 1 {
                    let target = ids[rng.random_range(0..ids.len())];
                    let status = ["coarse", "complete", "error", "timeout"]
                        [rng.random_range(0..4)];
                    execute_with_retry(
                        &connection,
                        &format!(
                            "UPDATE analyses
                             SET attempt = attempt + CASE WHEN status <> '{status}' THEN 1 ELSE 0 END,
                                 status = '{status}', score = {},
                                 note = printf('%s on attempt %d', '{status}', attempt + 1)
                             WHERE id = {target}",
                            rng.random_range(0..=1_000)
                        ),
                        &counters,
                    )?;
                }

                if operation % 11 == 7 {
                    let target = ids[rng.random_range(0..ids.len())];
                    execute_with_retry(
                        &connection,
                        &format!(
                            "BEGIN;
                             SAVEPOINT detailed;
                             UPDATE analyses
                             SET status = 'error', attempt = attempt + 1, note = 'rolled back'
                             WHERE id = {target};
                             ROLLBACK TO detailed;
                             RELEASE detailed;
                             COMMIT"
                        ),
                        &counters,
                    )?;
                    counters.rollbacks.fetch_add(1, Ordering::Relaxed);
                }

                if operation % 17 == 13 && ids.len() > 3 {
                    let target = ids[rng.random_range(0..ids.len() - 2)];
                    execute_with_retry(
                        &connection,
                        &format!("DELETE FROM analyses WHERE id = {target}"),
                        &counters,
                    )?;
                }
            }
            Ok(())
        }));
    }
    drop(database);
    for worker in workers {
        worker
            .join()
            .map_err(|_| anyhow::anyhow!("soak worker panicked"))??;
    }
    Ok(())
}

fn execute_with_retry(conn: &Arc<Connection>, sql: &str, counters: &Counters) -> Result<()> {
    const MAX_RETRIES: usize = 100_000;
    for _ in 0..MAX_RETRIES {
        match conn.execute(sql) {
            Ok(()) => {
                counters.operations.fetch_add(1, Ordering::Relaxed);
                counters.commits.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            Err(error) if is_busy(&error) => {
                counters.busy_retries.fetch_add(1, Ordering::Relaxed);
                let _ = conn.execute("ROLLBACK");
                std::thread::yield_now();
            }
            Err(error) => {
                return Err(anyhow::Error::new(error))
                    .with_context(|| format!("soak SQL failed after Busy retries:\n{sql}"));
            }
        }
    }
    anyhow::bail!("exhausted {MAX_RETRIES} Busy retries for: {sql}")
}

fn is_busy(error: &LimboError) -> bool {
    matches!(
        error,
        LimboError::Busy
            | LimboError::BusySnapshot
            | LimboError::TableLocked
            | LimboError::WriteWriteConflict
    )
}

fn assert_attempt_audit_alignment(conn: &Arc<Connection>) -> Result<()> {
    let mismatches = query_i64(
        conn,
        "SELECT count(*)
         FROM analyses a
         WHERE a.attempt <> (
             SELECT count(*) FROM audit x WHERE x.analysis_id = a.id
         )",
    )?;
    ensure!(
        mismatches == 0,
        "{mismatches} live analyses disagree with their trigger audit history"
    );
    Ok(())
}
