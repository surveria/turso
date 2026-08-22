use std::collections::VecDeque;
use std::path::Path;

use anyhow::{ensure, Context, Result};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde_json::json;
use turso_core::LimboError;

use crate::db::{
    assert_physical_integrity, assert_recorder_invariants, complex_probe, create_recorder_schema,
    create_work_directory, logical_snapshot, OpenDatabase, DAY,
};

const INTERVALS: [i64; 4] = [
    DAY,
    60 * 60 * 1_000_000,
    15 * 60 * 1_000_000,
    60 * 1_000_000,
];
const INTERVAL_CHANGE_STEPS: u64 = 97;

pub fn run(seed: u64, steps: u64, work_root: &Path) -> Result<serde_json::Value> {
    let directory = create_work_directory(work_root, "differential")?;
    let reference_path = directory.path().join("single-file.db");
    let partitioned_path = directory.path().join("partitioned.db");
    let reference_db = OpenDatabase::open(&reference_path)?;
    let partitioned_db = OpenDatabase::open(&partitioned_path)?;
    let reference = reference_db.connect()?;
    let partitioned = partitioned_db.connect()?;
    create_recorder_schema(&reference, false)?;
    create_recorder_schema(&partitioned, true)?;

    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut generator = Generator::default();
    let mut recent = VecDeque::with_capacity(20);
    let mut expected_errors = 0_u64;
    let mut interval_changes = 0_u64;
    for step in 0..steps {
        if step != 0 && step % INTERVAL_CHANGE_STEPS == 0 {
            interval_changes += 1;
            let interval = INTERVALS[interval_changes as usize % INTERVALS.len()];
            partitioned
                .set_time_partition_interval_micros(interval)
                .with_context(|| {
                    format!("change time-partition interval to {interval} at step {step}")
                })?;
        }
        let operation = generator.next(&mut rng);
        if recent.len() == 20 {
            recent.pop_front();
        }
        recent.push_back(operation.clone());

        let reference_result = reference.execute(&operation);
        let partitioned_result = partitioned.execute(&operation);
        let reference_class = result_class(&reference_result);
        let partitioned_class = result_class(&partitioned_result);
        ensure!(
            reference_class == partitioned_class,
            "seed {seed}, step {step}: result mismatch ({reference_class} vs {partitioned_class})\nSQL: {operation}\nrecent operations:\n{}",
            recent.iter().cloned().collect::<Vec<_>>().join("\n---\n")
        );
        if reference_result.is_err() {
            expected_errors += 1;
            // A generated explicit batch is intended to succeed, but rolling
            // back here makes a failure comparison safe and deterministic.
            let _ = reference.execute("ROLLBACK");
            let _ = partitioned.execute("ROLLBACK");
        }

        let reference_snapshot = logical_snapshot(&reference)
            .with_context(|| format!("reference snapshot after seed {seed}, step {step}"))?;
        let partitioned_snapshot = logical_snapshot(&partitioned)
            .with_context(|| format!("partitioned snapshot after seed {seed}, step {step}"))?;
        ensure!(
            reference_snapshot == partitioned_snapshot,
            "seed {seed}, step {step}: logical state differs after:\n{operation}\nrecent operations:\n{}",
            recent.iter().cloned().collect::<Vec<_>>().join("\n---\n")
        );

        if step % 7 == 0 {
            let reference_rows = complex_probe(&reference, step)?;
            let partitioned_rows = complex_probe(&partitioned, step)?;
            ensure!(
                reference_rows == partitioned_rows,
                "seed {seed}, step {step}: complex query variant {} differs",
                step % 5
            );
        }
        if step % 101 == 0 {
            assert_recorder_invariants(&partitioned)?;
        }
    }
    assert_recorder_invariants(&partitioned)?;
    let partition_count = partitioned.time_partitions()?.len();

    drop(reference);
    drop(partitioned);
    drop(reference_db);
    drop(partitioned_db);
    let recent_operations = recent.iter().cloned().collect::<Vec<_>>().join("\n---\n");
    let reference_files = assert_physical_integrity(&reference_path)
        .with_context(|| format!("recent operations:\n{recent_operations}"))?;
    let partitioned_files = assert_physical_integrity(&partitioned_path)
        .with_context(|| format!("recent operations:\n{recent_operations}"))?;

    Ok(json!({
        "seed": seed,
        "steps": steps,
        "matched_expected_errors": expected_errors,
        "time_partitions": partition_count,
        "time_partition_interval_changes": interval_changes,
        "reference_physical_files_checked": reference_files,
        "partitioned_physical_files_checked": partitioned_files,
        "reproduce": format!(
            "cargo run -p time-partition-readiness -- --seed {seed} differential --steps {steps}"
        ),
    }))
}

fn result_class(result: &turso_core::Result<()>) -> &'static str {
    match result {
        Ok(()) => "ok",
        Err(
            LimboError::Constraint(_)
            | LimboError::ForeignKeyConstraint(_)
            | LimboError::Raise(_, _),
        ) => "constraint",
        Err(LimboError::Busy | LimboError::BusySnapshot | LimboError::TableLocked) => "busy",
        Err(LimboError::InvalidArgument(_)) => "invalid-argument",
        Err(_) => "other",
    }
}

#[derive(Default)]
struct Generator {
    next_analysis: i64,
    next_detection: i64,
    issued_ids: Vec<i64>,
}

impl Generator {
    fn next(&mut self, rng: &mut ChaCha8Rng) -> String {
        if self.next_analysis == 0 {
            self.next_analysis = 1;
            self.next_detection = 1;
        }
        match rng.random_range(0..12) {
            0 | 1 => self.insert(rng),
            2 => self.advance_status(rng),
            3 => self.move_day(rng),
            4 => self.delete(rng),
            5 => self.upsert(rng),
            6 => self.multi_day_transaction(rng),
            7 => self.savepoints(rng),
            8 => self.duplicate_constraint(rng),
            9 => self.foreign_key_constraint(),
            10 => self.replace(rng),
            _ => self.returning(rng),
        }
    }

    fn timestamp(rng: &mut ChaCha8Rng) -> i64 {
        let day = rng.random_range(-5_i64..=40);
        day * DAY + rng.random_range(0..10_000_i64)
    }

    fn chosen_id(&self, rng: &mut ChaCha8Rng) -> i64 {
        if self.issued_ids.is_empty() {
            1
        } else {
            self.issued_ids[rng.random_range(0..self.issued_ids.len())]
        }
    }

    fn insert(&mut self, rng: &mut ChaCha8Rng) -> String {
        let id = self.next_analysis;
        self.next_analysis += 1;
        self.issued_ids.push(id);
        let detection = self.next_detection;
        self.next_detection += 1;
        let ts = Self::timestamp(rng);
        let camera = rng.random_range(0..6);
        let score = rng.random_range(0..=1_000);
        format!(
            "BEGIN;
             INSERT INTO analyses(
                 id, ts, camera, external_id, status, attempt, score, payload, note
             ) VALUES(
                 {id}, {ts}, 'camera-{camera}', 'remote-{id}', 'received', 0,
                 {score}, X'{id:016x}', 'received image {id}'
             );
             INSERT INTO detections VALUES(
                 {detection}, {ts}, {id}, 'person', {}
             );
             COMMIT",
            rng.random_range(0..=1_000)
        )
    }

    fn advance_status(&self, rng: &mut ChaCha8Rng) -> String {
        let id = self.chosen_id(rng);
        let status =
            ["in_progress", "coarse", "complete", "error", "timeout"][rng.random_range(0..5)];
        let score = rng.random_range(0..=1_000);
        format!(
            "UPDATE analyses
             SET status = '{status}', attempt = attempt + 1, score = {score},
                 payload = CASE WHEN '{status}' = 'complete' THEN X'01020304' ELSE payload END,
                 note = printf('attempt %d: {status}', attempt + 1)
             WHERE id = {id}"
        )
    }

    fn move_day(&self, rng: &mut ChaCha8Rng) -> String {
        let id = self.chosen_id(rng);
        let ts = Self::timestamp(rng);
        format!("UPDATE analyses SET ts = {ts}, note = 'timestamp corrected' WHERE id = {id}")
    }

    fn delete(&self, rng: &mut ChaCha8Rng) -> String {
        let id = self.chosen_id(rng);
        format!("DELETE FROM analyses WHERE id = {id}")
    }

    fn upsert(&mut self, rng: &mut ChaCha8Rng) -> String {
        let existing = self.chosen_id(rng);
        let candidate = self.next_analysis;
        self.next_analysis += 1;
        self.issued_ids.push(candidate);
        let ts = Self::timestamp(rng);
        format!(
            "INSERT INTO analyses(
                 id, ts, camera, external_id, status, attempt, score, note
             ) VALUES(
                 {candidate}, {ts}, 'camera-upsert', 'remote-{existing}',
                 'complete', 1, 900, 'upserted'
             )
             ON CONFLICT(camera, external_id) DO UPDATE SET
                 ts = excluded.ts,
                 status = excluded.status,
                 attempt = analyses.attempt + 1,
                 score = excluded.score,
                 note = excluded.note"
        )
    }

    fn multi_day_transaction(&mut self, rng: &mut ChaCha8Rng) -> String {
        let first = self.next_analysis;
        let second = first + 1;
        self.next_analysis += 2;
        self.issued_ids.extend([first, second]);
        let first_ts = Self::timestamp(rng);
        let second_ts = first_ts + DAY * rng.random_range(1..=5);
        format!(
            "BEGIN IMMEDIATE;
             INSERT INTO analyses(id, ts, camera, external_id, status)
             VALUES({first}, {first_ts}, 'camera-tx', 'remote-{first}', 'received');
             INSERT INTO analyses(id, ts, camera, external_id, status)
             VALUES({second}, {second_ts}, 'camera-tx', 'remote-{second}', 'received');
             UPDATE analyses
             SET status = 'in_progress', attempt = attempt + 1
             WHERE id IN ({first}, {second});
             COMMIT"
        )
    }

    fn savepoints(&mut self, rng: &mut ChaCha8Rng) -> String {
        let kept = self.next_analysis;
        let rolled_back = kept + 1;
        self.next_analysis += 2;
        self.issued_ids.push(kept);
        let ts = Self::timestamp(rng);
        format!(
            "BEGIN;
             INSERT INTO analyses(id, ts, camera, external_id, status)
             VALUES({kept}, {ts}, 'camera-savepoint', 'remote-{kept}', 'received');
             SAVEPOINT coarse_analysis;
             UPDATE analyses SET status = 'coarse', attempt = 1 WHERE id = {kept};
             SAVEPOINT detailed_analysis;
             INSERT INTO analyses(id, ts, camera, external_id, status)
             VALUES(
                 {rolled_back}, {}, 'camera-savepoint', 'remote-{rolled_back}', 'received'
             );
             ROLLBACK TO detailed_analysis;
             RELEASE detailed_analysis;
             ROLLBACK TO coarse_analysis;
             RELEASE coarse_analysis;
             UPDATE analyses SET status = 'in_progress', attempt = 1 WHERE id = {kept};
             COMMIT",
            ts + DAY
        )
    }

    fn duplicate_constraint(&self, rng: &mut ChaCha8Rng) -> String {
        let id = self.chosen_id(rng);
        format!(
            "INSERT INTO analyses(id, ts, camera, external_id, status)
             SELECT id, {}, camera, external_id, status FROM analyses WHERE id = {id}",
            Self::timestamp(rng)
        )
    }

    fn foreign_key_constraint(&mut self) -> String {
        let id = self.next_detection;
        self.next_detection += 1;
        format!("INSERT INTO detections VALUES({id}, 1, -9223372036854770000, 'invalid', 1)")
    }

    fn replace(&mut self, rng: &mut ChaCha8Rng) -> String {
        let id = self.next_analysis;
        self.next_analysis += 1;
        self.issued_ids.push(id);
        let existing = self.chosen_id(rng);
        format!(
            "INSERT OR REPLACE INTO analyses(
                 id, ts, camera, external_id, status, attempt, score, note
             )
             SELECT {id}, {}, camera, external_id, 'received', 0, score, 'replaced'
             FROM analyses WHERE id = {existing}",
            Self::timestamp(rng)
        )
    }

    fn returning(&self, rng: &mut ChaCha8Rng) -> String {
        let id = self.chosen_id(rng);
        let score = rng.random_range(0..=1_000);
        format!(
            "UPDATE analyses SET score = {score}, note = coalesce(note, '') || ':returning'
             WHERE id = {id}
             RETURNING id, lower(status), length(note), hex(coalesce(payload, X''))"
        )
    }
}
