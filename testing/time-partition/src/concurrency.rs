use std::path::Path;

use anyhow::{ensure, Result};
use serde_json::json;
use turso_core::{LimboError, Numeric, StepResult, Value};

use crate::db::{
    assert_physical_integrity, create_work_directory, partition_directory, query_i64, OpenDatabase,
    DAY,
};

pub fn run(iterations: u32, work_root: &Path) -> Result<serde_json::Value> {
    let mut schedules = 0_u64;
    for iteration in 0..iterations {
        paused_reader_retention(iteration, work_root)?;
        schedules += 1;
        paused_returning_retention(iteration, work_root)?;
        schedules += 1;
        transaction_modes(iteration, work_root)?;
        schedules += 3;
        writer_excludes_partial_reads(iteration, work_root)?;
        schedules += 1;
        #[cfg(unix)]
        {
            external_remove_with_paused_reader(iteration, work_root)?;
            schedules += 1;
        }
    }
    Ok(json!({
        "iterations": iterations,
        "exact_schedules": schedules,
        "covered": [
            "paused multi-day SELECT plus retirement",
            "paused UPDATE RETURNING plus retirement",
            "DEFERRED, IMMEDIATE, and EXCLUSIVE transactions",
            "writer versus new reader",
            "external unlink while an old reader owns the file"
        ]
    }))
}

fn setup(
    iteration: u32,
    name: &str,
    work_root: &Path,
) -> Result<(tempfile::TempDir, OpenDatabase)> {
    let directory = create_work_directory(work_root, name)?;
    let path = directory.path().join(format!("{name}-{iteration}.db"));
    let database = OpenDatabase::open(&path)?;
    let connection = database.connect()?;
    connection.execute(
        "CREATE TABLE events(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             status TEXT NOT NULL,
             payload BLOB
         ) PARTITION BY (ts)",
    )?;
    connection.execute(format!(
        "INSERT INTO events VALUES
             (1, 1, 'received', X'01'),
             (2, 2, 'received', X'02'),
             (3, {}, 'received', X'03'),
             (4, {}, 'received', X'04'),
             (5, {}, 'received', X'05'),
             (6, {}, 'received', X'06')",
        DAY + 1,
        DAY + 2,
        DAY * 2 + 1,
        DAY * 2 + 2,
    ))?;
    drop(connection);
    Ok((directory, database))
}

fn paused_reader_retention(iteration: u32, work_root: &Path) -> Result<()> {
    let (_directory, database) = setup(iteration, "paused-reader", work_root)?;
    let reader = database.connect()?;
    let maintenance = database.connect()?;
    let mut statement = reader
        .query("SELECT id FROM events ORDER BY ts, id")?
        .expect("SELECT produces a statement");
    let first = step_to_i64_row(&database, &mut statement)?;
    ensure!(first == 1, "unexpected first row {first}");

    ensure!(
        matches!(
            maintenance.delete_time_partition(DAY + 1),
            Err(LimboError::Busy)
        ),
        "retirement must wait for the paused statement"
    );
    ensure!(
        query_i64(
            &maintenance,
            "SELECT count(*) FROM events WHERE ts >= 86400000000 AND ts < 172800000000"
        )? == 0,
        "the retiring day must be hidden from new statements"
    );
    ensure!(
        matches!(
            maintenance.execute(format!(
                "INSERT INTO events VALUES(99, {}, 'too-early', NULL)",
                DAY + 99
            )),
            Err(LimboError::Busy)
        ),
        "a hidden day must not be recreated before old leases drain"
    );

    let mut ids = vec![first];
    ids.extend(collect_i64_rows(&database, &mut statement)?);
    ensure!(
        ids == vec![1, 2, 3, 4, 5, 6],
        "old reader lost rows: {ids:?}"
    );
    drop(statement);

    maintenance.delete_time_partition(DAY + 1)?;
    maintenance.execute(format!(
        "INSERT INTO events VALUES(99, {}, 'recreated', NULL)",
        DAY + 99
    ))?;
    ensure!(
        query_i64(&maintenance, "SELECT count(*) FROM events WHERE id = 99")? == 1,
        "new write did not recreate the retired day"
    );
    Ok(())
}

fn paused_returning_retention(iteration: u32, work_root: &Path) -> Result<()> {
    let (_directory, database) = setup(iteration, "paused-returning", work_root)?;
    let writer = database.connect()?;
    let maintenance = database.connect()?;
    let mut statement = writer
        .query(
            "UPDATE events
             SET status = 'complete', payload = payload || X'ff'
             WHERE ts < 86400000000
             RETURNING id",
        )?
        .expect("UPDATE RETURNING produces a statement");
    let first = step_to_i64_row(&database, &mut statement)?;
    ensure!(first == 1, "unexpected first RETURNING row {first}");
    ensure!(
        matches!(maintenance.delete_time_partition(1), Err(LimboError::Busy)),
        "retirement must wait for an unfinished write statement"
    );
    let mut returned = vec![first];
    returned.extend(collect_i64_rows(&database, &mut statement)?);
    returned.sort_unstable();
    ensure!(
        returned == vec![1, 2],
        "RETURNING rows changed: {returned:?}"
    );
    drop(statement);
    maintenance.delete_time_partition(1)?;
    ensure!(
        query_i64(
            &maintenance,
            "SELECT count(*) FROM events WHERE ts < 86400000000"
        )? == 0,
        "retired rows remained visible"
    );
    Ok(())
}

fn transaction_modes(iteration: u32, work_root: &Path) -> Result<()> {
    for (offset, mode) in ["DEFERRED", "IMMEDIATE", "EXCLUSIVE"]
        .into_iter()
        .enumerate()
    {
        let (_directory, database) = setup(iteration * 10 + offset as u32, "tx-mode", work_root)?;
        let transaction = database.connect()?;
        let maintenance = database.connect()?;
        transaction.execute(format!("BEGIN {mode}"))?;
        if mode == "DEFERRED" {
            ensure!(query_i64(&transaction, "SELECT count(*) FROM events")? == 6);
        } else {
            transaction.execute("UPDATE events SET status = 'in_progress' WHERE id = 1")?;
        }
        ensure!(
            matches!(maintenance.delete_time_partition(1), Err(LimboError::Busy)),
            "{mode} transaction did not pin the daily file"
        );
        transaction.execute("COMMIT")?;
        maintenance.delete_time_partition(1)?;
    }
    Ok(())
}

fn writer_excludes_partial_reads(iteration: u32, work_root: &Path) -> Result<()> {
    let (_directory, database) = setup(iteration, "writer-reader", work_root)?;
    let writer = database.connect()?;
    let reader = database.connect()?;
    writer.execute("BEGIN IMMEDIATE")?;
    writer.execute(format!(
        "UPDATE events SET ts = {}, status = 'complete' WHERE id = 1",
        DAY * 3 + 1
    ))?;
    let read_while_writing = query_i64(&reader, "SELECT count(*) FROM events");
    ensure!(
        read_while_writing.is_err_and(|error| matches!(
            error.downcast_ref::<LimboError>(),
            Some(LimboError::Busy)
        )),
        "a new reader observed a writer's partial cross-day state"
    );
    writer.execute("COMMIT")?;
    ensure!(query_i64(&reader, "SELECT count(*) FROM events")? == 6);
    Ok(())
}

#[cfg(unix)]
fn external_remove_with_paused_reader(iteration: u32, work_root: &Path) -> Result<()> {
    let (_directory, database) = setup(iteration, "external-remove", work_root)?;
    let reader = database.connect()?;
    let observer = database.connect()?;
    let mut statement = reader
        .query("SELECT id FROM events ORDER BY ts, id")?
        .expect("SELECT produces a statement");
    ensure!(step_to_i64_row(&database, &mut statement)? == 1);

    let daily = partition_directory(&database.path).join("1970-01-02.db");
    std::fs::remove_file(&daily)?;
    ensure!(
        query_i64(
            &observer,
            "SELECT count(*) FROM events WHERE ts >= 86400000000 AND ts < 172800000000"
        )? == 0,
        "externally removed day stayed visible to a new statement"
    );
    let remaining = collect_i64_rows(&database, &mut statement)?;
    ensure!(
        remaining == vec![2, 3, 4, 5, 6],
        "old cursor changed: {remaining:?}"
    );
    drop(statement);

    observer.execute(format!(
        "INSERT INTO events VALUES(99, {}, 'recreated', X'99')",
        DAY + 99
    ))?;
    ensure!(
        daily.exists(),
        "external removal was not recreated by a new write"
    );
    drop(reader);
    drop(observer);
    let path = database.path.clone();
    drop(database);
    assert_physical_integrity(&path)?;
    Ok(())
}

fn step_to_i64_row(database: &OpenDatabase, statement: &mut turso_core::Statement) -> Result<i64> {
    loop {
        match statement.step()? {
            StepResult::Row => return row_i64(statement),
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => database.io.step()?,
            StepResult::Busy => return Err(LimboError::Busy.into()),
            StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
            StepResult::Done => anyhow::bail!("statement finished before producing a row"),
        }
    }
}

fn collect_i64_rows(
    database: &OpenDatabase,
    statement: &mut turso_core::Statement,
) -> Result<Vec<i64>> {
    let mut rows = Vec::new();
    loop {
        match statement.step()? {
            StepResult::Row => rows.push(row_i64(statement)?),
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => database.io.step()?,
            StepResult::Done => return Ok(rows),
            StepResult::Busy => return Err(LimboError::Busy.into()),
            StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
        }
    }
}

fn row_i64(statement: &turso_core::Statement) -> Result<i64> {
    match statement
        .row()
        .expect("StepResult::Row has a row")
        .get_value(0)
    {
        Value::Numeric(Numeric::Integer(value)) => Ok(*value),
        value => anyhow::bail!("expected integer row, got {value:?}"),
    }
}
