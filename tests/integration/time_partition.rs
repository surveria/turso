use crate::common::{ExecRows, TempDatabase};
use std::sync::Arc;
use turso_core::{
    CheckpointMode, Database, DatabaseOpts, EncryptionKey, EncryptionOpts, LimboError, OpenFlags,
    PartitionRange, PlatformIO, SqliteDialect, DAY_MICROS, IO,
};

fn partition_directory(db: &TempDatabase) -> std::path::PathBuf {
    db.path.with_file_name(format!(
        "{}.partitions",
        db.path.file_name().unwrap().to_string_lossy()
    ))
}

fn create_recorder_schema(conn: &std::sync::Arc<turso_core::Connection>) {
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            status TEXT NOT NULL UNIQUE,
            detail TEXT
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(
        "CREATE TABLE detections(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            event_id INTEGER NOT NULL,
            kind TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(
        "CREATE TABLE audit(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            message TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER events_audit AFTER UPDATE ON events BEGIN
            INSERT INTO audit(ts, message)
            VALUES(new.ts, 'updated:' || new.id);
         END",
    )
    .unwrap();
}

#[test]
fn recorder_tables_share_daily_files_and_keep_normal_dml_semantics() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    create_recorder_schema(&conn);

    conn.execute(format!(
        "INSERT INTO events VALUES
            (1, 1, 'received', 'first'),
            (2, {}, 'done', 'second');
         INSERT INTO detections VALUES
            (10, 2, 1, 'person'),
            (11, {}, 2, 'car')",
        DAY_MICROS + 1,
        DAY_MICROS + 2,
    ))
    .unwrap();
    conn.execute(format!(
        "UPDATE events
         SET ts = {}, status = 'analyzed', detail = 'remote result'
         WHERE id = 1",
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    conn.execute("DELETE FROM detections WHERE id = 11")
        .unwrap();

    let events: Vec<(i64, i64, String, String)> =
        conn.exec_rows("SELECT id, ts, status, detail FROM events ORDER BY id");
    assert_eq!(
        events,
        vec![
            (
                1,
                DAY_MICROS * 2 + 1,
                "analyzed".to_string(),
                "remote result".to_string(),
            ),
            (2, DAY_MICROS + 1, "done".to_string(), "second".to_string(),),
        ]
    );
    let audit: Vec<(i64, String)> = conn.exec_rows("SELECT ts, message FROM audit ORDER BY id");
    assert_eq!(audit, vec![(DAY_MICROS * 2 + 1, "updated:1".to_string())]);
    let detections: Vec<(i64,)> = conn.exec_rows("SELECT id FROM detections ORDER BY id");
    assert_eq!(detections, vec![(10,)]);

    let partition_dir = partition_directory(&db);
    let mut daily_files: Vec<_> = std::fs::read_dir(partition_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "db"))
        .collect();
    daily_files.sort();
    assert_eq!(daily_files.len(), 3);

    let duplicate = conn.execute(format!(
        "INSERT INTO events VALUES(3, {}, 'done', 'duplicate')",
        DAY_MICROS * 3 + 1
    ));
    assert!(matches!(duplicate, Err(LimboError::Constraint(_))));

    drop(conn);
    let reopened = db.connect_limbo();
    let rows: Vec<(i64, i64)> = reopened.exec_rows("SELECT id, ts FROM events ORDER BY id");
    assert_eq!(rows, vec![(1, DAY_MICROS * 2 + 1), (2, DAY_MICROS + 1)]);
}

#[test]
fn a_fresh_database_instance_discovers_every_existing_daily_file() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, status TEXT) PARTITION BY (ts);
         CREATE TABLE detections(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, kind TEXT) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(1, 1, 'received'), (2, {}, 'complete');
         INSERT INTO detections VALUES(10, {}, 'person')",
        DAY_MICROS + 1,
        DAY_MICROS + 2,
    ))
    .unwrap();

    let path = db.path.clone();
    let io = db.io.clone();
    drop(conn);
    drop(db);

    let reopened = turso_core::Database::open_file(
        io,
        path.to_str().unwrap(),
        std::sync::Arc::new(turso_core::SqliteDialect),
    )
    .unwrap();
    let conn = reopened.connect().unwrap();
    assert_eq!(conn.time_partitions().unwrap().len(), 2);
    let events: Vec<(i64, String)> = conn.exec_rows("SELECT id, status FROM events ORDER BY id");
    assert_eq!(
        events,
        vec![(1, "received".to_string()), (2, "complete".to_string())]
    );
    let detections: Vec<(i64, String)> =
        conn.exec_rows("SELECT id, kind FROM detections ORDER BY id");
    assert_eq!(detections, vec![(10, "person".to_string())]);
}

#[test]
fn statement_and_named_savepoints_cover_every_daily_file() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            status TEXT NOT NULL UNIQUE
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(1, 1, 'one'), (2, {}, 'two')",
        DAY_MICROS + 1
    ))
    .unwrap();

    conn.execute("BEGIN").unwrap();
    let error = conn.execute(format!(
        "INSERT INTO events VALUES
            (20, {}, 'temporary'),
            (21, {}, 'two')",
        DAY_MICROS * 2 + 1,
        DAY_MICROS * 3 + 1,
    ));
    assert!(matches!(error, Err(LimboError::Constraint(_))));
    let partial_rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events WHERE id IN (20, 21)");
    assert!(partial_rows.is_empty());

    conn.execute("SAVEPOINT analysis").unwrap();
    conn.execute(format!(
        "UPDATE events SET ts = {}, status = 'changed' WHERE id = 2",
        DAY_MICROS * 4 + 1
    ))
    .unwrap();
    conn.execute("ROLLBACK TO analysis").unwrap();
    conn.execute("RELEASE analysis").unwrap();
    conn.execute("COMMIT").unwrap();

    let rows: Vec<(i64, i64, String)> =
        conn.exec_rows("SELECT id, ts, status FROM events ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, 1, "one".to_string()),
            (2, DAY_MICROS + 1, "two".to_string()),
        ]
    );
}

#[test]
fn deleting_a_day_waits_for_old_transactions_and_new_writes_recreate_it() {
    let db = TempDatabase::new_empty();
    let old = db.connect_limbo();
    let maintenance = db.connect_limbo();
    old.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            status TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    old.execute("INSERT INTO events VALUES(1, 1, 'old')")
        .unwrap();

    old.execute("BEGIN").unwrap();
    let before: Vec<(String,)> = old.exec_rows("SELECT status FROM events");
    assert_eq!(before, vec![("old".to_string(),)]);

    assert!(matches!(
        maintenance.delete_time_partition(1),
        Err(LimboError::Busy)
    ));
    let hidden: Vec<(i64,)> = maintenance.exec_rows("SELECT id FROM events");
    assert!(hidden.is_empty());
    let still_visible: Vec<(String,)> = old.exec_rows("SELECT status FROM events");
    assert_eq!(still_visible, vec![("old".to_string(),)]);

    old.execute("COMMIT").unwrap();
    let removed = maintenance.delete_time_partition(1).unwrap();
    assert_eq!(removed.start, 0);
    assert_eq!(removed.end, DAY_MICROS);
    assert!(maintenance.time_partitions().unwrap().is_empty());

    maintenance
        .execute("INSERT INTO events VALUES(2, 2, 'new')")
        .unwrap();
    let recreated: Vec<(i64, String)> = maintenance.exec_rows("SELECT id, status FROM events");
    assert_eq!(recreated, vec![(2, "new".to_string())]);
    assert_eq!(maintenance.time_partitions().unwrap().len(), 1);
}

#[test]
fn dropping_and_recreating_a_partitioned_table_does_not_restore_old_rows() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute("INSERT INTO events VALUES(1, 1)").unwrap();
    conn.execute("DROP TABLE events").unwrap();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts)",
    )
    .unwrap();

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert!(rows.is_empty());
}

#[test]
fn recreating_a_partitioned_table_with_a_different_schema_rebuilds_daily_tables() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            payload TEXT
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute("INSERT INTO events VALUES(1, 1, 'old')")
        .unwrap();
    conn.execute("DROP TABLE events").unwrap();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            score INTEGER NOT NULL CHECK(score >= 0)
         ) STRICT PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute("INSERT INTO events VALUES(2, 2, 7)").unwrap();

    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT id, score FROM events");
    assert_eq!(rows, vec![(2, 7)]);
}

#[test]
fn unsupported_partitioned_schema_changes_fail_before_mutating_data() {
    let db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_without_rowid(true))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute("INSERT INTO events VALUES(1, 1)").unwrap();

    let alter = conn
        .execute("ALTER TABLE events ADD COLUMN payload TEXT")
        .unwrap_err();
    assert!(alter
        .to_string()
        .contains("ALTER TABLE is not yet supported for time-partitioned tables"));
    let without_rowid = conn
        .execute("CREATE TABLE invalid(ts INTEGER PRIMARY KEY) WITHOUT ROWID PARTITION BY (ts)")
        .unwrap_err();
    assert!(without_rowid
        .to_string()
        .contains("time-partitioned WITHOUT ROWID tables are not supported"));

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert_eq!(rows, vec![(1,)]);
}

#[test]
fn virtual_io_backends_are_rejected_before_host_files_can_be_created() {
    let io: std::sync::Arc<dyn turso_core::IO> = std::sync::Arc::new(turso_core::MemoryIO::new());
    let db = turso_core::Database::open_file(
        io,
        "virtual-recorder.db",
        std::sync::Arc::new(turso_core::SqliteDialect),
    )
    .unwrap();
    let conn = db.connect().unwrap();
    let error = conn
        .execute(
            "CREATE TABLE events(
                id INTEGER PRIMARY KEY,
                ts INTEGER NOT NULL
             ) PARTITION BY (ts)",
        )
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("ordinary host-filesystem IO backend"));
}

#[test]
fn maintenance_that_cannot_cover_daily_files_fails_closed() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL
         ) PARTITION BY (ts);
         INSERT INTO events VALUES(1, 1)",
    )
    .unwrap();

    for (sql, expected) in [
        (
            "VACUUM",
            "VACUUM is not yet supported while the main database contains time-partitioned tables",
        ),
        (
            "VACUUM INTO 'partition-copy.db'",
            "VACUUM is not yet supported while the main database contains time-partitioned tables",
        ),
        (
            "PRAGMA integrity_check",
            "PRAGMA integrity_check is not yet supported for time-partitioned tables",
        ),
        (
            "PRAGMA quick_check",
            "PRAGMA quick_check is not yet supported for time-partitioned tables",
        ),
        (
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "explicit WAL checkpoint is not yet supported while the main database contains time-partitioned tables",
        ),
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert!(error.to_string().contains(expected), "{sql}: {error}");
    }

    let checkpoint = conn
        .checkpoint(CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })
        .unwrap_err();
    assert!(checkpoint.to_string().contains(
        "explicit WAL checkpoint is not yet supported while the main database contains time-partitioned tables"
    ));

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert_eq!(rows, vec![(1,)]);
}

#[test]
fn journal_mode_and_encryption_cannot_change_after_partitioning() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts);
         INSERT INTO events VALUES(1, 1)",
    )
    .unwrap();

    let journal_mode = conn.execute("PRAGMA journal_mode = mvcc").unwrap_err();
    assert!(journal_mode.to_string().contains(
        "cannot change journal_mode while the main database contains time-partitioned tables"
    ));

    let encryption = conn.execute("PRAGMA cipher = 'aegis256'").unwrap_err();
    assert!(encryption.to_string().contains(
        "cannot enable encryption while the main database contains time-partitioned tables"
    ));

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert_eq!(rows, vec![(1,)]);
}

#[test]
fn managed_daily_files_cannot_be_attached_as_independent_databases() {
    let db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_attach(true))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts);
         INSERT INTO events VALUES(1, 1)",
    )
    .unwrap();

    let daily_file = partition_directory(&db).join("1970-01-01.db");
    let assert_rejected = |path: &str, alias: &str| {
        let sql = format!("ATTACH DATABASE '{path}' AS {alias}");
        let error = conn.execute(sql).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot ATTACH a database inside the native time-partition directory"),
            "unexpected ATTACH error: {error}"
        );
    };

    assert_rejected(daily_file.to_str().unwrap(), "raw_day");
    assert_rejected(
        &format!("file:{}?mode=rw", daily_file.display()),
        "raw_uri_day",
    );

    #[cfg(unix)]
    {
        let symlink = db.path.with_file_name("daily-symlink.db");
        std::os::unix::fs::symlink(&daily_file, &symlink).unwrap();
        assert_rejected(symlink.to_str().unwrap(), "raw_symlink_day");

        let hard_link = db.path.with_file_name("daily-hard-link.db");
        std::fs::hard_link(&daily_file, &hard_link).unwrap();
        assert_rejected(hard_link.to_str().unwrap(), "raw_hard_link_day");
    }

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert_eq!(rows, vec![(1,)]);
}

#[test]
fn an_unmarked_database_file_is_never_adopted_as_a_daily_partition() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts)",
    )
    .unwrap();

    let directory = partition_directory(&db);
    std::fs::create_dir_all(&directory).unwrap();
    let foreign_path = directory.join("1970-01-01.db");
    let foreign = rusqlite::Connection::open(&foreign_path).unwrap();
    foreign
        .execute_batch("CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL)")
        .unwrap();
    drop(foreign);

    let error = conn
        .prepare("SELECT * FROM events")
        .unwrap()
        .step()
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("has no native time-partition metadata"));
}

#[test]
fn a_durable_retirement_tombstone_cannot_resurrect_a_day_after_restart() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute("INSERT INTO events VALUES(1, 1)").unwrap();
    drop(conn);

    let active = partition_directory(&db).join("1970-01-01.db");
    let retired = active.with_extension("db.retired");
    std::fs::rename(&active, &retired).unwrap();

    let reopened = db.connect_limbo();
    let rows: Vec<(i64,)> = reopened.exec_rows("SELECT id FROM events");
    assert!(rows.is_empty());
    assert!(!retired.exists());
    assert!(!active.with_extension("db-wal").exists());
}

#[test]
fn an_externally_removed_daily_file_is_detached_and_recreated_cleanly() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute("INSERT INTO events VALUES(1, 1)").unwrap();

    let active = partition_directory(&db).join("1970-01-01.db");
    std::fs::remove_file(&active).unwrap();

    let hidden: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert!(hidden.is_empty());
    assert!(!active.with_extension("db-wal").exists());
    assert!(!active.with_extension("db-shm").exists());

    conn.execute("INSERT INTO events VALUES(2, 2)").unwrap();
    let recreated: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert_eq!(recreated, vec![(2,)]);
    assert!(active.exists());
}

#[test]
fn utc_boundaries_and_negative_timestamps_use_one_file_per_day_for_every_table() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, label TEXT) PARTITION BY (ts);
         CREATE TABLE frames(id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, width INTEGER) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES
            (1, -1, 'before epoch'),
            (2, 0, 'epoch'),
            (3, {}, 'last microsecond'),
            (4, {}, 'next day');
         INSERT INTO frames VALUES
            (10, -1, 1920),
            (11, {}, 3840)",
        DAY_MICROS - 1,
        DAY_MICROS,
        DAY_MICROS,
    ))
    .unwrap();

    let ordered: Vec<(i64, i64)> = conn.exec_rows("SELECT id, ts FROM events ORDER BY ts, id");
    assert_eq!(
        ordered,
        vec![(1, -1), (2, 0), (3, DAY_MICROS - 1), (4, DAY_MICROS),]
    );
    drop(conn);

    let mut files: Vec<_> = std::fs::read_dir(partition_directory(&db))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "db"))
        .collect();
    files.sort();
    assert_eq!(
        files
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .collect::<Vec<_>>(),
        vec![
            "1969-12-31.db".to_string(),
            "1970-01-01.db".to_string(),
            "1970-01-02.db".to_string(),
        ]
    );
    for file in files {
        let physical = rusqlite::Connection::open(file).unwrap();
        let table_names = physical
            .prepare(
                "SELECT name FROM sqlite_schema
                 WHERE type = 'table' AND name IN ('events', 'frames')
                 ORDER BY name",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(table_names, vec!["events", "frames"]);
    }
}

#[test]
fn composite_partial_and_expression_indexes_merge_across_days() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            camera TEXT NOT NULL,
            score INTEGER NOT NULL,
            status TEXT NOT NULL
         ) PARTITION BY (ts);
         CREATE INDEX events_order ON events(camera COLLATE NOCASE DESC, score, id);
         CREATE INDEX events_done ON events(score DESC, id) WHERE status = 'done';
         CREATE INDEX events_expression ON events(lower(camera), score DESC, id)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES
            (1, 1, 'Lobby', 20, 'done'),
            (2, {}, 'lobby', 90, 'new'),
            (3, {}, 'Gate', 70, 'done'),
            (4, {}, 'gate', 10, 'done')",
        DAY_MICROS + 1,
        DAY_MICROS * 2 + 1,
        DAY_MICROS * 3 + 1,
    ))
    .unwrap();

    let composite: Vec<(i64,)> = conn.exec_rows(
        "SELECT id FROM events INDEXED BY events_order
         WHERE camera COLLATE NOCASE >= 'gate'
         ORDER BY camera COLLATE NOCASE DESC, score, id",
    );
    assert_eq!(composite, vec![(1,), (2,), (4,), (3,)]);
    let partial: Vec<(i64,)> = conn.exec_rows(
        "SELECT id FROM events INDEXED BY events_done
         WHERE status = 'done' AND score >= 10
         ORDER BY score DESC, id",
    );
    assert_eq!(partial, vec![(3,), (1,), (4,)]);
    let expression: Vec<(i64,)> = conn.exec_rows(
        "SELECT id FROM events INDEXED BY events_expression
         WHERE lower(camera) = 'gate'
         ORDER BY score DESC, id",
    );
    assert_eq!(expression, vec![(3,), (4,)]);

    conn.execute(format!(
        "UPDATE events
         SET ts = {}, camera = 'Warehouse', score = 99, status = 'done'
         WHERE id = 2",
        DAY_MICROS * 4 + 1,
    ))
    .unwrap();
    conn.execute("DELETE FROM events WHERE id = 3").unwrap();
    let after: Vec<(i64, i64, String, i64)> = conn.exec_rows(
        "SELECT id, ts, camera, score FROM events
         WHERE status = 'done' ORDER BY score DESC, id",
    );
    assert_eq!(
        after,
        vec![
            (2, DAY_MICROS * 4 + 1, "Warehouse".to_string(), 99),
            (1, 1, "Lobby".to_string(), 20),
            (4, DAY_MICROS * 3 + 1, "gate".to_string(), 10),
        ]
    );
}

#[test]
fn global_constraints_upsert_replace_and_foreign_keys_cross_daily_files() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            camera TEXT NOT NULL,
            external_id TEXT NOT NULL,
            status TEXT NOT NULL,
            UNIQUE(camera, external_id)
         ) PARTITION BY (ts);
         CREATE TABLE details(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            event_id INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
            result TEXT
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(1, 1, 'cam-1', 'remote-7', 'received');
         INSERT INTO details VALUES(10, {}, 1, 'coarse')",
        DAY_MICROS + 1,
    ))
    .unwrap();

    let duplicate_rowid = conn.execute(format!(
        "INSERT INTO events VALUES(1, {}, 'cam-2', 'remote-8', 'duplicate')",
        DAY_MICROS * 2 + 1,
    ));
    assert!(matches!(duplicate_rowid, Err(LimboError::Constraint(_))));
    let duplicate_unique = conn.execute(format!(
        "INSERT INTO events VALUES(2, {}, 'cam-1', 'remote-7', 'duplicate')",
        DAY_MICROS * 2 + 1,
    ));
    assert!(matches!(duplicate_unique, Err(LimboError::Constraint(_))));

    conn.execute(format!(
        "INSERT INTO events VALUES(2, {}, 'cam-1', 'remote-7', 'analyzed')
         ON CONFLICT(camera, external_id) DO UPDATE SET
             ts = excluded.ts,
             status = excluded.status",
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    let upserted: Vec<(i64, i64, String)> = conn.exec_rows("SELECT id, ts, status FROM events");
    assert_eq!(
        upserted,
        vec![(1, DAY_MICROS * 2 + 1, "analyzed".to_string())]
    );

    conn.execute(format!(
        "INSERT OR REPLACE INTO events
         VALUES(3, {}, 'cam-1', 'remote-7', 'replaced')",
        DAY_MICROS * 3 + 1,
    ))
    .unwrap();
    let replaced: Vec<(i64, String)> = conn.exec_rows("SELECT id, status FROM events");
    assert_eq!(replaced, vec![(3, "replaced".to_string())]);
    let cascaded: Vec<(i64,)> = conn.exec_rows("SELECT id FROM details");
    assert!(cascaded.is_empty());
}

#[test]
fn joins_aggregates_triggers_and_main_table_writes_share_one_transaction() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE plugin_state(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
         INSERT INTO plugin_state VALUES('revision', 0);
         CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            camera TEXT NOT NULL,
            status TEXT NOT NULL
         ) PARTITION BY (ts);
         CREATE TABLE results(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            event_id INTEGER NOT NULL,
            confidence INTEGER NOT NULL
         ) PARTITION BY (ts);
         CREATE TABLE audit(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            event_id INTEGER NOT NULL,
            status TEXT NOT NULL
         ) PARTITION BY (ts);
         CREATE TRIGGER event_status_audit AFTER UPDATE OF status ON events BEGIN
             INSERT INTO audit(ts, event_id, status)
             VALUES(new.ts, new.id, new.status);
         END",
    )
    .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES
            (1, 1, 'lobby', 'received'),
            (2, {}, 'lobby', 'received'),
            (3, {}, 'gate', 'received')",
        DAY_MICROS + 1,
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    conn.execute(format!(
        "INSERT INTO results VALUES
            (10, {}, 1, 50),
            (11, {}, 1, 80),
            (12, {}, 2, 90)",
        DAY_MICROS + 2,
        DAY_MICROS * 2 + 2,
        DAY_MICROS * 3 + 2,
    ))
    .unwrap();
    conn.execute("UPDATE events SET status = 'in_progress'")
        .unwrap();
    conn.execute("UPDATE plugin_state SET value = value + 1 WHERE key = 'revision'")
        .unwrap();
    conn.execute("COMMIT").unwrap();

    let joined: Vec<(String, i64, i64)> = conn.exec_rows(
        "SELECT e.camera, count(r.id), coalesce(max(r.confidence), 0)
         FROM events e LEFT JOIN results r ON r.event_id = e.id
         GROUP BY e.camera ORDER BY e.camera",
    );
    assert_eq!(
        joined,
        vec![("gate".to_string(), 0, 0), ("lobby".to_string(), 3, 90)]
    );
    let audit: Vec<(i64, i64, String)> =
        conn.exec_rows("SELECT ts, event_id, status FROM audit ORDER BY event_id");
    assert_eq!(
        audit,
        vec![
            (1, 1, "in_progress".to_string()),
            (DAY_MICROS + 1, 2, "in_progress".to_string()),
            (DAY_MICROS * 2 + 1, 3, "in_progress".to_string()),
        ]
    );
    let revision: Vec<(i64,)> =
        conn.exec_rows("SELECT value FROM plugin_state WHERE key = 'revision'");
    assert_eq!(revision, vec![(1,)]);

    conn.execute("BEGIN").unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(4, {}, 'yard', 'temporary');
         UPDATE plugin_state SET value = 99 WHERE key = 'revision'",
        DAY_MICROS * 4 + 1,
    ))
    .unwrap();
    conn.execute("ROLLBACK").unwrap();
    let rolled_back: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events WHERE id = 4");
    assert!(rolled_back.is_empty());
    let revision: Vec<(i64,)> =
        conn.exec_rows("SELECT value FROM plugin_state WHERE key = 'revision'");
    assert_eq!(revision, vec![(1,)]);
}

#[test]
fn a_writer_that_pinned_a_day_finishes_before_retirement_collects_it() {
    let db = TempDatabase::new_empty();
    let writer = db.connect_limbo();
    let maintenance = db.connect_limbo();
    writer
        .execute(
            "CREATE TABLE events(
                id INTEGER PRIMARY KEY,
                ts INTEGER NOT NULL,
                status TEXT NOT NULL
             ) PARTITION BY (ts)",
        )
        .unwrap();

    writer.execute("BEGIN").unwrap();
    writer
        .execute("INSERT INTO events VALUES(1, 1, 'received')")
        .unwrap();
    assert!(matches!(
        maintenance.delete_time_partition(1),
        Err(LimboError::Busy)
    ));

    // The retiring day is hidden from newer statements, but the transaction
    // that already pinned it can finish all of its normal work.
    writer
        .execute(
            "INSERT INTO events VALUES(2, 2, 'in_progress');
             UPDATE events SET status = 'done' WHERE id = 1",
        )
        .unwrap();
    writer.execute("COMMIT").unwrap();

    let removed = maintenance.delete_time_partition(1).unwrap();
    assert_eq!(removed.start, 0);
    let rows: Vec<(i64,)> = maintenance.exec_rows("SELECT id FROM events");
    assert!(rows.is_empty());
}

#[test]
fn implicit_rowids_autoincrement_and_timestamp_affinity_are_global() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts INTEGER NOT NULL,
            status TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();

    conn.execute(format!(
        "INSERT INTO events(ts, status) VALUES('42', 'first');
         INSERT INTO events(ts, status) VALUES({}, 'second')",
        DAY_MICROS + 1,
    ))
    .unwrap();
    let rows: Vec<(i64, i64, String)> =
        conn.exec_rows("SELECT id, ts, status FROM events ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, 42, "first".to_string()),
            (2, DAY_MICROS + 1, "second".to_string()),
        ]
    );

    conn.delete_time_partition(DAY_MICROS + 1).unwrap();
    conn.execute(format!(
        "INSERT INTO events(ts, status) VALUES({}, 'third')",
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    let ids: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events ORDER BY id");
    assert_eq!(ids, vec![(1,), (3,)]);

    let non_integer = conn
        .execute("INSERT INTO events(ts, status) VALUES(1.5, 'invalid')")
        .unwrap_err();
    assert!(non_integer
        .to_string()
        .contains("must contain an INTEGER microsecond timestamp"));
    let missing = conn
        .execute("INSERT INTO events(ts, status) VALUES(NULL, 'invalid')")
        .unwrap_err();
    assert!(matches!(missing, LimboError::Constraint(_)));
    let unchanged: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events ORDER BY id");
    assert_eq!(unchanged, vec![(1,), (3,)]);
}

#[test]
fn an_integer_primary_key_can_be_the_partition_timestamp() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE timeline(
            ts INTEGER PRIMARY KEY,
            payload TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO timeline VALUES
            (1, 'first'),
            ({}, 'second'),
            (-1, 'before epoch')",
        DAY_MICROS + 1,
    ))
    .unwrap();
    conn.execute(format!(
        "UPDATE timeline SET ts = {}, payload = 'moved' WHERE ts = 1",
        DAY_MICROS * 3 + 1,
    ))
    .unwrap();
    conn.execute("DELETE FROM timeline WHERE ts = -1").unwrap();

    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT ts, payload FROM timeline ORDER BY ts");
    assert_eq!(
        rows,
        vec![
            (DAY_MICROS + 1, "second".to_string()),
            (DAY_MICROS * 3 + 1, "moved".to_string()),
        ]
    );
}

#[test]
fn recorder_analysis_lifecycle_supports_returning_and_blob_results() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE analyses(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            width INTEGER NOT NULL,
            height INTEGER NOT NULL,
            status TEXT NOT NULL,
            attempt INTEGER NOT NULL DEFAULT 0,
            result BLOB,
            error TEXT
         ) PARTITION BY (ts)",
    )
    .unwrap();

    let received: Vec<(i64, String)> = conn.exec_rows(
        "INSERT INTO analyses(id, ts, width, height, status)
         VALUES(7, 123, 3840, 2160, 'received')
         RETURNING id, status",
    );
    assert_eq!(received, vec![(7, "received".to_string())]);
    let started: Vec<(i64, String)> = conn.exec_rows(
        "UPDATE analyses
         SET status = 'in_progress', attempt = attempt + 1
         WHERE id = 7
         RETURNING attempt, status",
    );
    assert_eq!(started, vec![(1, "in_progress".to_string())]);
    let finished: Vec<(String, String)> = conn.exec_rows(
        "UPDATE analyses
         SET status = 'complete', result = X'01020304', error = NULL
         WHERE id = 7
         RETURNING status, hex(result)",
    );
    assert_eq!(
        finished,
        vec![("complete".to_string(), "01020304".to_string())]
    );

    conn.execute(format!(
        "INSERT INTO analyses(id, ts, width, height, status)
         VALUES(8, {}, 1920, 1080, 'received');
         UPDATE analyses
         SET status = 'timeout', attempt = 2, error = 'remote timeout'
         WHERE id = 8",
        DAY_MICROS + 123,
    ))
    .unwrap();
    let states: Vec<(i64, String, i64, String)> =
        conn.exec_rows("SELECT id, status, attempt, coalesce(error, '') FROM analyses ORDER BY id");
    assert_eq!(
        states,
        vec![
            (7, "complete".to_string(), 1, "".to_string()),
            (8, "timeout".to_string(), 2, "remote timeout".to_string()),
        ]
    );
}

#[test]
fn incremental_blob_io_uses_the_daily_file_and_pins_it_for_retention() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    let maintenance = db.connect_limbo();
    conn.execute(
        "CREATE TABLE images(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            payload BLOB NOT NULL
         ) PARTITION BY (ts);
         INSERT INTO images VALUES(1, 1, zeroblob(9000))",
    )
    .unwrap();

    let pattern: Vec<u8> = (0u16..500).map(|value| (value % 251) as u8).collect();
    let mut blob = conn.blob_open("images", "payload", 1, true).unwrap();
    blob.write(4000, &pattern).unwrap();
    let mut read_back = vec![0; pattern.len()];
    blob.read(4000, &mut read_back).unwrap();
    assert_eq!(read_back, pattern);
    assert!(matches!(
        maintenance.delete_time_partition(1),
        Err(LimboError::Busy)
    ));
    blob.close().unwrap();

    maintenance.delete_time_partition(1).unwrap();
    let rows: Vec<(i64,)> = maintenance.exec_rows("SELECT id FROM images");
    assert!(rows.is_empty());
}

#[test]
fn tables_and_indexes_added_after_daily_files_exist_are_reconciled() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            external_id TEXT NOT NULL,
            score INTEGER NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES
            (1, 1, 'remote-1', 10),
            (2, {}, 'remote-2', 20)",
        DAY_MICROS + 1,
    ))
    .unwrap();

    conn.execute("CREATE UNIQUE INDEX events_external ON events(external_id)")
        .unwrap();
    conn.execute("REINDEX events_external").unwrap();
    let indexed: Vec<(i64,)> = conn.exec_rows(
        "SELECT id FROM events INDEXED BY events_external
         WHERE external_id >= 'remote-1' ORDER BY external_id",
    );
    assert_eq!(indexed, vec![(1,), (2,)]);
    assert!(matches!(
        conn.execute(format!(
            "INSERT INTO events VALUES(3, {}, 'remote-1', 30)",
            DAY_MICROS * 2 + 1,
        )),
        Err(LimboError::Constraint(_))
    ));

    conn.execute("DROP INDEX events_external").unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(3, {}, 'remote-1', 30)",
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    assert!(matches!(
        conn.execute("CREATE UNIQUE INDEX events_external ON events(external_id)"),
        Err(LimboError::Constraint(_))
    ));
    conn.execute("DELETE FROM events WHERE id = 3").unwrap();
    conn.execute("CREATE UNIQUE INDEX events_external ON events(external_id)")
        .unwrap();

    conn.execute(
        "CREATE TABLE detections(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            event_id INTEGER NOT NULL,
            kind TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO detections VALUES(10, {}, 2, 'person')",
        DAY_MICROS + 2,
    ))
    .unwrap();

    for entry in std::fs::read_dir(partition_directory(&db)).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "db") {
            continue;
        }
        let physical = rusqlite::Connection::open(path).unwrap();
        let objects = physical
            .prepare(
                "SELECT type, name FROM sqlite_schema
                 WHERE name IN ('events', 'events_external', 'detections')
                 ORDER BY type, name",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            objects,
            vec![
                ("index".to_string(), "events_external".to_string()),
                ("table".to_string(), "detections".to_string()),
                ("table".to_string(), "events".to_string()),
            ]
        );
    }
}

#[test]
fn ctes_and_window_functions_treat_all_days_as_one_table() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            camera TEXT NOT NULL,
            score INTEGER NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES
            (1, 1, 'lobby', 10),
            (2, {}, 'lobby', 30),
            (3, {}, 'gate', 20),
            (4, {}, 'lobby', 40)",
        DAY_MICROS + 1,
        DAY_MICROS * 2 + 1,
        DAY_MICROS * 3 + 1,
    ))
    .unwrap();

    let ranked: Vec<(String, i64, i64, i64)> = conn.exec_rows(
        "WITH ranked AS (
            SELECT camera, id, score,
                   row_number() OVER (PARTITION BY camera ORDER BY ts, id) AS ordinal
            FROM events
         )
         SELECT camera, id, score, ordinal
         FROM ranked ORDER BY camera, ordinal",
    );
    assert_eq!(
        ranked,
        vec![
            ("gate".to_string(), 3, 20, 1),
            ("lobby".to_string(), 1, 10, 1),
            ("lobby".to_string(), 2, 30, 2),
            ("lobby".to_string(), 4, 40, 3),
        ]
    );
}

#[test]
fn moving_a_row_between_days_keeps_every_physical_index_consistent() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE analyses(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             camera TEXT NOT NULL,
             external_id TEXT NOT NULL,
             status TEXT NOT NULL,
             UNIQUE(camera, external_id)
         ) PARTITION BY (ts);
         CREATE INDEX analyses_status ON analyses(status, id);
         CREATE INDEX analyses_camera ON analyses(lower(camera), ts, id)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO analyses VALUES(
             1, {}, 'camera-a', 'remote-1', 'in_progress'
         );
         UPDATE analyses SET ts = {} WHERE id = 1",
        DAY_MICROS + 1,
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    drop(conn);

    for name in ["1970-01-02.db", "1970-01-03.db"] {
        let path = partition_directory(&db).join(name);
        let physical = rusqlite::Connection::open(path).unwrap();
        let integrity: String = physical
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity, "ok", "physical integrity failed for {name}");
    }
}

#[test]
fn upsert_that_moves_a_row_keeps_every_physical_index_consistent() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE analyses(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             camera TEXT NOT NULL,
             external_id TEXT NOT NULL,
             status TEXT NOT NULL,
             UNIQUE(camera, external_id)
         ) PARTITION BY (ts);
         CREATE INDEX analyses_status ON analyses(status, id)",
    )
    .unwrap();
    conn.execute(format!(
        "INSERT INTO analyses VALUES(
             1, {}, 'camera-a', 'remote-1', 'received'
         );
         INSERT INTO analyses VALUES(
             2, {}, 'camera-a', 'remote-1', 'complete'
         )
         ON CONFLICT(camera, external_id) DO UPDATE SET
             ts = excluded.ts,
             status = excluded.status",
        DAY_MICROS + 1,
        DAY_MICROS * 2 + 1,
    ))
    .unwrap();
    drop(conn);

    for name in ["1970-01-02.db", "1970-01-03.db"] {
        let path = partition_directory(&db).join(name);
        let physical = rusqlite::Connection::open(path).unwrap();
        let integrity: String = physical
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity, "ok", "physical integrity failed for {name}");
    }
}

#[test]
fn changing_interval_does_not_move_an_unchanged_timestamp_between_physical_files() {
    const HOUR: i64 = 60 * 60 * 1_000_000;

    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE analyses(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             camera TEXT NOT NULL,
             status TEXT NOT NULL
         ) PARTITION BY (ts);
         CREATE INDEX analyses_camera ON analyses(camera, id)",
    )
    .unwrap();
    conn.execute("INSERT INTO analyses VALUES(1, 1, 'camera-a', 'received')")
        .unwrap();
    conn.set_time_partition_interval_micros(HOUR).unwrap();
    conn.execute("UPDATE analyses SET status = 'complete' WHERE id = 1")
        .unwrap();

    let rows: Vec<(i64, String)> = conn.exec_rows(
        "SELECT id, status FROM analyses INDEXED BY analyses_camera ORDER BY camera, id",
    );
    assert_eq!(rows, vec![(1, "complete".to_string())]);
    drop(conn);

    let daily_path = partition_directory(&db).join("1970-01-01.db");
    let physical = rusqlite::Connection::open(daily_path).unwrap();
    let integrity: String = physical
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    assert!(!partition_directory(&db)
        .join("segment-0_3600000000.db")
        .exists());
}

#[test]
fn changing_timestamp_after_interval_change_moves_every_physical_index() {
    const HOUR: i64 = 60 * 60 * 1_000_000;

    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE analyses(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             camera TEXT NOT NULL,
             status TEXT NOT NULL
         ) PARTITION BY (ts);
         CREATE INDEX analyses_camera ON analyses(camera, id)",
    )
    .unwrap();
    conn.execute("INSERT INTO analyses VALUES(1, 1, 'camera-a', 'received')")
        .unwrap();
    conn.set_time_partition_interval_micros(HOUR).unwrap();
    conn.execute(format!(
        "UPDATE analyses SET ts = {}, status = 'complete' WHERE id = 1",
        HOUR + 1
    ))
    .unwrap();

    let rows: Vec<(i64, i64)> = conn
        .exec_rows("SELECT id, ts FROM analyses INDEXED BY analyses_camera ORDER BY camera, id");
    assert_eq!(rows, vec![(1, HOUR + 1)]);
    drop(conn);

    for name in [
        "1970-01-01.db".to_string(),
        format!("segment-{HOUR}_{}.db", 2 * HOUR),
    ] {
        let physical = rusqlite::Connection::open(partition_directory(&db).join(&name)).unwrap();
        let integrity: String = physical
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity, "ok", "physical integrity failed for {name}");
    }
}

#[test]
fn automatic_checkpointing_keeps_a_busy_daily_wal_bounded() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            status TEXT NOT NULL
         ) PARTITION BY (ts)",
    )
    .unwrap();

    // The WAL backend's default checkpoint threshold is 1000 frames. Run far
    // enough past two thresholds that a missing partition auto-checkpoint
    // would make the file grow well beyond the bound below.
    for id in 1..=2200 {
        conn.execute(format!("INSERT INTO events VALUES({id}, {id}, 'complete')"))
            .unwrap();
    }

    let daily = partition_directory(&db).join("1970-01-01.db");
    let wal_size = std::fs::metadata(daily.with_extension("db-wal"))
        .unwrap()
        .len();
    assert!(
        wal_size < 6 * 1024 * 1024,
        "daily WAL grew to {wal_size} bytes despite automatic checkpointing"
    );

    drop(conn);
    let reopened = db.connect_limbo();
    let count: Vec<(i64,)> = reopened.exec_rows("SELECT count(*) FROM events");
    assert_eq!(count, vec![(2200,)]);
}

#[test]
fn interval_changes_create_exact_ranges_without_hiding_old_files() {
    const FIFTEEN_MINUTES: i64 = 15 * 60 * 1_000_000;
    const HOUR: i64 = 60 * 60 * 1_000_000;
    const MINUTE: i64 = 60 * 1_000_000;

    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            value TEXT NOT NULL UNIQUE
         ) PARTITION BY (ts)",
    )
    .unwrap();

    conn.execute("INSERT INTO events VALUES(1, 1, 'daily')")
        .unwrap();
    conn.set_time_partition_interval_micros(FIFTEEN_MINUTES)
        .unwrap();
    conn.execute("INSERT INTO events VALUES(2, 2, 'quarter-hour')")
        .unwrap();
    conn.set_time_partition_interval_micros(HOUR).unwrap();
    conn.execute("INSERT INTO events VALUES(3, 3, 'hour')")
        .unwrap();
    conn.set_time_partition_interval_micros(MINUTE).unwrap();
    conn.execute("INSERT INTO events VALUES(4, 4, 'minute')")
        .unwrap();

    assert_eq!(conn.time_partition_interval_micros(), MINUTE);
    assert_eq!(
        conn.time_partitions().unwrap(),
        vec![
            PartitionRange {
                start: 0,
                end: MINUTE,
            },
            PartitionRange {
                start: 0,
                end: FIFTEEN_MINUTES,
            },
            PartitionRange {
                start: 0,
                end: HOUR,
            },
            PartitionRange {
                start: 0,
                end: DAY_MICROS,
            },
        ]
    );
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, value FROM events ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "daily".to_string()),
            (2, "quarter-hour".to_string()),
            (3, "hour".to_string()),
            (4, "minute".to_string()),
        ]
    );

    let duplicate = conn
        .execute("INSERT INTO events VALUES(1, 5, 'duplicate-rowid')")
        .unwrap_err();
    assert!(duplicate.to_string().contains("UNIQUE constraint failed"));

    conn.execute("UPDATE events SET value = 'updated' WHERE id = 1")
        .unwrap();
    conn.execute("DELETE FROM events WHERE id = 3").unwrap();
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, value FROM events ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "updated".to_string()),
            (2, "quarter-hour".to_string()),
            (4, "minute".to_string()),
        ]
    );

    conn.execute("BEGIN").unwrap();
    let _: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events");
    assert!(matches!(
        conn.set_time_partition_interval_micros(HOUR),
        Err(LimboError::Busy)
    ));
    conn.execute("ROLLBACK").unwrap();
    assert!(conn.set_time_partition_interval_micros(0).is_err());

    let ambiguous = conn.delete_time_partition(1).unwrap_err();
    assert!(ambiguous
        .to_string()
        .contains("multiple time partitions contain timestamp"));
    conn.delete_time_partition_range(PartitionRange {
        start: 0,
        end: FIFTEEN_MINUTES,
    })
    .unwrap();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM events ORDER BY id");
    assert_eq!(rows, vec![(1,), (4,)]);

    let directory = partition_directory(&db);
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "db")
                .then(|| entry.file_name().to_string_lossy().into_owned())
        })
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "1970-01-01.db",
            "segment-0_3600000000.db",
            "segment-0_60000000.db",
        ]
    );

    let path = db.path.clone();
    drop(conn);
    drop(db);
    let reopened = TempDatabase::new_with_existent(&path);
    let reopened = reopened.connect_limbo();
    let rows: Vec<(i64, String)> = reopened.exec_rows("SELECT id, value FROM events ORDER BY id");
    assert_eq!(
        rows,
        vec![(1, "updated".to_string()), (4, "minute".to_string())]
    );
}

const PARTITION_ENCRYPTION_KEY: &str =
    "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
type EncryptedPartitionDatabase = (Arc<dyn IO>, Arc<Database>, Arc<turso_core::Connection>);

fn open_encrypted_partition_database(
    path: &std::path::Path,
    key: &str,
) -> turso_core::Result<EncryptedPartitionDatabase> {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new()?);
    let db = Database::open_file_with_flags(
        io.clone(),
        path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new().with_encryption(true),
        Some(EncryptionOpts {
            cipher: "aegis256".to_string(),
            hexkey: key.to_string(),
        }),
        Arc::new(SqliteDialect),
    )?;
    let connection = db.connect_with_encryption(Some(EncryptionKey::from_hex_string(key)?))?;
    Ok((io, db, connection))
}

#[test]
fn encryption_covers_every_interval_file_and_survives_reopen() {
    const FIFTEEN_MINUTES: i64 = 15 * 60 * 1_000_000;
    const SECRET: &str = "partition-secret-payload-5f1c9b";

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("encrypted.db");
    let (io, db, conn) =
        open_encrypted_partition_database(&path, PARTITION_ENCRYPTION_KEY).unwrap();
    conn.execute("PRAGMA page_size = 8192").unwrap();
    conn.execute(
        "CREATE TABLE events(
            id INTEGER PRIMARY KEY,
            ts INTEGER NOT NULL,
            payload TEXT NOT NULL
         ) PARTITION BY (ts);
         CREATE TABLE recorder_state(id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
    )
    .unwrap();
    conn.execute(format!("INSERT INTO events VALUES(1, 1, '{SECRET}-daily')"))
        .unwrap();
    conn.set_time_partition_interval_micros(FIFTEEN_MINUTES)
        .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(2, 2, '{SECRET}-quarter-hour')"
    ))
    .unwrap();
    conn.execute(format!(
        "INSERT INTO events VALUES(3, {}, '{SECRET}-next-quarter-hour')",
        FIFTEEN_MINUTES + 1
    ))
    .unwrap();
    conn.execute(format!(
        "BEGIN;
         UPDATE events SET payload = '{SECRET}-daily-updated' WHERE id = 1;
         UPDATE events SET payload = '{SECRET}-next-updated' WHERE id = 3;
         INSERT INTO recorder_state VALUES(1, '{SECRET}-main');
         COMMIT"
    ))
    .unwrap();
    for completion in conn.cacheflush().unwrap() {
        io.wait_for_completion(completion).unwrap();
    }

    drop(conn);
    drop(db);
    drop(io);

    let partition_directory = path.with_file_name("encrypted.db.partitions");
    let mut files = vec![path.clone(), path.with_extension("db-wal")];
    files.extend(
        std::fs::read_dir(&partition_directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_file()),
    );
    let files: Vec<_> = files.into_iter().filter(|file| file.exists()).collect();
    assert!(
        files.iter().any(|file| file
            .file_name()
            .is_some_and(|name| name.to_string_lossy().ends_with("-wal"))),
        "encryption test did not inspect a WAL file"
    );
    for file in &files {
        let bytes = std::fs::read(file).unwrap();
        assert!(
            !bytes
                .windows(SECRET.len())
                .any(|window| window == SECRET.as_bytes()),
            "plaintext leaked into {}",
            file.display()
        );
        if file.extension().is_some_and(|extension| extension == "db") {
            assert!(
                bytes.starts_with(b"Turso"),
                "{} does not have an encrypted database header",
                file.display()
            );
        }
    }

    let (_io, db, conn) =
        open_encrypted_partition_database(&path, PARTITION_ENCRYPTION_KEY).unwrap();
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, payload FROM events ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, format!("{SECRET}-daily-updated")),
            (2, format!("{SECRET}-quarter-hour")),
            (3, format!("{SECRET}-next-updated")),
        ]
    );
    let main: Vec<(String,)> = conn.exec_rows("SELECT value FROM recorder_state");
    assert_eq!(main, vec![(format!("{SECRET}-main"),)]);
    drop(conn);
    drop(db);

    let wrong_key = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    assert!(open_encrypted_partition_database(&path, wrong_key).is_err());
}
