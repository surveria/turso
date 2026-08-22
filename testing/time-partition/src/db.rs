use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use turso_core::{
    Connection, Database, Numeric, OpenOptions, PlatformIO, SqliteDialect, Value, IO,
};

pub const DAY: i64 = turso_core::DAY_MICROS;

pub fn create_work_directory(root: &Path, label: &str) -> Result<tempfile::TempDir> {
    std::fs::create_dir_all(root)
        .with_context(|| format!("create readiness work root '{}'", root.display()))?;
    tempfile::Builder::new()
        .prefix(&format!("time-partition-{label}-"))
        .tempdir_in(root)
        .with_context(|| format!("create readiness work directory in '{}'", root.display()))
}

pub struct OpenDatabase {
    pub path: PathBuf,
    pub io: Arc<dyn IO>,
    pub database: Arc<Database>,
}

impl OpenDatabase {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_options(path, OpenOptions::new(Arc::new(SqliteDialect)))
    }

    pub fn open_with_partition_paths(
        path: &Path,
        directory: &Path,
        path_template: &str,
    ) -> Result<Self> {
        Self::open_with_options(
            path,
            OpenOptions::new(Arc::new(SqliteDialect))
                .time_partition_paths(directory, path_template),
        )
    }

    fn open_with_options(path: &Path, options: OpenOptions) -> Result<Self> {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new()?);
        let path_text = path
            .to_str()
            .with_context(|| format!("database path '{}' is not UTF-8", path.display()))?;
        let database = Database::open(io.clone(), path_text, options)?;
        Ok(Self {
            path: path.to_path_buf(),
            io,
            database,
        })
    }

    pub fn connect(&self) -> Result<Arc<Connection>> {
        Ok(self.database.connect()?)
    }
}

pub fn create_recorder_schema(conn: &Arc<Connection>, partitioned: bool) -> Result<()> {
    let suffix = if partitioned {
        " PARTITION BY (ts)"
    } else {
        ""
    };
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute(format!(
        "CREATE TABLE plugin_state(
             key TEXT PRIMARY KEY,
             value INTEGER NOT NULL
         );
         INSERT INTO plugin_state VALUES('revision', 0);
         CREATE TABLE analyses(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             camera TEXT NOT NULL,
             external_id TEXT NOT NULL,
             status TEXT NOT NULL CHECK(status IN (
                 'received', 'in_progress', 'coarse', 'complete', 'error', 'timeout'
             )),
             attempt INTEGER NOT NULL DEFAULT 0,
             score INTEGER NOT NULL DEFAULT 0,
             payload BLOB,
             note TEXT,
             UNIQUE(camera, external_id)
         ){suffix};
         CREATE TABLE detections(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             analysis_id INTEGER NOT NULL REFERENCES analyses(id) ON DELETE CASCADE,
             kind TEXT NOT NULL,
             confidence INTEGER NOT NULL CHECK(confidence BETWEEN 0 AND 1000)
         ){suffix};
         CREATE TABLE audit(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             analysis_id INTEGER NOT NULL REFERENCES analyses(id) ON DELETE CASCADE,
             attempt INTEGER NOT NULL,
             status TEXT NOT NULL
         ){suffix};
         CREATE INDEX analyses_timeline
             ON analyses(camera COLLATE NOCASE, ts DESC, id);
         CREATE INDEX analyses_status_score
             ON analyses(status, score DESC, id);
         CREATE INDEX analyses_camera_expression
             ON analyses(lower(camera), ts, id);
         CREATE INDEX detections_analysis
             ON detections(analysis_id, confidence DESC, id);
         CREATE TRIGGER analyses_status_audit
         AFTER UPDATE OF status ON analyses
         WHEN old.status <> new.status
         BEGIN
             INSERT INTO audit(ts, analysis_id, attempt, status)
             VALUES(new.ts, new.id, new.attempt, new.status);
             UPDATE plugin_state SET value = value + 1 WHERE key = 'revision';
         END"
    ))?;
    Ok(())
}

pub fn query_rows(conn: &Arc<Connection>, sql: &str) -> Result<Vec<Vec<String>>> {
    let mut statement = conn
        .query(sql)?
        .with_context(|| format!("query contains no statement: {sql}"))?;
    let rows = statement.run_collect_rows()?;
    Ok(rows
        .iter()
        .map(|row| row.iter().map(canonical_value).collect())
        .collect())
}

pub fn query_i64(conn: &Arc<Connection>, sql: &str) -> Result<i64> {
    let mut statement = conn
        .query(sql)?
        .with_context(|| format!("query contains no statement: {sql}"))?;
    let rows = statement.run_collect_rows()?;
    ensure!(
        rows.len() == 1 && rows[0].len() == 1,
        "expected one scalar row from {sql}"
    );
    match &rows[0][0] {
        Value::Numeric(Numeric::Integer(value)) => Ok(*value),
        value => anyhow::bail!("expected integer from {sql}, got {value:?}"),
    }
}

fn canonical_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Numeric(Numeric::Integer(value)) => format!("integer:{value}"),
        Value::Numeric(Numeric::Float(value)) => {
            format!("float:{:016x}", f64::from(*value).to_bits())
        }
        Value::Text(value) => format!("text:{:?}", value.as_str()),
        Value::Blob(value) => {
            let mut result = String::with_capacity(5 + value.len() * 2);
            result.push_str("blob:");
            for byte in value.iter() {
                use std::fmt::Write;
                write!(&mut result, "{byte:02x}").expect("writing to a String cannot fail");
            }
            result
        }
    }
}

pub fn logical_snapshot(conn: &Arc<Connection>) -> Result<Vec<Vec<Vec<String>>>> {
    [
        "SELECT key, value FROM plugin_state ORDER BY key",
        "SELECT id, ts, camera, external_id, status, attempt, score, payload, note
         FROM analyses ORDER BY id",
        "SELECT id, ts, analysis_id, kind, confidence FROM detections ORDER BY id",
        "SELECT id, ts, analysis_id, attempt, status FROM audit ORDER BY id",
    ]
    .iter()
    .map(|sql| query_rows(conn, sql))
    .collect()
}

pub fn complex_probe(conn: &Arc<Connection>, variant: u64) -> Result<Vec<Vec<String>>> {
    let sql = match variant % 5 {
        0 => {
            "SELECT a.camera, count(d.id), coalesce(max(d.confidence), 0),
                    coalesce(sum(a.score), 0)
             FROM analyses AS a
             LEFT JOIN detections AS d ON d.analysis_id = a.id
             GROUP BY a.camera COLLATE NOCASE
             ORDER BY lower(a.camera)"
        }
        1 => {
            "WITH ranked AS (
                 SELECT camera, id, status, score,
                        row_number() OVER (
                            PARTITION BY camera ORDER BY score DESC, ts, id
                        ) AS ordinal
                 FROM analyses
             )
             SELECT lower(camera), id, status, score, ordinal
             FROM ranked WHERE ordinal <= 3
             ORDER BY lower(camera), ordinal, id"
        }
        2 => {
            "SELECT id, printf('%s:%d', upper(status), attempt),
                    length(coalesce(note, '')), hex(coalesce(payload, X''))
             FROM analyses
             WHERE lower(camera) >= 'camera-0'
             ORDER BY camera COLLATE NOCASE, ts DESC, id"
        }
        3 => {
            "SELECT a.id, a.status,
                    (SELECT count(*) FROM detections d WHERE d.analysis_id = a.id),
                    EXISTS(SELECT 1 FROM audit x WHERE x.analysis_id = a.id)
             FROM analyses a
             WHERE a.score >= (SELECT coalesce(avg(score), 0) FROM analyses)
             ORDER BY a.id"
        }
        _ => {
            "SELECT status, count(*), min(ts), max(ts),
                    total(score), group_concat(id, ',')
             FROM analyses
             GROUP BY status ORDER BY status"
        }
    };
    query_rows(conn, sql)
}

pub fn assert_recorder_invariants(conn: &Arc<Connection>) -> Result<()> {
    let invalid_status = query_i64(
        conn,
        "SELECT count(*) FROM analyses
         WHERE status NOT IN ('received','in_progress','coarse','complete','error','timeout')",
    )?;
    ensure!(
        invalid_status == 0,
        "found {invalid_status} invalid statuses"
    );

    let duplicate_ids = query_i64(conn, "SELECT count(*) - count(DISTINCT id) FROM analyses")?;
    ensure!(
        duplicate_ids == 0,
        "analysis primary keys are not globally unique"
    );

    let orphan_detections = query_i64(
        conn,
        "SELECT count(*) FROM detections d
         LEFT JOIN analyses a ON a.id = d.analysis_id
         WHERE a.id IS NULL",
    )?;
    ensure!(
        orphan_detections == 0,
        "found {orphan_detections} orphan detections"
    );

    let bad_audit = query_i64(
        conn,
        "SELECT count(*) FROM audit x
         LEFT JOIN analyses a ON a.id = x.analysis_id
         WHERE a.id IS NULL OR x.attempt < 0",
    )?;
    ensure!(bad_audit == 0, "found {bad_audit} invalid audit rows");

    let revision = query_i64(
        conn,
        "SELECT value FROM plugin_state WHERE key = 'revision'",
    )?;
    let audit_count = query_i64(conn, "SELECT count(*) FROM audit")?;
    ensure!(
        revision >= audit_count,
        "main-file revision {revision} is behind {audit_count} live audit rows"
    );
    Ok(())
}

pub fn assert_physical_integrity(database_path: &Path) -> Result<usize> {
    assert_physical_integrity_in(database_path, &partition_directory(database_path))
}

pub fn assert_physical_integrity_in(database_path: &Path, partition_root: &Path) -> Result<usize> {
    let mut paths = vec![database_path.to_path_buf()];
    let mut directories = vec![partition_root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        if !directory.exists() {
            continue;
        }
        for entry in std::fs::read_dir(&directory)
            .with_context(|| format!("read '{}'", directory.display()))?
        {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                directories.push(entry.path());
            } else if entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "db")
            {
                paths.push(entry.path());
            }
        }
    }
    paths.sort();
    for path in &paths {
        let connection = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .with_context(|| format!("open physical SQLite file '{}'", path.display()))?;
        // The logical main schema contains Turso's `PARTITION BY` extension,
        // which stock SQLite cannot parse. writable_schema makes SQLite skip
        // semantic schema parsing while integrity_check still walks every
        // physical B-tree and freelist page.
        connection
            .pragma_update(None, "writable_schema", "ON")
            .with_context(|| format!("enable raw schema inspection '{}'", path.display()))?;
        let result: String = connection
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .with_context(|| format!("integrity_check '{}'", path.display()))?;
        ensure!(
            result == "ok",
            "'{}' integrity_check: {result}",
            path.display()
        );
    }
    Ok(paths.len())
}

pub fn partition_directory(database_path: &Path) -> PathBuf {
    database_path.with_file_name(format!(
        "{}.partitions",
        database_path
            .file_name()
            .expect("database path has a file name")
            .to_string_lossy()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workload_directory_is_created_on_the_requested_filesystem_path() {
        let root = tempfile::tempdir().unwrap();
        let directory = create_work_directory(root.path(), "placement").unwrap();
        assert!(directory.path().starts_with(root.path()));
    }
}
