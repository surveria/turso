//! Native time-partitioned table storage.
//!
//! Partition ownership is database-scoped: every time range maps to one physical
//! database file, and that file contains every logical table partitioned for the
//! same range. SQL connections only pin catalog snapshots and physical handles;
//! they never own the partition catalog.

pub(crate) mod commit;
mod cursor;
#[cfg(feature = "test_helper")]
mod test_hooks;

pub(crate) use cursor::PartitionedCursor;
#[cfg(feature = "test_helper")]
pub(crate) use test_hooks::SharedPartitionTestHook;
#[cfg(feature = "test_helper")]
pub use test_hooks::{PartitionTestHook, PartitionTestPoint};

use crate::schema::{BTreeTable, Index, Schema, Table};
use crate::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
    Arc, RwLock,
};
use crate::util::{normalize_ident, quote_identifier, PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX};
use crate::{Connection, Pager};
#[cfg(feature = "fs")]
use crate::{Database, Statement};
use crate::{LimboError, Result};
use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap as HashMap;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use turso_parser::ast::{Cmd, Stmt};
use turso_parser::parser::Parser;

/// Number of microseconds in a UTC day.
pub const DAY_MICROS: i64 = 86_400_000_000;

pub(crate) const PARTITION_METADATA_TABLE: &str = "turso_time_partition_metadata";
const PARTITION_FORMAT_VERSION: i64 = 1;

const PARTITION_ACCESS_WRITER: usize = 1usize << (usize::BITS - 1);

/// Process-local gate for one logical database. Readers may merge range files
/// concurrently, while a writer excludes every other partition reader until
/// its logical transaction has committed or rolled back. This prevents the
/// sequential WAL publication of several range files from becoming visible
/// halfway through to another connection in this process.
#[derive(Debug, Default)]
pub(crate) struct PartitionAccess {
    state: AtomicUsize,
}

impl PartitionAccess {
    pub(crate) fn try_acquire(self: &Arc<Self>, write: bool) -> Option<PartitionAccessGuard> {
        if write {
            self.state
                .compare_exchange(
                    0,
                    PARTITION_ACCESS_WRITER,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .ok()?;
        } else {
            let mut current = self.state.load(Ordering::Acquire);
            loop {
                if current & PARTITION_ACCESS_WRITER != 0 || current == PARTITION_ACCESS_WRITER - 1
                {
                    return None;
                }
                match self.state.compare_exchange_weak(
                    current,
                    current + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break,
                    Err(observed) => current = observed,
                }
            }
        }
        Some(PartitionAccessGuard {
            access: self.clone(),
            write,
        })
    }
}

#[derive(Debug)]
pub(crate) struct PartitionAccessGuard {
    access: Arc<PartitionAccess>,
    write: bool,
}

impl PartitionAccessGuard {
    pub(crate) fn is_write(&self) -> bool {
        self.write
    }

    pub(crate) fn try_upgrade(&mut self) -> bool {
        if self.write {
            return true;
        }
        if self
            .access
            .state
            .compare_exchange(
                1,
                PARTITION_ACCESS_WRITER,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.write = true;
            true
        } else {
            false
        }
    }
}

impl Drop for PartitionAccessGuard {
    fn drop(&mut self) {
        if self.write {
            let previous = self.access.state.swap(0, Ordering::AcqRel);
            assert_eq!(previous, PARTITION_ACCESS_WRITER);
        } else {
            let previous = self.access.state.fetch_sub(1, Ordering::AcqRel);
            assert!(previous > 0 && previous < PARTITION_ACCESS_WRITER);
        }
    }
}

/// Database-wide physical layout for time partitions.
#[derive(Clone, Debug, PartialEq, Eq)]
struct TimePartitionConfig {
    directory: PathBuf,
    interval_micros: i64,
}

impl TimePartitionConfig {
    /// Store one SQLite database file per UTC day in `directory`.
    fn daily(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            interval_micros: DAY_MICROS,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.interval_micros <= 0 {
            return Err(LimboError::InvalidArgument(
                "time partition interval must be greater than zero microseconds".to_string(),
            ));
        }
        if self.directory.as_os_str().is_empty() {
            return Err(LimboError::InvalidArgument(
                "time partition directory must not be empty".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn range_for_timestamp(&self, timestamp_micros: i64) -> Result<PartitionRange> {
        let range_start = timestamp_micros
            .div_euclid(self.interval_micros)
            .checked_mul(self.interval_micros)
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "timestamp {timestamp_micros} overflows its partition range"
                ))
            })?;
        let range_end = range_start
            .checked_add(self.interval_micros)
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "timestamp {timestamp_micros} overflows its partition range end"
                ))
            })?;
        Ok(PartitionRange {
            start: range_start,
            end: range_end,
        })
    }

    fn path_for_range(&self, range: PartitionRange) -> Result<PathBuf> {
        Ok(self.directory.join(partition_database_file_name(range)?))
    }
}

/// Half-open timestamp range represented by one physical database file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionRange {
    pub start: i64,
    pub end: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartitionRoute {
    pub range: PartitionRange,
    /// Known timestamp of the table row that established this route. Index
    /// cursors know the physical range but cannot always recover this value.
    pub timestamp_micros: Option<i64>,
}

impl PartitionRange {
    fn validate(self) -> Result<Self> {
        if self.start >= self.end {
            return Err(LimboError::InvalidArgument(format!(
                "time partition range [{}, {}) is empty or reversed",
                self.start, self.end
            )));
        }
        Ok(self)
    }

    fn contains(self, timestamp_micros: i64) -> bool {
        self.start <= timestamp_micros && timestamp_micros < self.end
    }
}

const RANGE_FILE_PREFIX: &str = "segment-";

/// Keep the original date-only names for UTC-day files. Other ranges encode
/// both exact boundaries, so directory discovery never needs the current
/// interval setting to reconstruct historical segments.
fn partition_database_file_name(range: PartitionRange) -> Result<String> {
    range.validate()?;
    if range.end.checked_sub(range.start) == Some(DAY_MICROS)
        && range.start.rem_euclid(DAY_MICROS) == 0
    {
        let seconds = range.start.div_euclid(1_000_000);
        let micros = range.start.rem_euclid(1_000_000) as u32;
        if let Some(date) = DateTime::<Utc>::from_timestamp(seconds, micros * 1_000) {
            return Ok(format!("{}.db", date.format("%Y-%m-%d")));
        }
    }
    Ok(format!(
        "{RANGE_FILE_PREFIX}{}_{}.db",
        range.start, range.end
    ))
}

/// Parse only canonical names emitted by [`partition_database_file_name`].
/// Commit recovery also uses this parser so a manifest cannot redirect writes
/// to an arbitrary file merely because it lives in the partition directory.
pub(crate) fn parse_partition_database_file_name(file_name: &str) -> Option<PartitionRange> {
    if let Some(date_text) = file_name.strip_suffix(".db") {
        if let Ok(date) = chrono::NaiveDate::parse_from_str(date_text, "%Y-%m-%d") {
            if date.format("%Y-%m-%d").to_string() != date_text {
                return None;
            }
            let start = date
                .and_hms_opt(0, 0, 0)
                .expect("midnight is a valid time")
                .and_utc()
                .timestamp_micros();
            return start
                .checked_add(DAY_MICROS)
                .map(|end| PartitionRange { start, end });
        }
    }

    let encoded = file_name
        .strip_prefix(RANGE_FILE_PREFIX)?
        .strip_suffix(".db")?;
    let (start, end) = encoded.split_once('_')?;
    let range = PartitionRange {
        start: start.parse().ok()?,
        end: end.parse().ok()?,
    };
    if range.start >= range.end
        || format!("{RANGE_FILE_PREFIX}{}_{}.db", range.start, range.end) != file_name
    {
        return None;
    }
    Some(range)
}

/// Logical schema information needed to materialize one table in new range files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PartitionedTable {
    pub name: String,
    pub partition_column: String,
    pub partition_column_index: usize,
    pub partition_key_source: PartitionKeySource,
    pub physical_schema_sql: String,
    pub physical_index_names: Vec<String>,
    pub physical_indexes: Vec<PartitionedIndex>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PartitionedIndex {
    pub name: String,
    pub sql: String,
}

/// Location of the partitioning timestamp in a physical table key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartitionKeySource {
    /// An `INTEGER PRIMARY KEY` column is carried by the table B-tree key.
    Rowid,
    /// Ordinary columns are carried by the serialized table record.
    RecordColumn(usize),
}

impl PartitionedTable {
    fn from_btree(table: &BTreeTable) -> Option<Self> {
        let spec = table.partition_spec.as_ref()?;
        let (logical_index, column) = table
            .get_column(spec.column.as_str())
            .expect("partition column was validated while parsing the schema");
        let partition_key_source = if column.is_rowid_alias() {
            PartitionKeySource::Rowid
        } else {
            PartitionKeySource::RecordColumn(table.logical_to_physical_column(logical_index))
        };
        Some(Self {
            name: normalize_ident(&table.name),
            partition_column: normalize_ident(spec.column.as_str()),
            partition_column_index: logical_index,
            partition_key_source,
            // Physical databases use ordinary tables. Keeping PARTITION BY out of
            // their sqlite_schema entries prevents recursive partition routing.
            physical_schema_sql: table
                .physical_partition_sql()
                .expect("committed partition schema SQL was validated while loading"),
            physical_index_names: Vec::new(),
            physical_indexes: Vec::new(),
        })
    }
}

pub(crate) fn physical_index_sql(index: &Index) -> Option<String> {
    if index
        .name
        .starts_with(PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX)
    {
        return None;
    }
    // Custom index methods own opaque state outside an ordinary B-tree and are
    // rejected for partitioned tables at DDL/schema-load validation time.
    assert!(
        index.index_method.is_none(),
        "custom index method reached native partition schema materialization"
    );
    let mut sql = String::from("CREATE ");
    if index.unique {
        sql.push_str("UNIQUE ");
    }
    sql.push_str("INDEX ");
    sql.push_str(&quote_identifier(&index.name));
    sql.push_str(" ON ");
    sql.push_str(&quote_identifier(&index.table_name));
    sql.push_str(" (");
    for (position, column) in index.columns.iter().enumerate() {
        if position != 0 {
            sql.push_str(", ");
        }
        if let Some(expr) = column.expr.as_deref() {
            sql.push_str(&expr.to_string());
        } else {
            sql.push_str(&quote_identifier(&column.name));
        }
        if let Some(collation) = column.collation {
            sql.push_str(" COLLATE ");
            sql.push_str(&collation.to_string());
        }
        if column.order == turso_parser::ast::SortOrder::Desc {
            sql.push_str(" DESC");
        }
        if let Some(nulls) = column.nulls_order {
            sql.push_str(match nulls {
                turso_parser::ast::NullsOrder::First => " NULLS FIRST",
                turso_parser::ast::NullsOrder::Last => " NULLS LAST",
            });
        }
    }
    sql.push(')');
    if let Some(predicate) = index.where_clause.as_deref() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicate.to_string());
    }
    Some(sql)
}

pub(crate) fn idempotent_schema_sql(sql: &str) -> Result<String> {
    let mut parser = Parser::new(sql.as_bytes());
    let Some(Cmd::Stmt(mut statement)) = parser.next_cmd()? else {
        return Err(LimboError::InternalError(format!(
            "partition schema SQL is not a statement: {sql}"
        )));
    };
    match &mut statement {
        Stmt::CreateTable { if_not_exists, .. } | Stmt::CreateIndex { if_not_exists, .. } => {
            *if_not_exists = true
        }
        _ => {
            return Err(LimboError::InternalError(format!(
                "unsupported partition schema statement: {sql}"
            )))
        }
    }
    Ok(statement.to_string())
}

/// Normalize a physical table definition before comparing the logical schema
/// with an already materialized range database. `IF NOT EXISTS` is an
/// execution detail and must not make two otherwise identical definitions
/// compare as different.
pub(crate) fn canonical_physical_table_sql(sql: &str) -> Result<String> {
    let mut parser = Parser::new(sql.as_bytes());
    let Some(Cmd::Stmt(mut statement)) = parser.next_cmd()? else {
        return Err(LimboError::Corrupt(format!(
            "time-range database table schema is not a statement: {sql}"
        )));
    };
    match &mut statement {
        Stmt::CreateTable {
            if_not_exists,
            body,
            ..
        } => {
            *if_not_exists = false;
            if let turso_parser::ast::CreateTableBody::ColumnsAndConstraints { partition, .. } =
                body
            {
                *partition = None;
            }
        }
        _ => {
            return Err(LimboError::Corrupt(format!(
                "time-range database table schema is not CREATE TABLE: {sql}"
            )))
        }
    }
    Ok(statement.to_string())
}

/// The marker table is deliberately schema-only: its CHECK constraints carry
/// the logical database identity and exact half-open time range. This lets the
/// open path validate a range file before it mutates any user table, without a
/// second row-reading state machine.
pub(crate) fn metadata_schema_sql(logical_database: &str, range: PartitionRange) -> String {
    let logical_database = crate::util::escape_sql_string_literal(logical_database);
    format!(
        "CREATE TABLE {}(\
            format_version INTEGER NOT NULL CHECK(format_version = {PARTITION_FORMAT_VERSION}), \
            logical_database TEXT NOT NULL CHECK(logical_database = '{logical_database}'), \
            range_start INTEGER NOT NULL CHECK(range_start = {}), \
            range_end INTEGER NOT NULL CHECK(range_end = {}), \
            PRIMARY KEY(format_version)\
        ) STRICT",
        quote_identifier(PARTITION_METADATA_TABLE),
        range.start,
        range.end,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum PartitionLifecycle {
    Active = 0,
    Retiring = 1,
}

/// One database-wide range file. It may contain any number of partitioned tables.
#[derive(Debug)]
pub(crate) struct PartitionDescriptor {
    range: PartitionRange,
    path: PathBuf,
    lifecycle: AtomicU8,
    leases: AtomicUsize,
    /// False between catalog routing and creation of a brand-new range file.
    /// A concurrent directory scan must not mistake that short window for an
    /// external deletion.
    materialized: AtomicBool,
}

impl PartitionDescriptor {
    fn new(range: PartitionRange, path: PathBuf, materialized: bool) -> Self {
        Self {
            range,
            path,
            lifecycle: AtomicU8::new(PartitionLifecycle::Active as u8),
            leases: AtomicUsize::new(0),
            materialized: AtomicBool::new(materialized),
        }
    }

    pub(crate) fn range(&self) -> PartitionRange {
        self.range
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn is_retiring(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == PartitionLifecycle::Retiring as u8
    }

    pub(crate) fn lease_count(&self) -> usize {
        self.leases.load(Ordering::Acquire)
    }

    pub(crate) fn mark_materialized(&self) {
        self.materialized.store(true, Ordering::Release);
    }

    fn was_materialized(&self) -> bool {
        self.materialized.load(Ordering::Acquire)
    }

    pub(crate) fn acquire(self: &Arc<Self>) -> Option<PartitionLease> {
        if self.is_retiring() {
            return None;
        }
        self.leases.fetch_add(1, Ordering::AcqRel);
        if self.is_retiring() {
            self.leases.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(PartitionLease {
            descriptor: self.clone(),
        })
    }

    pub(crate) fn acquire_from_pinned_transaction(self: &Arc<Self>) -> PartitionLease {
        self.leases.fetch_add(1, Ordering::AcqRel);
        PartitionLease {
            descriptor: self.clone(),
        }
    }

    fn retire(&self) -> Result<()> {
        self.lifecycle
            .compare_exchange(
                PartitionLifecycle::Active as u8,
                PartitionLifecycle::Retiring as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|_| {
                LimboError::InvalidArgument(format!(
                    "partition starting at {} is already retiring",
                    self.range.start
                ))
            })
    }
}

/// Pins a range file for the lifetime of a statement or transaction snapshot.
#[derive(Debug)]
pub(crate) struct PartitionLease {
    descriptor: Arc<PartitionDescriptor>,
}

/// Per-connection physical handle for one range database. The child
/// connection is retained because it owns the pager lifecycle and the parsed
/// physical schema used to resolve table/index root pages.
pub(crate) struct PartitionHandle {
    pub descriptor: Arc<PartitionDescriptor>,
    pub connection: Arc<Connection>,
    pub pager: Arc<Pager>,
    pub schema_generation: u64,
}

impl std::fmt::Debug for PartitionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionHandle")
            .field("path", &self.descriptor.path())
            .field("schema_generation", &self.schema_generation)
            .finish_non_exhaustive()
    }
}

/// Re-entrant range-database open and schema-materialization driver.
#[cfg(feature = "fs")]
#[derive(Default)]
pub(crate) enum PartitionOpenState {
    #[default]
    Start,
    SyncDirectory {
        completion: crate::Completion,
    },
    OpenDatabase {
        descriptor: Arc<PartitionDescriptor>,
        schema_generation: u64,
        state: Box<crate::database::OpenDbAsyncState>,
        options: Box<crate::database::OpenOptions>,
    },
    InitPager {
        descriptor: Arc<PartitionDescriptor>,
        schema_generation: u64,
        db: Arc<Database>,
        fresh: bool,
        state: crate::database::InitState,
    },
    InitPageOne {
        descriptor: Arc<PartitionDescriptor>,
        schema_generation: u64,
        db: Arc<Database>,
        pager: Arc<Pager>,
    },
    PrepareSchema {
        descriptor: Arc<PartitionDescriptor>,
        schema_generation: u64,
        db: Arc<Database>,
        pager: Arc<Pager>,
        fresh: bool,
    },
    MaterializeSchema {
        descriptor: Arc<PartitionDescriptor>,
        schema_generation: u64,
        connection: Arc<Connection>,
        pager: Arc<Pager>,
        metadata_sql: String,
        statements: Vec<String>,
        statement_index: usize,
        statement: Option<Box<Statement>>,
    },
    Done,
}

#[cfg(not(feature = "fs"))]
#[derive(Default)]
pub(crate) enum PartitionOpenState {
    #[default]
    Start,
}

impl PartitionLease {
    pub(crate) fn descriptor(&self) -> &Arc<PartitionDescriptor> {
        &self.descriptor
    }
}

impl Drop for PartitionLease {
    fn drop(&mut self) {
        let previous = self.descriptor.leases.fetch_sub(1, Ordering::AcqRel);
        assert!(previous > 0, "partition lease count underflow");
    }
}

struct CatalogState {
    config: TimePartitionConfig,
    tables: HashMap<String, PartitionedTable>,
    partitions: BTreeMap<PartitionRange, Arc<PartitionDescriptor>>,
}

/// Authoritative process-local view of a logical database's partition catalog.
pub(crate) struct PartitionCatalog {
    state: RwLock<CatalogState>,
    /// Changes only when the physical table/index layout changes. Adding or
    /// removing a range file must not make already-open handles stale.
    schema_generation: AtomicU64,
    generation: AtomicU64,
}

impl std::fmt::Debug for PartitionCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.read();
        f.debug_struct("PartitionCatalog")
            .field("config", &state.config)
            .field("table_count", &state.tables.len())
            .field("partition_count", &state.partitions.len())
            .field("schema_generation", &self.schema_generation())
            .field("generation", &self.generation())
            .finish()
    }
}

impl PartitionCatalog {
    pub(crate) fn for_database_path(database_path: &str) -> Self {
        Self::new(TimePartitionConfig::daily(format!(
            "{database_path}.partitions"
        )))
        .expect("default time partition configuration must be valid")
    }

    fn new(config: TimePartitionConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            state: RwLock::new(CatalogState {
                config,
                tables: HashMap::default(),
                partitions: BTreeMap::new(),
            }),
            schema_generation: AtomicU64::new(0),
            generation: AtomicU64::new(0),
        })
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(crate) fn schema_generation(&self) -> u64 {
        self.schema_generation.load(Ordering::Acquire)
    }

    pub(crate) fn has_partitioned_tables(&self) -> bool {
        !self.state.read().tables.is_empty()
    }

    pub(crate) fn table(&self, name: &str) -> Option<PartitionedTable> {
        self.state
            .read()
            .tables
            .get(&normalize_ident(name))
            .cloned()
    }

    pub(crate) fn active_descriptors(&self) -> Vec<Arc<PartitionDescriptor>> {
        self.state
            .read()
            .partitions
            .values()
            .filter(|descriptor| !descriptor.is_retiring())
            .cloned()
            .collect()
    }

    pub(crate) fn descriptor_for_range(
        &self,
        range: PartitionRange,
    ) -> Option<Arc<PartitionDescriptor>> {
        self.state.read().partitions.get(&range).cloned()
    }

    pub(crate) fn range_for_timestamp(&self, timestamp_micros: i64) -> Result<PartitionRange> {
        self.state
            .read()
            .config
            .range_for_timestamp(timestamp_micros)
    }

    pub(crate) fn interval_micros(&self) -> i64 {
        self.state.read().config.interval_micros
    }

    pub(crate) fn set_interval_micros(&self, interval_micros: i64) -> Result<()> {
        let mut state = self.state.write();
        let mut config = state.config.clone();
        config.interval_micros = interval_micros;
        config.validate()?;
        if state.config == config {
            return Ok(());
        }
        state.config = config;
        drop(state);
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Return whether a user-supplied database path resolves inside the
    /// directory reserved for physical range databases. SQL ATTACH must never
    /// expose those files as independent databases because that would bypass
    /// global constraints, the access gate, and logical group commit.
    #[cfg(feature = "fs")]
    pub(crate) fn manages_path(&self, path: &Path) -> Result<bool> {
        fn absolute_path(path: &Path) -> Result<PathBuf> {
            if path.is_absolute() {
                Ok(path.to_path_buf())
            } else {
                Ok(std::env::current_dir()
                    .map_err(|error| crate::error::io_error(error, "resolve current directory"))?
                    .join(path))
            }
        }

        fn resolved_path(path: &Path) -> Result<PathBuf> {
            if let Ok(canonical) = std::fs::canonicalize(path) {
                return Ok(canonical);
            }
            let absolute = absolute_path(path)?;
            let Some(parent) = absolute.parent() else {
                return Ok(absolute);
            };
            let parent = std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
            Ok(absolute
                .file_name()
                .map_or(parent.clone(), |name| parent.join(name)))
        }

        let (directory, managed_paths): (PathBuf, Vec<PathBuf>) = {
            let state = self.state.read();
            (
                state.config.directory.clone(),
                state
                    .partitions
                    .values()
                    .map(|descriptor| descriptor.path().to_path_buf())
                    .collect(),
            )
        };
        if absolute_path(path)?.starts_with(absolute_path(&directory)?) {
            return Ok(true);
        }
        if resolved_path(path)?.starts_with(resolved_path(&directory)?) {
            return Ok(true);
        }

        // Canonical paths catch symbolic links but not hard links. Compare
        // file identities as well so the same range database cannot be named
        // through another directory entry outside the reserved directory.
        let path = path.to_str().ok_or_else(|| {
            LimboError::InvalidArgument("ATTACH path is not valid UTF-8".to_string())
        })?;
        let target_id = match crate::io::get_file_id(path) {
            Ok(file_id) => file_id,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => {
                return Err(crate::error::io_error(
                    error,
                    "inspect ATTACH target identity",
                ))
            }
        };
        for managed_path in managed_paths {
            let Some(managed_path) = managed_path.to_str() else {
                continue;
            };
            match crate::io::get_file_id(managed_path) {
                Ok(file_id) if file_id == target_id => return Ok(true),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(crate::error::io_error(
                        error,
                        "inspect native time-partition identity",
                    ))
                }
            }
        }
        Ok(false)
    }

    /// Replace the logical partitioned-table view after a committed schema is
    /// published. Partition descriptors are database-scoped and survive schema
    /// refreshes; table metadata follows the committed schema snapshot exactly.
    pub(crate) fn refresh_from_schema(&self, schema: &Schema) {
        let mut tables: HashMap<String, PartitionedTable> = schema
            .tables
            .iter()
            .filter_map(|(name, table)| match table.as_ref() {
                Table::BTree(table) => {
                    PartitionedTable::from_btree(table).map(|metadata| (name.clone(), metadata))
                }
                _ => None,
            })
            .collect();
        for (name, table) in &mut tables {
            let indexes: Vec<_> = schema.get_indices(name).collect();
            table.physical_index_names = indexes
                .iter()
                .map(|index| normalize_ident(&index.name))
                .collect();
            table.physical_indexes = indexes
                .into_iter()
                .filter_map(|index| {
                    physical_index_sql(index).map(|sql| PartitionedIndex {
                        name: normalize_ident(&index.name),
                        sql,
                    })
                })
                .collect();
        }

        let mut state = self.state.write();
        if state.tables == tables {
            return;
        }
        state.tables = tables;
        drop(state);
        self.schema_generation.fetch_add(1, Ordering::AcqRel);
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn register_table(&self, table: PartitionedTable) -> Result<()> {
        let key = table.name.to_ascii_lowercase();
        let mut state = self.state.write();
        match state.tables.get(&key) {
            Some(existing) if existing == &table => return Ok(()),
            Some(_) => {
                return Err(LimboError::InvalidArgument(format!(
                    "partitioned table '{}' is already registered with a different schema",
                    table.name
                )))
            }
            None => {
                state.tables.insert(key, table);
            }
        }
        drop(state);
        self.schema_generation.fetch_add(1, Ordering::AcqRel);
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    pub(crate) fn tables(&self) -> Vec<PartitionedTable> {
        self.state.read().tables.values().cloned().collect()
    }

    pub(crate) fn has_index(&self, table: &str, index: &str) -> bool {
        self.table(table).is_some_and(|table| {
            table
                .physical_index_names
                .iter()
                .any(|name| name == &normalize_ident(index))
        })
    }

    /// Reconcile the process catalog with range files currently present on
    /// disk. A disappeared file is hidden from new snapshots immediately; an
    /// older query that already leased it may finish before final collection.
    #[cfg(feature = "fs")]
    pub(crate) fn rescan_files(&self) -> Result<()> {
        if !self.has_partitioned_tables() {
            return Ok(());
        }
        let directory = self.state.read().config.directory.clone();
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => Some(entries),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(crate::error::io_error(
                    error,
                    "read time partition directory",
                ))
            }
        };
        let mut discovered = BTreeMap::new();
        let mut retired_files = Vec::new();
        for entry in entries.into_iter().flatten() {
            let entry = entry.map_err(|error| {
                crate::error::io_error(error, "read time partition directory entry")
            })?;
            let file_name = entry.file_name();
            let Some(file_name) = file_name.to_str() else {
                continue;
            };
            if let Some(active_name) = file_name.strip_suffix(".retired") {
                if parse_partition_database_file_name(active_name).is_some() {
                    retired_files.push((entry.path(), directory.join(active_name)));
                }
                continue;
            }
            let Some(range) = parse_partition_database_file_name(file_name) else {
                continue;
            };
            if let Some(existing) = discovered.insert(range, entry.path()) {
                return Err(LimboError::Corrupt(format!(
                    "time partition range [{}, {}) is represented by both '{}' and '{}'",
                    range.start,
                    range.end,
                    existing.display(),
                    file_name,
                )));
            }
        }

        if !retired_files.is_empty() {
            for (retired, active) in retired_files {
                let remove = |path: &Path| match std::fs::remove_file(path) {
                    Ok(()) => Ok(()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(error) => Err(crate::error::io_error(
                        error,
                        "remove retired time partition file",
                    )),
                };
                remove(&active.with_extension("db-wal"))?;
                remove(&active.with_extension("db-shm"))?;
                remove(&retired)?;
            }
            #[cfg(unix)]
            crate::io::sync_parent_directory_blocking(&directory.join("partition-cleanup"))?;
        }

        let mut changed = false;
        let mut state = self.state.write();
        for (&range, path) in &discovered {
            if let Some(existing) = state.partitions.get(&range) {
                existing.mark_materialized();
                if !existing.is_retiring() || existing.lease_count() != 0 {
                    continue;
                }
            }
            state.partitions.insert(
                range,
                Arc::new(PartitionDescriptor::new(range, path.clone(), true)),
            );
            changed = true;
        }

        let missing: Vec<PartitionRange> = state
            .partitions
            .iter()
            .filter_map(|(&range, _)| (!discovered.contains_key(&range)).then_some(range))
            .collect();
        let mut missing_sidecars = Vec::new();
        for range in missing {
            let descriptor = state
                .partitions
                .get(&range)
                .expect("missing descriptor was collected from this map")
                .clone();
            if !descriptor.was_materialized() {
                continue;
            }
            if !descriptor.is_retiring() {
                descriptor.retire()?;
                changed = true;
            }
            if descriptor.lease_count() == 0 {
                state.partitions.remove(&range);
                missing_sidecars.push(descriptor.path().to_path_buf());
                changed = true;
            }
        }
        drop(state);
        if !missing_sidecars.is_empty() {
            for database_path in &missing_sidecars {
                for sidecar in [
                    database_path.with_extension("db-wal"),
                    database_path.with_extension("db-shm"),
                ] {
                    match std::fs::remove_file(&sidecar) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => {
                            return Err(crate::error::io_error(
                                error,
                                "remove orphaned time partition sidecar",
                            ))
                        }
                    }
                }
            }
            #[cfg(unix)]
            crate::io::sync_parent_directory_blocking(&missing_sidecars[0])?;
        }
        if changed {
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        Ok(())
    }

    /// Resolve or register the one range file shared by all partitioned tables.
    pub(crate) fn resolve(&self, timestamp_micros: i64) -> Result<Arc<PartitionDescriptor>> {
        let config = self.state.read().config.clone();
        let range = config.range_for_timestamp(timestamp_micros)?;
        if let Some(existing) = self.state.read().partitions.get(&range) {
            if existing.is_retiring() {
                return Err(LimboError::Busy);
            }
            return Ok(existing.clone());
        }

        let path = config.path_for_range(range)?;
        let mut state = self.state.write();
        if let Some(existing) = state.partitions.get(&range) {
            if existing.is_retiring() {
                return Err(LimboError::Busy);
            }
            return Ok(existing.clone());
        }
        let descriptor = Arc::new(PartitionDescriptor::new(range, path, false));
        state.partitions.insert(range, descriptor.clone());
        drop(state);
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(descriptor)
    }

    #[cfg(test)]
    pub(crate) fn acquire(&self, range: PartitionRange) -> Result<PartitionLease> {
        let descriptor = self
            .state
            .read()
            .partitions
            .get(&range)
            .cloned()
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "no time partition has range [{}, {})",
                    range.start, range.end
                ))
            })?;
        descriptor.acquire().ok_or(LimboError::Busy)
    }

    pub(crate) fn begin_retire_timestamp(
        &self,
        timestamp_micros: i64,
    ) -> Result<Arc<PartitionDescriptor>> {
        let state = self.state.read();
        let mut matches = state
            .partitions
            .values()
            .filter(|descriptor| descriptor.range().contains(timestamp_micros));
        let descriptor = matches.next().cloned().ok_or_else(|| {
            LimboError::InvalidArgument(format!(
                "no time partition contains timestamp {timestamp_micros}"
            ))
        })?;
        if matches.next().is_some() {
            return Err(LimboError::InvalidArgument(format!(
                "multiple time partitions contain timestamp {timestamp_micros}; delete an exact PartitionRange instead"
            )));
        }
        drop(state);
        self.begin_retire_descriptor(descriptor)
    }

    pub(crate) fn begin_retire_range(
        &self,
        range: PartitionRange,
    ) -> Result<Arc<PartitionDescriptor>> {
        range.validate()?;
        let descriptor = self
            .state
            .read()
            .partitions
            .get(&range)
            .cloned()
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "no time partition has range [{}, {})",
                    range.start, range.end
                ))
            })?;
        self.begin_retire_descriptor(descriptor)
    }

    fn begin_retire_descriptor(
        &self,
        descriptor: Arc<PartitionDescriptor>,
    ) -> Result<Arc<PartitionDescriptor>> {
        if !descriptor.is_retiring() {
            descriptor.retire()?;
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        Ok(descriptor)
    }

    /// Atomically hides a partition from new snapshots. Physical removal is deferred
    /// until every lease acquired by an older snapshot has been released.
    #[cfg(test)]
    pub(crate) fn retire(&self, range: PartitionRange) -> Result<Arc<PartitionDescriptor>> {
        let descriptor = self
            .state
            .read()
            .partitions
            .get(&range)
            .cloned()
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "no time partition has range [{}, {})",
                    range.start, range.end
                ))
            })?;
        descriptor.retire()?;
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(descriptor)
    }

    pub(crate) fn finish_retire(&self, range: PartitionRange) -> Result<Arc<PartitionDescriptor>> {
        let mut state = self.state.write();
        let descriptor = state.partitions.get(&range).cloned().ok_or_else(|| {
            LimboError::InvalidArgument(format!(
                "no time partition has range [{}, {})",
                range.start, range.end
            ))
        })?;
        if !descriptor.is_retiring() {
            return Err(LimboError::InternalError(format!(
                "active time partition [{}, {}) cannot be collected",
                range.start, range.end
            )));
        }
        if descriptor.lease_count() != 0 {
            return Err(LimboError::Busy);
        }
        state.partitions.remove(&range);
        drop(state);
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(descriptor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str, column_index: usize) -> PartitionedTable {
        PartitionedTable {
            name: name.to_string(),
            partition_column: "ts".to_string(),
            partition_column_index: column_index,
            partition_key_source: PartitionKeySource::RecordColumn(column_index),
            physical_schema_sql: format!("CREATE TABLE {name}(ts INTEGER NOT NULL)"),
            physical_index_names: Vec::new(),
            physical_indexes: Vec::new(),
        }
    }

    #[test]
    fn all_tables_share_one_daily_database_file() {
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily("archive")).unwrap();
        catalog.register_table(table("motion", 1)).unwrap();
        catalog.register_table(table("plates", 3)).unwrap();

        let motion = catalog.resolve(1_756_339_200_000_000).unwrap();
        let plates = catalog.resolve(1_756_339_200_000_123).unwrap();

        assert!(Arc::ptr_eq(&motion, &plates));
        assert_eq!(motion.path(), Path::new("archive/2025-08-28.db"));
        assert_eq!(catalog.tables().len(), 2);
    }

    #[test]
    fn retiring_partition_is_hidden_until_old_snapshot_releases_it() {
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily("archive")).unwrap();
        let descriptor = catalog.resolve(1_756_339_200_000_000).unwrap();
        let range = descriptor.range();
        let lease = catalog.acquire(range).unwrap();

        catalog.retire(range).unwrap();
        assert!(matches!(catalog.acquire(range), Err(LimboError::Busy)));
        assert!(matches!(
            catalog.finish_retire(range),
            Err(LimboError::Busy)
        ));

        drop(lease);
        catalog.finish_retire(range).unwrap();
    }

    #[test]
    fn directory_scan_does_not_remove_a_day_while_its_file_is_being_created() {
        let directory = tempfile::tempdir().unwrap();
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily(directory.path())).unwrap();
        catalog.register_table(table("events", 1)).unwrap();
        let descriptor = catalog.resolve(1).unwrap();

        catalog.rescan_files().unwrap();
        assert!(Arc::ptr_eq(
            &catalog.descriptor_for_range(descriptor.range()).unwrap(),
            &descriptor
        ));

        descriptor.mark_materialized();
        catalog.rescan_files().unwrap();
        assert!(catalog.descriptor_for_range(descriptor.range()).is_none());
    }

    #[test]
    fn changing_interval_keeps_exact_historical_ranges() {
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily("archive")).unwrap();
        let daily = catalog.resolve(1).unwrap();

        catalog.set_interval_micros(15 * 60 * 1_000_000).unwrap();
        let quarter_hour = catalog.resolve(2).unwrap();
        catalog.set_interval_micros(60 * 60 * 1_000_000).unwrap();
        let hour = catalog.resolve(3).unwrap();

        assert_eq!(
            daily.range(),
            PartitionRange {
                start: 0,
                end: DAY_MICROS
            }
        );
        assert_eq!(
            quarter_hour.range(),
            PartitionRange {
                start: 0,
                end: 900_000_000
            }
        );
        assert_eq!(
            hour.range(),
            PartitionRange {
                start: 0,
                end: 3_600_000_000
            }
        );
        assert_eq!(catalog.active_descriptors().len(), 3);
        assert_eq!(daily.path(), Path::new("archive/1970-01-01.db"));
        assert_eq!(
            quarter_hour.path(),
            Path::new("archive/segment-0_900000000.db")
        );
        assert_eq!(hour.path(), Path::new("archive/segment-0_3600000000.db"));
    }

    #[test]
    fn partition_file_names_round_trip_negative_and_legacy_ranges() {
        let extreme_start = (i64::MAX.div_euclid(DAY_MICROS) - 1) * DAY_MICROS;
        for range in [
            PartitionRange {
                start: -900_000_000,
                end: 0,
            },
            PartitionRange {
                start: 0,
                end: DAY_MICROS,
            },
            PartitionRange {
                start: extreme_start,
                end: extreme_start + DAY_MICROS,
            },
        ] {
            let name = partition_database_file_name(range).unwrap();
            assert_eq!(parse_partition_database_file_name(&name), Some(range));
        }
        assert!(parse_partition_database_file_name("segment-00_1.db").is_none());
        assert!(parse_partition_database_file_name("segment-0_0.db").is_none());
    }
}
