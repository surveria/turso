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
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use turso_parser::ast::{Cmd, Stmt};
use turso_parser::parser::Parser;

/// Number of microseconds in a UTC day.
pub const DAY_MICROS: i64 = 86_400_000_000;
const HOUR_MICROS: i64 = 3_600_000_000;
const MINUTE_MICROS: i64 = 60_000_000;
const SECOND_MICROS: i64 = 1_000_000;
const MILLISECOND_MICROS: i64 = 1_000;

const EXPLICIT_DURATION_PLACEHOLDERS: [(&str, i64, &str); 4] = [
    ("{range_duration_seconds}", SECOND_MICROS, "seconds"),
    ("{range_duration_minutes}", MINUTE_MICROS, "minutes"),
    ("{range_duration_hours}", HOUR_MICROS, "hours"),
    ("{range_duration_days}", DAY_MICROS, "days"),
];

pub(crate) const PARTITION_METADATA_TABLE: &str = "turso_time_partition_metadata";
const PARTITION_FORMAT_VERSION: i64 = 1;
pub(crate) const DEFAULT_PARTITION_PATH_TEMPLATE: &str = "{partition}";
const PARTITION_SIDECAR_SUFFIX: &str = ".tpartition";
const PARTITION_SIDECAR_MAGIC: &str = "TURSO_TIME_PARTITION_V1";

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
    path_template: PartitionPathTemplate,
}

/// Immutable path policy used before the partition catalog has scanned disk.
/// Commit recovery must prove every participant path against this policy before
/// it opens a WAL for writing.
#[derive(Clone, Debug)]
pub(crate) struct PartitionRecoveryPaths {
    config: TimePartitionConfig,
}

impl PartitionRecoveryPaths {
    pub(crate) fn wal_path_for_range(&self, range: PartitionRange) -> Result<PathBuf> {
        Ok(append_path_suffix(
            &self.config.path_for_range(range)?,
            "-wal",
        ))
    }

    pub(crate) fn is_legacy_default_for(&self, database_path: &str) -> bool {
        self.config.directory == PathBuf::from(format!("{database_path}.partitions"))
            && self.config.path_template.source == DEFAULT_PARTITION_PATH_TEMPLATE
    }
}

impl TimePartitionConfig {
    /// Store one SQLite database file per UTC day in `directory`.
    fn daily(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            interval_micros: DAY_MICROS,
            path_template: PartitionPathTemplate::new(DEFAULT_PARTITION_PATH_TEMPLATE)
                .expect("default partition path template must be valid"),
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
        self.path_template.validate()?;
        self.path_template.validate_interval(self.interval_micros)?;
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
        Ok(self.directory.join(self.path_template.render(range)?))
    }
}

/// Relative path mask used for one physical time-range database.
///
/// `{date}` is the UTC date at the start of the range. `{range_suffix}` is
/// empty for an aligned UTC day and contains exact boundaries for every other
/// range. Thus `{date}/camera-17/data{range_suffix}.db` produces a friendly
/// daily path while remaining safe if the interval later changes. `{timestamp}`
/// is the signed Unix timestamp in whole UTC seconds, while duration fields
/// describe `range_end - range_start`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PartitionPathTemplate {
    source: String,
}

impl PartitionPathTemplate {
    fn new(source: impl Into<String>) -> Result<Self> {
        let template = Self {
            source: source.into(),
        };
        template.validate()?;
        Ok(template)
    }

    fn validate(&self) -> Result<()> {
        if self.source.is_empty() {
            return Err(LimboError::InvalidArgument(
                "time partition path template must not be empty".to_string(),
            ));
        }
        let allowed = [
            "{partition}",
            "{date}",
            "{year}",
            "{month}",
            "{day}",
            "{hour}",
            "{minute}",
            "{second}",
            "{range_start}",
            "{range_end}",
            "{range_suffix}",
            "{timestamp}",
            "{range_duration}",
            "{range_duration_seconds}",
            "{range_duration_minutes}",
            "{range_duration_hours}",
            "{range_duration_days}",
        ];
        let mut rest = self.source.as_str();
        while let Some(next_brace) = rest.find(['{', '}']) {
            if rest.as_bytes()[next_brace] == b'}' {
                return Err(LimboError::InvalidArgument(format!(
                    "time partition path template '{}' has an unmatched closing brace",
                    self.source
                )));
            }
            let after_open = &rest[next_brace..];
            let Some(close) = after_open.find('}') else {
                return Err(LimboError::InvalidArgument(format!(
                    "time partition path template '{}' has an unclosed placeholder",
                    self.source
                )));
            };
            let placeholder = &after_open[..=close];
            if !allowed.contains(&placeholder) {
                return Err(LimboError::InvalidArgument(format!(
                    "unknown time partition path placeholder '{placeholder}'"
                )));
            }
            rest = &after_open[close + 1..];
        }

        if !self.has_exact_range_identity() && !self.has_timestamp_duration_identity() {
            return Err(LimboError::InvalidArgument(
                "time partition path template must contain {partition}, both {range_start} and {range_end}, a UTC date plus {range_suffix}, or {timestamp} plus a duration so interval changes cannot reuse a path"
                    .to_string(),
            ));
        }

        for range in [
            PartitionRange {
                start: 0,
                end: DAY_MICROS,
            },
            PartitionRange {
                start: 0,
                end: 2 * DAY_MICROS,
            },
        ] {
            let rendered = self.render_unchecked(range)?;
            validate_relative_partition_path(&rendered)?;
        }
        Ok(())
    }

    fn has_exact_range_identity(&self) -> bool {
        let exact_boundaries =
            self.source.contains("{range_start}") && self.source.contains("{range_end}");
        let friendly_unique = self.source.contains("{range_suffix}")
            && (self.source.contains("{date}")
                || (self.source.contains("{year}")
                    && self.source.contains("{month}")
                    && self.source.contains("{day}")));
        self.source.contains("{partition}") || exact_boundaries || friendly_unique
    }

    fn has_timestamp_duration_identity(&self) -> bool {
        self.source.contains("{timestamp}")
            && (self.source.contains("{range_duration}")
                || EXPLICIT_DURATION_PLACEHOLDERS
                    .iter()
                    .any(|(placeholder, _, _)| self.source.contains(placeholder)))
    }

    fn validate_interval(&self, interval_micros: i64) -> Result<()> {
        if !self.has_exact_range_identity()
            && self.has_timestamp_duration_identity()
            && interval_micros % SECOND_MICROS != 0
        {
            return Err(LimboError::InvalidArgument(format!(
                "time partition interval {interval_micros} microseconds must be a whole number of seconds when {{timestamp}} provides the range identity"
            )));
        }
        for (placeholder, unit_micros, unit_name) in EXPLICIT_DURATION_PLACEHOLDERS {
            if self.source.contains(placeholder) && interval_micros % unit_micros != 0 {
                return Err(LimboError::InvalidArgument(format!(
                    "time partition interval {interval_micros} microseconds is not a whole number of {unit_name} required by {placeholder}"
                )));
            }
        }
        Ok(())
    }

    fn render(&self, range: PartitionRange) -> Result<PathBuf> {
        range.validate()?;
        self.validate_range(range)?;
        let rendered = self.render_unchecked(range)?;
        validate_relative_partition_path(&rendered)?;
        Ok(rendered)
    }

    fn validate_range(&self, range: PartitionRange) -> Result<()> {
        let duration_micros = range_duration_micros(range)?;
        if !self.has_exact_range_identity()
            && self.has_timestamp_duration_identity()
            && (range.start % SECOND_MICROS != 0 || duration_micros % SECOND_MICROS != 0)
        {
            return Err(LimboError::InvalidArgument(format!(
                "time partition range [{}, {}) must start on a whole UTC second and span whole seconds when {{timestamp}} provides the range identity",
                range.start, range.end
            )));
        }
        for (placeholder, unit_micros, unit_name) in EXPLICIT_DURATION_PLACEHOLDERS {
            if self.source.contains(placeholder) && duration_micros % unit_micros != 0 {
                return Err(LimboError::InvalidArgument(format!(
                    "time partition range [{}, {}) is not a whole number of {unit_name} required by {placeholder}",
                    range.start, range.end
                )));
            }
        }
        Ok(())
    }

    /// Fast lexical filter used before reading sidecars in a shared root. It
    /// deliberately accepts more paths than `render`, then exact range
    /// rendering narrows the result after the sidecar has been parsed.
    fn could_render_path(&self, path: &Path) -> bool {
        let template_components = Path::new(&self.source).components().collect::<Vec<_>>();
        let path_components = path.components().collect::<Vec<_>>();
        template_components.len() == path_components.len()
            && template_components
                .iter()
                .zip(path_components)
                .all(|(template, candidate)| match (template, candidate) {
                    (Component::Normal(template), Component::Normal(candidate)) => template
                        .to_str()
                        .zip(candidate.to_str())
                        .is_some_and(|(template, candidate)| {
                            path_component_matches_template(template, candidate)
                        }),
                    _ => false,
                })
    }

    fn render_unchecked(&self, range: PartitionRange) -> Result<PathBuf> {
        let duration_micros = range_duration_micros(range)?;
        let is_utc_day = duration_micros == DAY_MICROS && range.start.rem_euclid(DAY_MICROS) == 0;
        let range_suffix = if is_utc_day {
            String::new()
        } else {
            format!("-segment-{}_{}", range.start, range.end)
        };
        let partition = partition_database_file_name(range)?;
        let timestamp = range.start.div_euclid(SECOND_MICROS).to_string();
        let mut rendered = self.source.clone();
        for (placeholder, value) in [
            ("{partition}", partition),
            ("{range_start}", range.start.to_string()),
            ("{range_end}", range.end.to_string()),
            ("{range_suffix}", range_suffix),
            ("{timestamp}", timestamp),
            ("{range_duration}", compact_range_duration(duration_micros)),
        ] {
            rendered = rendered.replace(placeholder, &value);
        }
        for (placeholder, unit_micros, _) in EXPLICIT_DURATION_PLACEHOLDERS {
            if rendered.contains(placeholder) {
                rendered =
                    rendered.replace(placeholder, &(duration_micros / unit_micros).to_string());
            }
        }
        let calendar_placeholders = [
            "{date}", "{year}", "{month}", "{day}", "{hour}", "{minute}", "{second}",
        ];
        if calendar_placeholders
            .iter()
            .any(|placeholder| rendered.contains(placeholder))
        {
            let seconds = range.start.div_euclid(SECOND_MICROS);
            let micros = range.start.rem_euclid(SECOND_MICROS) as u32;
            let start =
                DateTime::<Utc>::from_timestamp(seconds, micros * 1_000).ok_or_else(|| {
                    LimboError::InvalidArgument(format!(
                        "time partition range start {} cannot be formatted as a UTC date",
                        range.start
                    ))
                })?;
            for (placeholder, value) in [
                ("{date}", start.format("%Y-%m-%d").to_string()),
                ("{year}", start.format("%Y").to_string()),
                ("{month}", start.format("%m").to_string()),
                ("{day}", start.format("%d").to_string()),
                ("{hour}", start.format("%H").to_string()),
                ("{minute}", start.format("%M").to_string()),
                ("{second}", start.format("%S").to_string()),
            ] {
                rendered = rendered.replace(placeholder, &value);
            }
        }
        Ok(PathBuf::from(rendered))
    }
}

fn range_duration_micros(range: PartitionRange) -> Result<i64> {
    range.end.checked_sub(range.start).ok_or_else(|| {
        LimboError::InvalidArgument(format!(
            "time partition range [{}, {}) duration overflows microseconds",
            range.start, range.end
        ))
    })
}

fn compact_range_duration(duration_micros: i64) -> String {
    for (unit_micros, suffix) in [
        (DAY_MICROS, "d"),
        (HOUR_MICROS, "h"),
        (MINUTE_MICROS, "m"),
        (SECOND_MICROS, "s"),
        (MILLISECOND_MICROS, "ms"),
    ] {
        if duration_micros % unit_micros == 0 {
            return format!("{}{suffix}", duration_micros / unit_micros);
        }
    }
    format!("{duration_micros}us")
}

fn path_component_matches_template(template: &str, candidate: &str) -> bool {
    let Some(first_open) = template.find('{') else {
        return template == candidate;
    };
    if !candidate.starts_with(&template[..first_open]) {
        return false;
    }

    let mut candidate_cursor = first_open;
    let mut rest = &template[first_open..];
    loop {
        let Some(close) = rest.find('}') else {
            return false;
        };
        rest = &rest[close + 1..];
        let Some(next_open) = rest.find('{') else {
            return candidate[candidate_cursor..].ends_with(rest);
        };
        let literal = &rest[..next_open];
        let Some(found) = candidate[candidate_cursor..].find(literal) else {
            return false;
        };
        candidate_cursor += found + literal.len();
        rest = &rest[next_open..];
    }
}

fn validate_relative_partition_path(path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() || path.is_absolute() {
        return Err(LimboError::InvalidArgument(format!(
            "time partition path '{}' must be a non-empty relative path",
            path.display()
        )));
    }
    if !path
        .components()
        .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(LimboError::InvalidArgument(format!(
            "time partition path '{}' must not contain '.', '..', a root, or a platform prefix",
            path.display()
        )));
    }
    Ok(())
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

pub(crate) fn partition_sidecar_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(PARTITION_SIDECAR_SUFFIX);
    PathBuf::from(path)
}

pub(crate) fn partition_sidecar_bytes(range: PartitionRange) -> Vec<u8> {
    format!(
        "{PARTITION_SIDECAR_MAGIC}\n{}\n{}\n",
        range.start, range.end
    )
    .into_bytes()
}

fn parse_partition_sidecar(bytes: &[u8]) -> Option<PartitionRange> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut lines = text.lines();
    if lines.next()? != PARTITION_SIDECAR_MAGIC {
        return None;
    }
    let range = PartitionRange {
        start: lines.next()?.parse().ok()?,
        end: lines.next()?.parse().ok()?,
    };
    if lines.next().is_some()
        || range.start >= range.end
        || partition_sidecar_bytes(range).as_slice() != bytes
    {
        return None;
    }
    Some(range)
}

fn append_path_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut output = path.as_os_str().to_os_string();
    output.push(suffix);
    PathBuf::from(output)
}

#[cfg(feature = "fs")]
fn insert_discovered_partition(
    discovered: &mut BTreeMap<PartitionRange, (PathBuf, bool)>,
    range: PartitionRange,
    path: PathBuf,
    has_sidecar: bool,
) -> Result<()> {
    if let Some((existing, existing_has_sidecar)) = discovered.get_mut(&range) {
        if *existing == path {
            *existing_has_sidecar |= has_sidecar;
            return Ok(());
        }
        return Err(LimboError::Corrupt(format!(
            "time partition range [{}, {}) is represented by both '{}' and '{}'",
            range.start,
            range.end,
            existing.display(),
            path.display()
        )));
    }
    discovered.insert(range, (path, has_sidecar));
    Ok(())
}

#[cfg(feature = "fs")]
fn remove_file_if_present_blocking(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(crate::error::io_error(error, "remove time partition file")),
    }
}

#[cfg(feature = "fs")]
pub(crate) fn remove_file_family_blocking(path: &Path) -> Result<()> {
    remove_file_if_present_blocking(path)?;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let Some(base_name) = path.file_name().and_then(|name| name.to_str()) else {
        return Ok(());
    };
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(crate::error::io_error(
                error,
                "read time partition file chunk directory",
            ))
        }
    };
    let prefix = format!("{base_name}.");
    let mut chunks = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| {
            crate::error::io_error(error, "read time partition file chunk entry")
        })?;
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Some(suffix) = name.strip_prefix(&prefix) else {
            continue;
        };
        if suffix.len() < 3 || !suffix.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let Ok(index) = suffix.parse::<usize>() else {
            continue;
        };
        if index == 0 || index > 999_999 || format!("{index:03}") != suffix {
            continue;
        }
        chunks.push((index, entry.path()));
    }
    chunks.sort_by_key(|(index, _)| std::cmp::Reverse(*index));
    for (_, chunk) in chunks {
        remove_file_if_present_blocking(&chunk)?;
    }
    Ok(())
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
    sidecar_materialized: AtomicBool,
}

impl PartitionDescriptor {
    fn new(
        range: PartitionRange,
        path: PathBuf,
        materialized: bool,
        sidecar_materialized: bool,
    ) -> Self {
        Self {
            range,
            path,
            lifecycle: AtomicU8::new(PartitionLifecycle::Active as u8),
            leases: AtomicUsize::new(0),
            materialized: AtomicBool::new(materialized),
            sidecar_materialized: AtomicBool::new(sidecar_materialized),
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

    pub(crate) fn mark_sidecar_materialized(&self) {
        self.sidecar_materialized.store(true, Ordering::Release);
    }

    pub(crate) fn has_sidecar(&self) -> bool {
        self.sidecar_materialized.load(Ordering::Acquire)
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
    SyncDirectories {
        paths: Vec<String>,
        index: usize,
        completion: Option<crate::Completion>,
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
    PublishSidecar {
        descriptor: Arc<PartitionDescriptor>,
        schema_generation: u64,
        connection: Arc<Connection>,
        pager: Arc<Pager>,
        publish: Box<PartitionSidecarPublish>,
    },
    Done,
}

#[cfg(feature = "fs")]
pub(crate) struct PartitionSidecarPublish {
    pub(crate) path: String,
    pub(crate) temporary_path: String,
    pub(crate) buffer: Arc<crate::Buffer>,
    pub(crate) file: Option<Arc<dyn crate::File>>,
    pub(crate) phase: PartitionSidecarPublishPhase,
}

#[cfg(feature = "fs")]
#[derive(Default)]
pub(crate) enum PartitionSidecarPublishPhase {
    #[default]
    Start,
    Truncating(crate::Completion),
    Writing(crate::Completion),
    Syncing(crate::Completion),
    Renaming,
    Renamed,
    SyncingDirectory(crate::Completion),
    Done,
}

#[cfg(feature = "fs")]
impl PartitionSidecarPublish {
    pub(crate) fn new(descriptor: &PartitionDescriptor) -> Result<Self> {
        let path = partition_sidecar_path(descriptor.path());
        let path = path.to_str().ok_or_else(|| {
            LimboError::InvalidArgument(
                "time partition sidecar path is not valid UTF-8".to_string(),
            )
        })?;
        Ok(Self {
            path: path.to_string(),
            temporary_path: format!("{path}.tmp"),
            buffer: Arc::new(crate::Buffer::new(partition_sidecar_bytes(
                descriptor.range(),
            ))),
            file: None,
            phase: PartitionSidecarPublishPhase::Start,
        })
    }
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
    paths_explicitly_configured: bool,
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
                paths_explicitly_configured: false,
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

    pub(crate) fn configure_paths(
        &self,
        directory: impl Into<PathBuf>,
        path_template: &str,
    ) -> Result<()> {
        let mut state = self.state.write();
        let mut config = state.config.clone();
        config.directory = directory.into();
        config.path_template = PartitionPathTemplate::new(path_template)?;
        config.validate()?;
        if state.config == config {
            state.paths_explicitly_configured = true;
            return Ok(());
        }
        if state.paths_explicitly_configured {
            return Err(LimboError::InvalidArgument(
                "time partition directory and path template are already configured for this database"
                    .to_string(),
            ));
        }
        if !state.partitions.is_empty() {
            return Err(LimboError::InvalidArgument(
                "time partition directory and path template must be configured before any range file is loaded"
                    .to_string(),
            ));
        }
        state.config = config;
        state.paths_explicitly_configured = true;
        drop(state);
        self.generation.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    pub(crate) fn path_configuration(&self) -> (PathBuf, String) {
        let state = self.state.read();
        (
            state.config.directory.clone(),
            state.config.path_template.source.clone(),
        )
    }

    pub(crate) fn recovery_paths(&self) -> PartitionRecoveryPaths {
        PartitionRecoveryPaths {
            config: self.state.read().config.clone(),
        }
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
        let config = self.state.read().config.clone();
        let directory = config.directory.clone();
        let mut discovered: BTreeMap<PartitionRange, (PathBuf, bool)> = BTreeMap::new();
        let mut retired_files = Vec::new();
        let mut orphaned_sidecars = Vec::new();
        let allow_legacy_root_files =
            config.path_template.source == DEFAULT_PARTITION_PATH_TEMPLATE;
        let mut directories = vec![(directory.clone(), true)];
        while let Some((scan_directory, is_root)) = directories.pop() {
            let entries = match std::fs::read_dir(&scan_directory) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(crate::error::io_error(
                        error,
                        "read time partition directory",
                    ))
                }
            };
            for entry in entries {
                let entry = entry.map_err(|error| {
                    crate::error::io_error(error, "read time partition directory entry")
                })?;
                let file_type = entry.file_type().map_err(|error| {
                    crate::error::io_error(error, "inspect time partition directory entry")
                })?;
                if file_type.is_dir() {
                    directories.push((entry.path(), false));
                    continue;
                }
                if !file_type.is_file() {
                    continue;
                }
                let file_name = entry.file_name();
                let Some(file_name) = file_name.to_str() else {
                    continue;
                };

                let retired_sidecar_suffix = format!("{PARTITION_SIDECAR_SUFFIX}.retired");
                if let Some(database_name) = file_name.strip_suffix(&retired_sidecar_suffix) {
                    let database_path = scan_directory.join(database_name);
                    let relative = database_path.strip_prefix(&directory).map_err(|_| {
                        LimboError::InternalError(
                            "scanned time partition path escaped its configured root".to_string(),
                        )
                    })?;
                    let legacy_range = (is_root && allow_legacy_root_files)
                        .then(|| parse_partition_database_file_name(database_name))
                        .flatten();
                    if !config.path_template.could_render_path(relative) && legacy_range.is_none() {
                        continue;
                    }
                    let bytes = std::fs::read(entry.path()).map_err(|error| {
                        crate::error::io_error(error, "read retired time partition sidecar")
                    })?;
                    let range = parse_partition_sidecar(&bytes).ok_or_else(|| {
                        LimboError::Corrupt(format!(
                            "retired time partition sidecar '{}' is not valid",
                            entry.path().display()
                        ))
                    })?;
                    if legacy_range.is_some_and(|legacy_range| legacy_range != range) {
                        return Err(LimboError::Corrupt(format!(
                            "retired time partition sidecar '{}' disagrees with its legacy file name",
                            entry.path().display()
                        )));
                    }
                    let legacy_path = legacy_range == Some(range);
                    if config.path_for_range(range)? == database_path || legacy_path {
                        retired_files.push((entry.path(), database_path));
                    }
                    continue;
                }
                if let Some(database_name) = file_name.strip_suffix(PARTITION_SIDECAR_SUFFIX) {
                    let database_path = scan_directory.join(database_name);
                    let relative = database_path.strip_prefix(&directory).map_err(|_| {
                        LimboError::InternalError(
                            "scanned time partition path escaped its configured root".to_string(),
                        )
                    })?;
                    let legacy_range = (is_root && allow_legacy_root_files)
                        .then(|| parse_partition_database_file_name(database_name))
                        .flatten();
                    if !config.path_template.could_render_path(relative) && legacy_range.is_none() {
                        continue;
                    }
                    let bytes = std::fs::read(entry.path()).map_err(|error| {
                        crate::error::io_error(error, "read time partition sidecar")
                    })?;
                    let range = parse_partition_sidecar(&bytes).ok_or_else(|| {
                        LimboError::Corrupt(format!(
                            "time partition sidecar '{}' is not valid",
                            entry.path().display()
                        ))
                    })?;
                    if legacy_range.is_some_and(|legacy_range| legacy_range != range) {
                        return Err(LimboError::Corrupt(format!(
                            "time partition sidecar '{}' disagrees with its legacy file name",
                            entry.path().display()
                        )));
                    }
                    let legacy_path = legacy_range == Some(range);
                    if config.path_for_range(range)? != database_path && !legacy_path {
                        continue;
                    }
                    if !database_path.try_exists().map_err(|error| {
                        crate::error::io_error(error, "inspect time partition database")
                    })? {
                        orphaned_sidecars.push((entry.path(), database_path));
                        continue;
                    }
                    insert_discovered_partition(&mut discovered, range, database_path, true)?;
                    continue;
                }

                // Files from versions before configurable paths have no
                // sidecar and live directly in the configured root.
                if !is_root || !allow_legacy_root_files {
                    continue;
                }
                if let Some(active_name) = file_name.strip_suffix(".retired") {
                    if parse_partition_database_file_name(active_name).is_some() {
                        retired_files.push((entry.path(), directory.join(active_name)));
                    }
                    continue;
                }
                if let Some(range) = parse_partition_database_file_name(file_name) {
                    insert_discovered_partition(&mut discovered, range, entry.path(), false)?;
                }
            }
        }

        for (retired, active) in retired_files {
            discovered.retain(|_, (path, _)| path != &active);
            remove_file_family_blocking(&active)?;
            remove_file_family_blocking(&append_path_suffix(&active, "-wal"))?;
            remove_file_if_present_blocking(&append_path_suffix(&active, "-shm"))?;
            remove_file_if_present_blocking(&retired)?;
            #[cfg(unix)]
            crate::io::sync_parent_directory_blocking(&retired)?;
        }
        if !orphaned_sidecars.is_empty() {
            let mut synced_directories = BTreeSet::new();
            for (sidecar, database_path) in &orphaned_sidecars {
                remove_file_family_blocking(database_path)?;
                remove_file_family_blocking(&append_path_suffix(database_path, "-wal"))?;
                remove_file_if_present_blocking(&append_path_suffix(database_path, "-shm"))?;
                remove_file_if_present_blocking(sidecar)?;
                if let Some(parent) = sidecar.parent() {
                    synced_directories.insert(parent.to_path_buf());
                }
            }
            #[cfg(unix)]
            for directory in synced_directories {
                crate::io::sync_parent_directory_blocking(&directory.join("partition-cleanup"))?;
            }
        }

        let mut changed = false;
        let mut state = self.state.write();
        for (&range, (path, has_sidecar)) in &discovered {
            if let Some(existing) = state.partitions.get(&range) {
                existing.mark_materialized();
                if *has_sidecar {
                    existing.mark_sidecar_materialized();
                }
                if !existing.is_retiring() || existing.lease_count() != 0 {
                    continue;
                }
            }
            state.partitions.insert(
                range,
                Arc::new(PartitionDescriptor::new(
                    range,
                    path.clone(),
                    true,
                    *has_sidecar,
                )),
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
            let mut synced_directories = BTreeSet::new();
            for database_path in &missing_sidecars {
                remove_file_family_blocking(database_path)?;
                remove_file_family_blocking(&append_path_suffix(database_path, "-wal"))?;
                remove_file_if_present_blocking(&append_path_suffix(database_path, "-shm"))?;
                remove_file_if_present_blocking(&partition_sidecar_path(database_path))?;
                if let Some(parent) = database_path.parent() {
                    synced_directories.insert(parent.to_path_buf());
                }
            }
            #[cfg(unix)]
            for directory in synced_directories {
                crate::io::sync_parent_directory_blocking(&directory.join("partition-cleanup"))?;
            }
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
        if let Some(existing) = state
            .partitions
            .values()
            .find(|descriptor| descriptor.path() == path)
        {
            return Err(LimboError::InvalidArgument(format!(
                "time partition path template maps both [{}, {}) and [{}, {}) to '{}'",
                existing.range().start,
                existing.range().end,
                range.start,
                range.end,
                path.display()
            )));
        }
        let descriptor = Arc::new(PartitionDescriptor::new(range, path, false, false));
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

    #[test]
    fn friendly_path_template_stays_unique_after_interval_change() {
        let mut config = TimePartitionConfig::daily("archive");
        config.path_template =
            PartitionPathTemplate::new("{date}/camera-17/data{range_suffix}.db").unwrap();

        let daily = config
            .path_for_range(config.range_for_timestamp(1).unwrap())
            .unwrap();
        config.interval_micros = 60 * 60 * 1_000_000;
        let hourly = config
            .path_for_range(config.range_for_timestamp(1).unwrap())
            .unwrap();

        assert_eq!(daily, Path::new("archive/1970-01-01/camera-17/data.db"));
        assert_eq!(
            hourly,
            Path::new("archive/1970-01-01/camera-17/data-segment-0_3600000000.db")
        );
    }

    #[test]
    fn unix_timestamp_and_compact_duration_form_a_unique_path() {
        let template = PartitionPathTemplate::new(
            "{timestamp}/data-{range_duration}-{range_duration_minutes}m.db",
        )
        .unwrap();
        let range = PartitionRange {
            start: 1_700_000_000_000_000,
            end: 1_700_000_900_000_000,
        };

        assert_eq!(
            template.render(range).unwrap(),
            Path::new("1700000000/data-15m-15m.db")
        );
        assert_eq!(
            template
                .render(PartitionRange {
                    start: -900_000_000,
                    end: 0,
                })
                .unwrap(),
            Path::new("-900/data-15m-15m.db")
        );
    }

    #[test]
    fn compact_duration_uses_the_largest_exact_unit() {
        let template =
            PartitionPathTemplate::new("{range_start}_{range_end}_{range_duration}.db").unwrap();
        for (duration, expected) in [
            (2 * DAY_MICROS, "2d"),
            (2 * 60 * 60 * 1_000_000, "2h"),
            (15 * 60 * 1_000_000, "15m"),
            (30 * 1_000_000, "30s"),
            (500 * 1_000, "500ms"),
            (7, "7us"),
        ] {
            let range = PartitionRange {
                start: 0,
                end: duration,
            };
            let rendered = template.render(range).unwrap();
            assert!(rendered
                .to_string_lossy()
                .ends_with(&format!("_{expected}.db")));
        }
    }

    #[test]
    fn explicit_duration_units_require_an_exact_integer() {
        let mut config = TimePartitionConfig::daily("archive");
        config.path_template = PartitionPathTemplate::new(
            "{timestamp}/data-{range_duration_minutes}m-{range_duration_hours}h.db",
        )
        .unwrap();
        config.interval_micros = 2 * 60 * 60 * 1_000_000;
        assert!(config.validate().is_ok());
        assert_eq!(
            config
                .path_for_range(config.range_for_timestamp(0).unwrap())
                .unwrap(),
            Path::new("archive/0/data-120m-2h.db")
        );

        config.interval_micros = 90 * 60 * 1_000_000;
        assert!(config.validate().is_err());

        let catalog = PartitionCatalog::new(TimePartitionConfig::daily("archive")).unwrap();
        catalog
            .configure_paths(
                "archive",
                "{timestamp}/data-{range_duration_minutes}m-{range_duration_hours}h.db",
            )
            .unwrap();
        catalog
            .set_interval_micros(2 * 60 * 60 * 1_000_000)
            .unwrap();
        assert!(catalog.set_interval_micros(90 * 60 * 1_000_000).is_err());
        assert_eq!(catalog.interval_micros(), 2 * 60 * 60 * 1_000_000);

        let all_units = PartitionPathTemplate::new(
            "{range_start}_{range_end}-{range_duration_seconds}s-{range_duration_minutes}m-{range_duration_hours}h-{range_duration_days}d.db",
        )
        .unwrap();
        assert_eq!(
            all_units
                .render(PartitionRange {
                    start: 0,
                    end: 2 * DAY_MICROS,
                })
                .unwrap(),
            Path::new("0_172800000000-172800s-2880m-48h-2d.db")
        );
    }

    #[test]
    fn second_timestamp_identity_rejects_subsecond_intervals() {
        let mut config = TimePartitionConfig::daily("archive");
        config.path_template =
            PartitionPathTemplate::new("{timestamp}-{range_duration}.db").unwrap();
        config.interval_micros = 500_000;

        assert!(config.validate().is_err());
        assert!(PartitionPathTemplate::new("{timestamp}.db").is_err());
    }

    #[test]
    fn path_template_rejects_ambiguous_or_escaping_paths() {
        assert!(PartitionPathTemplate::new("{date}/camera/data.db").is_err());
        assert!(PartitionPathTemplate::new("../{partition}").is_err());
        assert!(PartitionPathTemplate::new("/{partition}").is_err());
        assert!(PartitionPathTemplate::new("{unknown}.db").is_err());
        assert!(PartitionPathTemplate::new("bad}{partition}").is_err());
    }

    #[test]
    fn partition_only_template_supports_the_full_timestamp_range() {
        let template = PartitionPathTemplate::new("{partition}").unwrap();
        let range = PartitionRange {
            start: i64::MIN,
            end: i64::MIN + 1,
        };

        assert_eq!(
            template.render(range).unwrap(),
            Path::new(&partition_database_file_name(range).unwrap())
        );
    }

    #[test]
    fn path_configuration_is_fixed_after_a_range_is_loaded() {
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily("archive")).unwrap();
        catalog.resolve(1).unwrap();

        assert!(catalog
            .configure_paths("other-archive", "{date}/camera/data{range_suffix}.db")
            .is_err());
    }

    #[test]
    fn explicit_path_configuration_cannot_be_replaced_by_another_opener() {
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily("archive")).unwrap();
        catalog
            .configure_paths("archive", "{date}/plugin-a/data{range_suffix}.db")
            .unwrap();

        assert!(catalog
            .configure_paths("archive", "{date}/plugin-b/data{range_suffix}.db")
            .is_err());
        catalog
            .configure_paths("archive", "{date}/plugin-a/data{range_suffix}.db")
            .unwrap();
    }

    #[test]
    fn nested_sidecar_restores_an_exact_range() {
        let directory = tempfile::tempdir().unwrap();
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily(directory.path())).unwrap();
        catalog
            .configure_paths(directory.path(), "{date}/camera/data{range_suffix}.db")
            .unwrap();
        catalog.register_table(table("events", 1)).unwrap();
        let range = PartitionRange {
            start: 0,
            end: DAY_MICROS,
        };
        let database = directory.path().join("1970-01-01/camera/data.db");
        std::fs::create_dir_all(database.parent().unwrap()).unwrap();
        std::fs::write(&database, []).unwrap();
        std::fs::write(
            partition_sidecar_path(&database),
            partition_sidecar_bytes(range),
        )
        .unwrap();

        catalog.rescan_files().unwrap();
        let descriptor = catalog.descriptor_for_range(range).unwrap();
        assert_eq!(descriptor.path(), database);
        assert!(descriptor.has_sidecar());
    }

    #[test]
    fn nested_scan_ignores_another_path_template_in_the_same_root() {
        let directory = tempfile::tempdir().unwrap();
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily(directory.path())).unwrap();
        catalog
            .configure_paths(directory.path(), "{date}/plugin-a/data{range_suffix}.db")
            .unwrap();
        catalog.register_table(table("events", 1)).unwrap();
        let range = PartitionRange {
            start: 0,
            end: DAY_MICROS,
        };

        let own_database = directory.path().join("1970-01-01/plugin-a/data.db");
        std::fs::create_dir_all(own_database.parent().unwrap()).unwrap();
        std::fs::write(&own_database, []).unwrap();
        std::fs::write(
            partition_sidecar_path(&own_database),
            partition_sidecar_bytes(range),
        )
        .unwrap();

        let other_database = directory.path().join("1970-01-01/plugin-b/data.db");
        std::fs::create_dir_all(other_database.parent().unwrap()).unwrap();
        std::fs::write(&other_database, []).unwrap();
        let other_sidecar = partition_sidecar_path(&other_database);
        std::fs::write(&other_sidecar, b"another plugin owns this file").unwrap();

        let retired_database = directory.path().join("1970-01-02/plugin-b/data.db");
        std::fs::create_dir_all(retired_database.parent().unwrap()).unwrap();
        std::fs::write(&retired_database, []).unwrap();
        let retired_sidecar =
            append_path_suffix(&partition_sidecar_path(&retired_database), ".retired");
        std::fs::write(
            &retired_sidecar,
            partition_sidecar_bytes(PartitionRange {
                start: DAY_MICROS,
                end: 2 * DAY_MICROS,
            }),
        )
        .unwrap();

        let legacy_database = directory.path().join("1970-01-03.db");
        std::fs::write(&legacy_database, []).unwrap();

        catalog.rescan_files().unwrap();

        assert_eq!(
            catalog.descriptor_for_range(range).unwrap().path(),
            own_database
        );
        assert!(other_database.exists());
        assert!(other_sidecar.exists());
        assert!(retired_database.exists());
        assert!(retired_sidecar.exists());
        assert!(legacy_database.exists());
        assert!(catalog
            .descriptor_for_range(PartitionRange {
                start: 2 * DAY_MICROS,
                end: 3 * DAY_MICROS,
            })
            .is_none());
    }

    #[test]
    fn missing_base_file_removes_every_orphaned_chunk_before_recreation() {
        let directory = tempfile::tempdir().unwrap();
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily(directory.path())).unwrap();
        catalog
            .configure_paths(directory.path(), "{date}/plugin-a/data{range_suffix}.db")
            .unwrap();
        catalog.register_table(table("events", 1)).unwrap();
        let range = PartitionRange {
            start: 0,
            end: DAY_MICROS,
        };
        let database = directory.path().join("1970-01-01/plugin-a/data.db");
        std::fs::create_dir_all(database.parent().unwrap()).unwrap();
        let database_chunk = append_path_suffix(&database, ".001");
        let database_chunk_after_gap = append_path_suffix(&database, ".002");
        let wal = append_path_suffix(&database, "-wal");
        let wal_chunk = append_path_suffix(&wal, ".001");
        let sidecar = partition_sidecar_path(&database);
        for path in [&database_chunk, &database_chunk_after_gap, &wal, &wal_chunk] {
            std::fs::write(path, [1]).unwrap();
        }
        std::fs::remove_file(&database_chunk).unwrap();
        std::fs::write(&sidecar, partition_sidecar_bytes(range)).unwrap();

        catalog.rescan_files().unwrap();

        for path in [
            database_chunk,
            database_chunk_after_gap,
            wal,
            wal_chunk,
            sidecar,
        ] {
            assert!(!path.exists(), "{} was not removed", path.display());
        }
        assert!(catalog.descriptor_for_range(range).is_none());
    }

    #[test]
    fn retired_default_path_is_not_rediscovered_from_its_remaining_database() {
        let directory = tempfile::tempdir().unwrap();
        let catalog = PartitionCatalog::new(TimePartitionConfig::daily(directory.path())).unwrap();
        catalog.register_table(table("events", 1)).unwrap();
        let range = PartitionRange {
            start: 0,
            end: DAY_MICROS,
        };
        let database = directory.path().join("1970-01-01.db");
        let retired_sidecar = append_path_suffix(&partition_sidecar_path(&database), ".retired");
        std::fs::write(&database, [1]).unwrap();
        std::fs::write(&retired_sidecar, partition_sidecar_bytes(range)).unwrap();

        catalog.rescan_files().unwrap();

        assert!(catalog.descriptor_for_range(range).is_none());
        assert!(!database.exists());
        assert!(!retired_sidecar.exists());
    }
}
