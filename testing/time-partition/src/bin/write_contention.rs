use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;
use turso_core::{Connection, Database, LimboError, Numeric, PlatformIO, SqliteDialect, Value, IO};

const DAY_MICROS: i64 = 86_400_000_000;
const MAX_EXTERNAL_RETRIES: u64 = 100_000;

#[derive(Debug, Parser)]
#[command(about = "Diagnose write contention with the same recorder transaction")]
struct Cli {
    /// Label identifying the engine revision in the JSON report.
    #[arg(long, default_value = "current")]
    engine_label: String,

    /// Also write the JSON report to this path.
    #[arg(long)]
    output: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Hold the writer lock for a known interval and measure how a contender waits.
    Hold {
        #[arg(long, value_enum, default_value_t = Layout::SingleFile)]
        layout: Layout,
        #[arg(long, value_enum, default_value_t = RetryMode::Yield)]
        retry: RetryMode,
        #[arg(long, default_value_t = 200)]
        hold_ms: u64,
        #[arg(long, default_value_t = 1_000)]
        busy_timeout_ms: u64,
    },
    /// Run identical recorder transactions from several concurrent connections.
    Workload {
        #[arg(long, value_enum, default_value_t = Layout::SingleFile)]
        layout: Layout,
        #[arg(long, value_enum, default_value_t = RetryMode::Yield)]
        retry: RetryMode,
        #[arg(long, default_value_t = 8)]
        workers: usize,
        #[arg(long, default_value_t = 24)]
        operations_per_worker: usize,
        #[arg(long, default_value_t = 8)]
        active_days: u32,
        #[arg(long, default_value_t = 5_000)]
        busy_timeout_ms: u64,
        /// Let workers create daily files while they are already contending.
        #[arg(long)]
        cold_partitions: bool,
    },
}

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
enum Layout {
    SingleFile,
    Partitioned,
}

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
enum RetryMode {
    /// Return the first Busy result to the caller.
    None,
    /// Yield once and immediately retry without sleeping.
    Yield,
    /// Retry with a bounded sleep that grows from 50 microseconds to 5 milliseconds.
    Backoff,
    /// Let the engine's built-in busy timeout retry inside the statement.
    BusyTimeout,
    /// Use the engine's one-millisecond custom-handler retry and count its calls.
    CustomHandler,
}

#[derive(Clone, Copy, Debug)]
struct WorkloadConfig {
    layout: Layout,
    retry: RetryMode,
    workers: usize,
    operations_per_worker: usize,
    active_days: u32,
    busy_timeout: Duration,
    cold_partitions: bool,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct BusyCounts {
    busy: u64,
    busy_snapshot: u64,
    table_locked: u64,
    write_write_conflict: u64,
}

impl BusyCounts {
    fn record(&mut self, error: &LimboError) -> bool {
        match error {
            LimboError::Busy => self.busy += 1,
            LimboError::BusySnapshot => self.busy_snapshot += 1,
            LimboError::TableLocked => self.table_locked += 1,
            LimboError::WriteWriteConflict => self.write_write_conflict += 1,
            _ => return false,
        }
        true
    }

    fn add(&mut self, other: Self) {
        self.busy += other.busy;
        self.busy_snapshot += other.busy_snapshot;
        self.table_locked += other.table_locked;
        self.write_write_conflict += other.write_write_conflict;
    }

    fn total(self) -> u64 {
        self.busy + self.busy_snapshot + self.table_locked + self.write_write_conflict
    }
}

#[derive(Debug)]
struct OperationOutcome {
    succeeded: bool,
    elapsed_us: u64,
    external_retries: u64,
    busy: BusyCounts,
}

#[derive(Debug, Serialize)]
struct WorkerReport {
    worker: usize,
    successes: usize,
    failures: usize,
    elapsed_ms: u64,
    max_operation_latency_us: u64,
    max_external_retries: u64,
    busy: BusyCounts,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct Distribution {
    count: usize,
    min: u64,
    mean: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    max: u64,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct CpuUsage {
    user_us: u64,
    system_us: u64,
    voluntary_context_switches: i64,
    involuntary_context_switches: i64,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct DirectoryStats {
    files: u64,
    bytes: u64,
}

#[derive(Debug, Serialize)]
struct HoldReport {
    engine_label: String,
    layout: Layout,
    retry: RetryMode,
    hold_ms: u64,
    busy_timeout_ms: u64,
    succeeded: bool,
    wall_us: u64,
    contender_thread_cpu_us: u64,
    contender_cpu_to_wall_ratio: f64,
    external_retries: u64,
    busy_handler_calls: u64,
    busy: BusyCounts,
}

#[derive(Debug, Serialize)]
struct WorkloadReport {
    engine_label: String,
    layout: Layout,
    retry: RetryMode,
    workers: usize,
    operations_per_worker: usize,
    active_days: u32,
    cold_partitions: bool,
    busy_timeout_ms: u64,
    attempted_operations: usize,
    successful_operations: usize,
    failed_operations: usize,
    elapsed_ms: u64,
    operations_per_second: f64,
    process_cpu_us: u64,
    cpu_to_wall_ratio: f64,
    voluntary_context_switches: i64,
    involuntary_context_switches: i64,
    busy_handler_calls: u64,
    busy: BusyCounts,
    busy_results_per_success: f64,
    operation_latency_us: Distribution,
    external_retries: Distribution,
    worker_elapsed_ms: Distribution,
    workers_detail: Vec<WorkerReport>,
    database_files: DirectoryStats,
}

struct OpenDatabase {
    database: Arc<Database>,
}

impl OpenDatabase {
    fn open(path: &Path) -> Result<Self> {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new()?);
        let path = path
            .to_str()
            .with_context(|| format!("database path '{}' is not UTF-8", path.display()))?;
        let database = Database::open_file(io, path, Arc::new(SqliteDialect))?;
        Ok(Self { database })
    }

    fn connect(&self) -> Result<Arc<Connection>> {
        Ok(self.database.connect()?)
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let report = match cli.command {
        Command::Hold {
            layout,
            retry,
            hold_ms,
            busy_timeout_ms,
        } => serde_json::to_value(run_hold(
            cli.engine_label,
            layout,
            retry,
            Duration::from_millis(hold_ms),
            Duration::from_millis(busy_timeout_ms),
        )?)?,
        Command::Workload {
            layout,
            retry,
            workers,
            operations_per_worker,
            active_days,
            busy_timeout_ms,
            cold_partitions,
        } => serde_json::to_value(run_workload(
            cli.engine_label,
            WorkloadConfig {
                layout,
                retry,
                workers,
                operations_per_worker,
                active_days,
                busy_timeout: Duration::from_millis(busy_timeout_ms),
                cold_partitions,
            },
        )?)?,
    };
    let rendered = serde_json::to_string_pretty(&report)?;
    println!("{rendered}");
    if let Some(output) = cli.output {
        std::fs::write(&output, format!("{rendered}\n"))
            .with_context(|| format!("write contention report '{}'", output.display()))?;
    }
    Ok(())
}

fn run_hold(
    engine_label: String,
    layout: Layout,
    retry: RetryMode,
    hold: Duration,
    busy_timeout: Duration,
) -> Result<HoldReport> {
    ensure!(!hold.is_zero(), "hold-ms must be greater than zero");
    ensure!(
        !matches!(retry, RetryMode::BusyTimeout | RetryMode::CustomHandler) || busy_timeout > hold,
        "busy-timeout-ms must exceed hold-ms so the contender can succeed"
    );

    let directory = tempfile::tempdir().context("create hold-probe directory")?;
    let path = directory.path().join("hold.db");
    let database = OpenDatabase::open(&path)?;
    let setup = database.connect()?;
    create_schema(&setup, layout)?;
    precreate_days(&setup, 1)?;
    drop(setup);

    let (ready_tx, ready_rx) = mpsc::sync_channel(0);
    let holder_database = database.database.clone();
    let holder = std::thread::spawn(move || -> Result<()> {
        let connection = holder_database.connect()?;
        connection.execute(
            "BEGIN IMMEDIATE;
             INSERT INTO analyses(
                 id, ts, camera, external_id, status, attempt, score, payload, note
             ) VALUES(1, 1, 'holder', 'holder-1', 'received', 0, 1, zeroblob(4096), 'held');
             UPDATE analyses SET status = 'in_progress', attempt = 1 WHERE id = 1",
        )?;
        ready_tx.send(()).context("announce held writer lock")?;
        std::thread::sleep(hold);
        connection.execute("COMMIT")?;
        Ok(())
    });

    ready_rx.recv().context("wait for held writer lock")?;
    let contender = database.connect()?;
    contender.execute("PRAGMA foreign_keys = ON")?;
    let handler_calls = Arc::new(AtomicU64::new(0));
    configure_retry(&contender, retry, busy_timeout, handler_calls.clone());
    let sql = "BEGIN IMMEDIATE;
         INSERT INTO analyses(
             id, ts, camera, external_id, status, attempt, score, payload, note
         ) VALUES(2, 2, 'contender', 'contender-2', 'received', 0, 1, zeroblob(4096), 'waited');
         UPDATE analyses SET status = 'in_progress', attempt = 1 WHERE id = 2;
         COMMIT";

    let cpu_before = thread_cpu_time()?;
    let outcome = execute_with_policy(&contender, sql, retry, 0, 0)?;
    let cpu_elapsed = thread_cpu_time()?.saturating_sub(cpu_before);
    holder
        .join()
        .map_err(|_| anyhow::anyhow!("holder thread panicked"))??;

    let count = query_i64(&contender, "SELECT count(*) FROM analyses")?;
    let expected = if outcome.succeeded { 2 } else { 1 };
    ensure!(
        count == expected,
        "hold probe stored {count} analyses, expected {expected}"
    );

    Ok(HoldReport {
        engine_label,
        layout,
        retry,
        hold_ms: duration_ms(hold),
        busy_timeout_ms: duration_ms(busy_timeout),
        succeeded: outcome.succeeded,
        wall_us: outcome.elapsed_us,
        contender_thread_cpu_us: duration_us(cpu_elapsed),
        contender_cpu_to_wall_ratio: ratio(duration_us(cpu_elapsed), outcome.elapsed_us),
        external_retries: outcome.external_retries,
        busy_handler_calls: handler_calls.load(Ordering::Relaxed),
        busy: outcome.busy,
    })
}

fn run_workload(engine_label: String, config: WorkloadConfig) -> Result<WorkloadReport> {
    ensure!(config.workers > 0, "workers must be greater than zero");
    ensure!(
        config.operations_per_worker > 0,
        "operations-per-worker must be greater than zero"
    );
    ensure!(
        config.active_days > 0,
        "active-days must be greater than zero"
    );

    let directory = tempfile::tempdir().context("create contention-workload directory")?;
    let path = directory.path().join("workload.db");
    let database = OpenDatabase::open(&path)?;
    let setup = database.connect()?;
    create_schema(&setup, config.layout)?;
    if !config.cold_partitions {
        precreate_days(&setup, config.active_days)?;
    }
    drop(setup);

    let barrier = Arc::new(Barrier::new(config.workers + 1));
    let handler_calls = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::with_capacity(config.workers);
    for worker in 0..config.workers {
        let database = database.database.clone();
        let barrier = barrier.clone();
        let handler_calls = handler_calls.clone();
        workers.push(std::thread::spawn(
            move || -> Result<(WorkerReport, Vec<u64>, Vec<u64>)> {
                let connection = database.connect()?;
                connection.execute("PRAGMA foreign_keys = ON")?;
                configure_retry(
                    &connection,
                    config.retry,
                    config.busy_timeout,
                    handler_calls,
                );
                barrier.wait();
                let started = Instant::now();
                let mut successes = 0;
                let mut failures = 0;
                let mut busy = BusyCounts::default();
                let mut latencies = Vec::with_capacity(config.operations_per_worker);
                let mut retries = Vec::with_capacity(config.operations_per_worker);

                for operation in 0..config.operations_per_worker {
                    let id = (worker as i64 + 1)
                        .saturating_mul(1_000_000)
                        .saturating_add(operation as i64 + 1);
                    let day = ((worker + operation) % config.active_days as usize) as i64;
                    let timestamp = day
                        .saturating_mul(DAY_MICROS)
                        .saturating_add(id.rem_euclid(1_000_000));
                    let detection = id.saturating_mul(2);
                    let sql = format!(
                        "BEGIN IMMEDIATE;
                     INSERT INTO analyses(
                         id, ts, camera, external_id, status, attempt, score, payload, note
                     ) VALUES(
                         {id}, {timestamp}, 'camera-{worker}', 'event-{worker}-{operation}',
                         'received', 0, 500, zeroblob(4096), 'received'
                     );
                     INSERT INTO detections VALUES(
                         {detection}, {timestamp}, {id}, 'person', 500
                     );
                     UPDATE analyses
                     SET status = 'in_progress', attempt = 1, note = 'remote analysis started'
                     WHERE id = {id};
                     COMMIT"
                    );
                    let outcome =
                        execute_with_policy(&connection, &sql, config.retry, worker, operation)?;
                    successes += usize::from(outcome.succeeded);
                    failures += usize::from(!outcome.succeeded);
                    busy.add(outcome.busy);
                    latencies.push(outcome.elapsed_us);
                    retries.push(outcome.external_retries);
                }

                let elapsed_ms = duration_ms(started.elapsed());
                Ok((
                    WorkerReport {
                        worker,
                        successes,
                        failures,
                        elapsed_ms,
                        max_operation_latency_us: latencies.iter().copied().max().unwrap_or(0),
                        max_external_retries: retries.iter().copied().max().unwrap_or(0),
                        busy,
                    },
                    latencies,
                    retries,
                ))
            },
        ));
    }

    let cpu_before = process_cpu_usage()?;
    let started = Instant::now();
    barrier.wait();
    let mut reports = Vec::with_capacity(config.workers);
    let mut latencies = Vec::with_capacity(config.workers * config.operations_per_worker);
    let mut retries = Vec::with_capacity(config.workers * config.operations_per_worker);
    for worker in workers {
        let (report, worker_latencies, worker_retries) = worker
            .join()
            .map_err(|_| anyhow::anyhow!("contention worker panicked"))??;
        reports.push(report);
        latencies.extend(worker_latencies);
        retries.extend(worker_retries);
    }
    let elapsed = started.elapsed();
    let cpu = process_cpu_usage()?.saturating_sub(cpu_before);
    reports.sort_by_key(|report| report.worker);

    let successful_operations: usize = reports.iter().map(|report| report.successes).sum();
    let failed_operations: usize = reports.iter().map(|report| report.failures).sum();
    let attempted_operations = successful_operations + failed_operations;
    let mut busy = BusyCounts::default();
    for report in &reports {
        busy.add(report.busy);
    }

    let check = database.connect()?;
    assert_workload_result(&check, successful_operations)?;
    drop(check);

    let elapsed_us = duration_us(elapsed);
    let cpu_us = cpu.user_us.saturating_add(cpu.system_us);
    let worker_elapsed: Vec<u64> = reports.iter().map(|report| report.elapsed_ms).collect();
    Ok(WorkloadReport {
        engine_label,
        layout: config.layout,
        retry: config.retry,
        workers: config.workers,
        operations_per_worker: config.operations_per_worker,
        active_days: config.active_days,
        cold_partitions: config.cold_partitions,
        busy_timeout_ms: duration_ms(config.busy_timeout),
        attempted_operations,
        successful_operations,
        failed_operations,
        elapsed_ms: duration_ms(elapsed),
        operations_per_second: if elapsed_us == 0 {
            0.0
        } else {
            successful_operations as f64 * 1_000_000.0 / elapsed_us as f64
        },
        process_cpu_us: cpu_us,
        cpu_to_wall_ratio: ratio(cpu_us, elapsed_us),
        voluntary_context_switches: cpu.voluntary_context_switches,
        involuntary_context_switches: cpu.involuntary_context_switches,
        busy_handler_calls: handler_calls.load(Ordering::Relaxed),
        busy,
        busy_results_per_success: if successful_operations == 0 {
            0.0
        } else {
            busy.total() as f64 / successful_operations as f64
        },
        operation_latency_us: distribution(&latencies),
        external_retries: distribution(&retries),
        worker_elapsed_ms: distribution(&worker_elapsed),
        workers_detail: reports,
        database_files: directory_stats(directory.path())?,
    })
}

fn create_schema(connection: &Arc<Connection>, layout: Layout) -> Result<()> {
    let suffix = match layout {
        Layout::SingleFile => "",
        Layout::Partitioned => " PARTITION BY (ts)",
    };
    connection.execute("PRAGMA foreign_keys = ON")?;
    connection.execute(format!(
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
             status TEXT NOT NULL,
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
             confidence INTEGER NOT NULL
         ){suffix};
         CREATE TABLE audit(
             id INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             analysis_id INTEGER NOT NULL REFERENCES analyses(id) ON DELETE CASCADE,
             attempt INTEGER NOT NULL,
             status TEXT NOT NULL
         ){suffix};
         CREATE INDEX analyses_timeline ON analyses(camera, ts DESC, id);
         CREATE INDEX detections_analysis ON detections(analysis_id, id);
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

fn precreate_days(connection: &Arc<Connection>, days: u32) -> Result<()> {
    for day in 0..days {
        let id = -(i64::from(day) + 1);
        let timestamp = i64::from(day).saturating_mul(DAY_MICROS);
        connection.execute(format!(
            "BEGIN IMMEDIATE;
             INSERT INTO analyses(
                 id, ts, camera, external_id, status, attempt, score, payload, note
             ) VALUES({id}, {timestamp}, 'precreate', 'precreate-{day}', 'received', 0, 0, NULL, NULL);
             DELETE FROM analyses WHERE id = {id};
             COMMIT"
        ))?;
    }
    Ok(())
}

fn configure_retry(
    connection: &Arc<Connection>,
    retry: RetryMode,
    busy_timeout: Duration,
    handler_calls: Arc<AtomicU64>,
) {
    match retry {
        RetryMode::BusyTimeout => connection.set_busy_timeout(busy_timeout),
        RetryMode::CustomHandler => {
            let max_calls = busy_timeout.as_millis().min(i32::MAX as u128) as i32;
            connection.set_busy_handler(Some(Box::new(move |count| {
                handler_calls.fetch_add(1, Ordering::Relaxed);
                i32::from(count < max_calls)
            })));
        }
        RetryMode::None | RetryMode::Yield | RetryMode::Backoff => {
            connection.set_busy_handler(None)
        }
    }
}

fn execute_with_policy(
    connection: &Arc<Connection>,
    sql: &str,
    retry: RetryMode,
    worker: usize,
    operation: usize,
) -> Result<OperationOutcome> {
    let started = Instant::now();
    let mut busy = BusyCounts::default();
    let mut external_retries = 0;
    loop {
        match connection.execute(sql) {
            Ok(()) => {
                return Ok(OperationOutcome {
                    succeeded: true,
                    elapsed_us: duration_us(started.elapsed()),
                    external_retries,
                    busy,
                })
            }
            Err(error) if busy.record(&error) => {
                if !connection.get_auto_commit() {
                    connection.execute("ROLLBACK").with_context(|| {
                        format!("rollback worker {worker} operation {operation} after {error}")
                    })?;
                }
                if matches!(
                    retry,
                    RetryMode::None | RetryMode::BusyTimeout | RetryMode::CustomHandler
                ) {
                    return Ok(OperationOutcome {
                        succeeded: false,
                        elapsed_us: duration_us(started.elapsed()),
                        external_retries,
                        busy,
                    });
                }
                external_retries += 1;
                ensure!(
                    external_retries <= MAX_EXTERNAL_RETRIES,
                    "worker {worker} operation {operation} exhausted {MAX_EXTERNAL_RETRIES} retries"
                );
                match retry {
                    RetryMode::Yield => std::thread::yield_now(),
                    RetryMode::Backoff => {
                        std::thread::sleep(backoff_delay(external_retries, worker, operation))
                    }
                    RetryMode::None | RetryMode::BusyTimeout | RetryMode::CustomHandler => {
                        unreachable!("non-retrying modes returned above")
                    }
                }
            }
            Err(error) => {
                return Err(anyhow::Error::new(error)).with_context(|| {
                    format!("worker {worker} operation {operation} failed:\n{sql}")
                })
            }
        }
    }
}

fn backoff_delay(retry: u64, worker: usize, operation: usize) -> Duration {
    let shift = retry.saturating_sub(1).min(7) as u32;
    let base_us = 50_u64.checked_shl(shift).unwrap_or(u64::MAX).min(5_000);
    let jitter_us = ((worker as u64)
        .wrapping_mul(17)
        .wrapping_add(operation as u64 * 31)
        .wrapping_add(retry * 13))
        % 101;
    Duration::from_micros(base_us.saturating_add(jitter_us))
}

fn assert_workload_result(connection: &Arc<Connection>, expected: usize) -> Result<()> {
    for table in ["analyses", "detections", "audit"] {
        let count = query_i64(connection, &format!("SELECT count(*) FROM {table}"))?;
        ensure!(
            count == expected as i64,
            "{table} contains {count} rows, expected {expected}"
        );
    }
    let revision = query_i64(
        connection,
        "SELECT value FROM plugin_state WHERE key = 'revision'",
    )?;
    ensure!(
        revision == expected as i64,
        "trigger revision is {revision}, expected {expected}"
    );
    Ok(())
}

fn query_i64(connection: &Arc<Connection>, sql: &str) -> Result<i64> {
    let mut statement = connection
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

fn distribution(values: &[u64]) -> Distribution {
    if values.is_empty() {
        return Distribution::default();
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let sum = sorted
        .iter()
        .fold(0_u128, |sum, value| sum.saturating_add(u128::from(*value)));
    Distribution {
        count: sorted.len(),
        min: sorted[0],
        mean: (sum / sorted.len() as u128).min(u128::from(u64::MAX)) as u64,
        p50: percentile(&sorted, 50),
        p95: percentile(&sorted, 95),
        p99: percentile(&sorted, 99),
        max: *sorted.last().expect("non-empty distribution"),
    }
}

fn percentile(sorted: &[u64], percentile: usize) -> u64 {
    let index = sorted.len().saturating_sub(1) * percentile / 100;
    sorted[index]
}

fn process_cpu_usage() -> Result<CpuUsage> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if result != 0 {
        return Err(std::io::Error::last_os_error()).context("read process CPU usage");
    }
    let usage = unsafe { usage.assume_init() };
    Ok(CpuUsage {
        user_us: timeval_us(usage.ru_utime),
        system_us: timeval_us(usage.ru_stime),
        voluntary_context_switches: usage.ru_nvcsw,
        involuntary_context_switches: usage.ru_nivcsw,
    })
}

impl CpuUsage {
    fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            user_us: self.user_us.saturating_sub(earlier.user_us),
            system_us: self.system_us.saturating_sub(earlier.system_us),
            voluntary_context_switches: self
                .voluntary_context_switches
                .saturating_sub(earlier.voluntary_context_switches),
            involuntary_context_switches: self
                .involuntary_context_switches
                .saturating_sub(earlier.involuntary_context_switches),
        }
    }
}

fn thread_cpu_time() -> Result<Duration> {
    let mut value = std::mem::MaybeUninit::<libc::timespec>::zeroed();
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, value.as_mut_ptr()) };
    if result != 0 {
        return Err(std::io::Error::last_os_error()).context("read thread CPU time");
    }
    let value = unsafe { value.assume_init() };
    Ok(Duration::new(
        value.tv_sec.max(0) as u64,
        value.tv_nsec.clamp(0, 999_999_999) as u32,
    ))
}

fn timeval_us(value: libc::timeval) -> u64 {
    (value.tv_sec.max(0) as u64)
        .saturating_mul(1_000_000)
        .saturating_add(value.tv_usec.max(0) as u64)
}

fn duration_us(duration: Duration) -> u64 {
    duration.as_micros().min(u128::from(u64::MAX)) as u64
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

fn ratio(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        0.0
    } else {
        numerator as f64 / denominator as f64
    }
}

fn directory_stats(path: &Path) -> Result<DirectoryStats> {
    let mut stats = DirectoryStats::default();
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory)
            .with_context(|| format!("read database directory '{}'", directory.display()))?
        {
            let entry = entry?;
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.is_file() {
                stats.files += 1;
                stats.bytes = stats.bytes.saturating_add(metadata.len());
            }
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distribution_reports_ordered_percentiles() {
        let values: Vec<u64> = (1..=100).collect();
        let result = distribution(&values);
        assert_eq!(result.min, 1);
        assert_eq!(result.p50, 50);
        assert_eq!(result.p95, 95);
        assert_eq!(result.p99, 99);
        assert_eq!(result.max, 100);
        assert_eq!(result.mean, 50);
    }

    #[test]
    fn backoff_is_bounded_and_worker_specific() {
        assert!(backoff_delay(1, 0, 0) >= Duration::from_micros(50));
        assert!(backoff_delay(100, 7, 11) <= Duration::from_micros(5_100));
        assert_ne!(backoff_delay(10, 0, 0), backoff_delay(10, 1, 0));
    }

    #[test]
    fn busy_counts_keep_error_kinds_separate() {
        let mut counts = BusyCounts::default();
        assert!(counts.record(&LimboError::Busy));
        assert!(counts.record(&LimboError::BusySnapshot));
        assert!(counts.record(&LimboError::TableLocked));
        assert!(counts.record(&LimboError::WriteWriteConflict));
        assert!(!counts.record(&LimboError::Interrupt));
        assert_eq!(counts.total(), 4);
    }
}
