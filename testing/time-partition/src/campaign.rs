use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};

use crate::progress::{atomic_write_json, read_progress};
use crate::report::{git_revision, git_worktree_dirty, unix_time_ms, RunReport};
use crate::{parse_duration, Profile};

const CAMPAIGN_FILE: &str = "campaign.json";
const HISTORY_FILE: &str = "campaign-history.jsonl";
const CANCEL_FILE: &str = "cancel.request.json";
const LOCK_FILE: &str = "campaign.lock";
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const STALE_AFTER: Duration = Duration::from_secs(20);
const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Debug, Args)]
pub struct CampaignArgs {
    /// Readiness profile executed once for each seed.
    #[arg(long, value_enum, default_value_t = Profile::Hour)]
    pub profile: Profile,

    /// Fixed comma-separated seeds. Successful seeds are skipped on resume.
    #[arg(long, value_delimiter = ',', required = true)]
    pub seeds: Vec<u64>,

    /// Persistent state, reports, progress snapshots, and logs.
    #[arg(long)]
    pub output_dir: PathBuf,

    /// Abort before the workload filesystem falls below this many GiB free.
    #[arg(long, default_value_t = 10)]
    pub min_free_gib: u64,

    /// Permit development evidence from an uncommitted worktree.
    #[arg(long)]
    pub allow_dirty: bool,
}

#[derive(Debug, Subcommand)]
pub enum CampaignCommand {
    /// Start a campaign in a detached process and return its artifact path.
    Start {
        #[command(flatten)]
        config: CampaignArgs,
        /// Continue failed or interrupted seeds from the same exact revision.
        #[arg(long)]
        resume: bool,
    },
    /// Run a campaign in the foreground.
    Run {
        #[command(flatten)]
        config: CampaignArgs,
        /// Continue failed or interrupted seeds from the same exact revision.
        #[arg(long)]
        resume: bool,
    },
    /// Print one status snapshot or watch until the campaign terminates.
    Status {
        #[arg(long)]
        output_dir: PathBuf,
        #[arg(long, value_parser = parse_duration)]
        watch: Option<Duration>,
    },
    /// Request cooperative cancellation of the worker and its current seed.
    Stop {
        #[arg(long)]
        output_dir: PathBuf,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CampaignPhase {
    Running,
    Passed,
    Failed,
    Cancelled,
}

impl CampaignPhase {
    fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum AttemptPhase {
    Running,
    Passed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct AttemptRecord {
    attempt: u32,
    state: AttemptPhase,
    child_pid: Option<u32>,
    started_unix_ms: u128,
    updated_unix_ms: u128,
    elapsed_ms: u128,
    exit_code: Option<i32>,
    report: String,
    progress: String,
    stdout: String,
    stderr: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct SeedRecord {
    seed: u64,
    attempts: Vec<AttemptRecord>,
}

impl SeedRecord {
    fn passed(&self) -> bool {
        self.attempts
            .iter()
            .any(|attempt| attempt.state == AttemptPhase::Passed)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct CampaignState {
    format_version: u32,
    campaign_id: String,
    state: CampaignPhase,
    worker_pid: u32,
    git_revision: String,
    git_worktree_dirty: bool,
    allow_dirty: bool,
    profile: String,
    seeds: Vec<u64>,
    output_dir: String,
    work_root: String,
    min_free_bytes: u64,
    started_unix_ms: u128,
    updated_unix_ms: u128,
    elapsed_ms: u128,
    available_bytes: u64,
    current_seed: Option<u64>,
    current_attempt: Option<u32>,
    current_check: Option<String>,
    seed_runs: Vec<SeedRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct StatusSnapshot {
    campaign_id: String,
    state: CampaignPhase,
    monitor_state: &'static str,
    heartbeat_age_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    seed_heartbeat_age_ms: Option<u128>,
    worker_pid: u32,
    git_revision: String,
    git_worktree_dirty: bool,
    allow_dirty: bool,
    profile: String,
    completed_seeds: usize,
    total_seeds: usize,
    current_seed: Option<u64>,
    current_attempt: Option<u32>,
    current_check: Option<String>,
    elapsed_ms: u128,
    available_bytes: u64,
    output_dir: String,
    history: String,
    work_root: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

struct CampaignLock {
    _file: File,
}

struct ProcessGroupChild {
    child: Child,
    owned: bool,
}

impl ProcessGroupChild {
    fn new(child: Child) -> Self {
        Self { child, owned: true }
    }

    fn id(&self) -> u32 {
        self.child.id()
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        if status.is_some() {
            self.owned = false;
        }
        Ok(status)
    }

    fn terminate(&mut self) -> Result<()> {
        if self.owned {
            terminate_process_group(&mut self.child)?;
            self.owned = false;
        }
        Ok(())
    }

    fn detach(&mut self) {
        self.owned = false;
    }
}

impl Drop for ProcessGroupChild {
    fn drop(&mut self) {
        if self.owned {
            let _ = terminate_process_group(&mut self.child);
        }
    }
}

pub fn execute(command: CampaignCommand, work_root: Option<PathBuf>) -> Result<()> {
    match command {
        CampaignCommand::Start { config, resume } => {
            start(config, required_work_root(work_root.as_deref())?, resume)
        }
        CampaignCommand::Run { config, resume } => {
            let state = run(config, required_work_root(work_root.as_deref())?, resume)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&status_snapshot(&state))?
            );
            Ok(())
        }
        CampaignCommand::Status { output_dir, watch } => status(&output_dir, watch),
        CampaignCommand::Stop { output_dir } => stop(&output_dir),
    }
}

pub fn run_hidden(config: CampaignArgs, work_root: Option<PathBuf>, resume: bool) -> Result<()> {
    let state = run(config, required_work_root(work_root.as_deref())?, resume)?;
    ensure!(
        state.state == CampaignPhase::Passed,
        "campaign ended in state {:?}",
        state.state
    );
    Ok(())
}

fn start(config: CampaignArgs, work_root: PathBuf, resume: bool) -> Result<()> {
    ensure_unique_seeds(&config.seeds)?;
    std::fs::create_dir_all(&config.output_dir).with_context(|| {
        format!(
            "create campaign output directory '{}'",
            config.output_dir.display()
        )
    })?;
    let output_dir = config.output_dir.canonicalize()?;
    let state_path = output_dir.join(CAMPAIGN_FILE);
    if state_path.exists() && !resume {
        anyhow::bail!(
            "campaign state '{}' already exists; use --resume or a new output directory",
            state_path.display()
        );
    }

    let launcher_path = output_dir.join("launcher.log");
    let stdout = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&launcher_path)
        .with_context(|| format!("open campaign log '{}'", launcher_path.display()))?;
    let stderr = stdout.try_clone()?;
    let mut command = Command::new(std::env::current_exe()?);
    command
        .arg("--work-root")
        .arg(&work_root)
        .arg("campaign-worker")
        .arg("--profile")
        .arg(config.profile.as_str())
        .arg("--seeds")
        .arg(join_seeds(&config.seeds))
        .arg("--output-dir")
        .arg(&output_dir)
        .arg("--min-free-gib")
        .arg(config.min_free_gib.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));
    if config.allow_dirty {
        command.arg("--allow-dirty");
    }
    if resume {
        command.arg("--resume");
    }
    set_new_process_group(&mut command);
    let mut child =
        ProcessGroupChild::new(command.spawn().context("start detached campaign worker")?);
    let worker_pid = child.id();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(state) = read_state(&state_path) {
            if state.worker_pid == worker_pid {
                child.detach();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&status_snapshot(&state))?
                );
                return Ok(());
            }
        }
        if let Some(status) = child.try_wait()? {
            anyhow::bail!(
                "campaign worker exited at {status} before publishing state; log: {}",
                tail_file(&launcher_path, 8 * 1024).unwrap_or_default()
            );
        }
        ensure!(
            Instant::now() < deadline,
            "timed out waiting for campaign worker {worker_pid}; inspect '{}'",
            launcher_path.display()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn run(config: CampaignArgs, requested_work_root: PathBuf, resume: bool) -> Result<CampaignState> {
    ensure_unique_seeds(&config.seeds)?;
    let output_dir = create_and_canonicalize(&config.output_dir, "campaign output directory")?;
    let _lock = CampaignLock::acquire(&output_dir.join(LOCK_FILE))?;
    let work_root = create_and_canonicalize(&requested_work_root, "campaign work root")?;
    let revision = git_revision().context("read campaign Git revision")?;
    let dirty = git_worktree_dirty().context("read campaign worktree state")?;
    ensure!(
        config.allow_dirty || !dirty,
        "production-readiness campaign requires a clean worktree; use --allow-dirty only for development"
    );
    let min_free_bytes = config
        .min_free_gib
        .checked_mul(GIB)
        .context("minimum free-space threshold overflows u64")?;
    let available = available_bytes(&work_root)?;
    ensure!(
        available >= min_free_bytes,
        "work root '{}' has {} bytes free, below the {} byte safety threshold",
        work_root.display(),
        available,
        min_free_bytes
    );

    let state_path = output_dir.join(CAMPAIGN_FILE);
    let mut state = if state_path.exists() {
        ensure!(
            resume,
            "campaign state '{}' already exists; use --resume or a new output directory",
            state_path.display()
        );
        let mut state = read_state(&state_path)?;
        validate_resume(&state, &config, &revision, &work_root, min_free_bytes)?;
        state.state = CampaignPhase::Running;
        state.worker_pid = std::process::id();
        state.current_seed = None;
        state.current_attempt = None;
        state.current_check = None;
        state.error = None;
        state.available_bytes = available;
        state
    } else {
        let now = unix_time_ms();
        CampaignState {
            format_version: 1,
            campaign_id: format!("{now}-{}", &revision[..revision.len().min(12)]),
            state: CampaignPhase::Running,
            worker_pid: std::process::id(),
            git_revision: revision,
            git_worktree_dirty: dirty,
            allow_dirty: config.allow_dirty,
            profile: config.profile.as_str().to_string(),
            seeds: config.seeds.clone(),
            output_dir: output_dir.display().to_string(),
            work_root: work_root.display().to_string(),
            min_free_bytes,
            started_unix_ms: now,
            updated_unix_ms: now,
            elapsed_ms: 0,
            available_bytes: available,
            current_seed: None,
            current_attempt: None,
            current_check: None,
            seed_runs: config
                .seeds
                .iter()
                .map(|seed| SeedRecord {
                    seed: *seed,
                    attempts: Vec::new(),
                })
                .collect(),
            error: None,
        }
    };
    let cancel_path = output_dir.join(CANCEL_FILE);
    remove_if_present(&cancel_path)?;
    refresh_state(&mut state, &work_root)?;
    write_state(&state_path, &state)?;

    let repository = git_root()?;
    for index in 0..state.seed_runs.len() {
        if state.seed_runs[index].passed() {
            continue;
        }
        if cancel_path.exists() {
            state.state = CampaignPhase::Cancelled;
            break;
        }
        let result = run_seed(
            &mut state,
            index,
            &state_path,
            &cancel_path,
            &repository,
            &work_root,
            config.profile,
            config.allow_dirty,
        );
        match result {
            Ok(SeedOutcome::Passed) => {}
            Ok(SeedOutcome::Cancelled) => {
                state.state = CampaignPhase::Cancelled;
                break;
            }
            Err(error) => {
                state.state = CampaignPhase::Failed;
                state.error = Some(format!("{error:#}"));
                refresh_state(&mut state, &work_root)?;
                write_state(&state_path, &state)?;
                return Err(error);
            }
        }
    }
    if state.state == CampaignPhase::Running {
        state.state = CampaignPhase::Passed;
    }
    state.current_seed = None;
    state.current_attempt = None;
    state.current_check = None;
    refresh_state(&mut state, &work_root)?;
    write_state(&state_path, &state)?;
    Ok(state)
}

enum SeedOutcome {
    Passed,
    Cancelled,
}

#[allow(clippy::too_many_arguments)]
fn run_seed(
    state: &mut CampaignState,
    seed_index: usize,
    state_path: &Path,
    cancel_path: &Path,
    repository: &Path,
    work_root: &Path,
    profile: Profile,
    allow_dirty: bool,
) -> Result<SeedOutcome> {
    verify_source(&state.git_revision, allow_dirty)?;
    let seed = state.seed_runs[seed_index].seed;
    let attempt_number = state.seed_runs[seed_index].attempts.len() as u32 + 1;
    let attempt_dir = Path::new(&state.output_dir)
        .join(format!("seed-{seed}"))
        .join(format!("attempt-{attempt_number}"));
    std::fs::create_dir_all(&attempt_dir)
        .with_context(|| format!("create seed attempt '{}'", attempt_dir.display()))?;
    let report_path = attempt_dir.join("report.json");
    let progress_path = attempt_dir.join("progress.json");
    let stdout_path = attempt_dir.join("stdout.json");
    let stderr_path = attempt_dir.join("stderr.log");
    let stdout = File::create(&stdout_path)
        .with_context(|| format!("create seed stdout '{}'", stdout_path.display()))?;
    let stderr = File::create(&stderr_path)
        .with_context(|| format!("create seed stderr '{}'", stderr_path.display()))?;
    let attempt_started = Instant::now();
    let now = unix_time_ms();
    state.seed_runs[seed_index].attempts.push(AttemptRecord {
        attempt: attempt_number,
        state: AttemptPhase::Running,
        child_pid: None,
        started_unix_ms: now,
        updated_unix_ms: now,
        elapsed_ms: 0,
        exit_code: None,
        report: report_path.display().to_string(),
        progress: progress_path.display().to_string(),
        stdout: stdout_path.display().to_string(),
        stderr: stderr_path.display().to_string(),
        error: None,
    });
    let attempt_index = state.seed_runs[seed_index].attempts.len() - 1;
    state.current_seed = Some(seed);
    state.current_attempt = Some(attempt_number);
    refresh_state(state, work_root)?;
    write_state(state_path, state)?;

    let mut command = Command::new(std::env::current_exe()?);
    command
        .current_dir(repository)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--report")
        .arg(&report_path)
        .arg("--progress")
        .arg(&progress_path)
        .arg("--work-root")
        .arg(work_root)
        .arg("all")
        .arg("--profile")
        .arg(profile.as_str())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));
    set_new_process_group(&mut command);
    let mut child = match command.spawn().context("start readiness seed process") {
        Ok(child) => ProcessGroupChild::new(child),
        Err(error) => {
            finish_attempt(
                state,
                seed_index,
                attempt_index,
                AttemptPhase::Failed,
                attempt_started,
                None,
                Some(format!("{error:#}")),
            );
            write_state(state_path, state)?;
            return Err(error);
        }
    };
    state.seed_runs[seed_index].attempts[attempt_index].child_pid = Some(child.id());
    write_state(state_path, state)?;

    loop {
        if cancel_path.exists() {
            child.terminate()?;
            finish_attempt(
                state,
                seed_index,
                attempt_index,
                AttemptPhase::Cancelled,
                attempt_started,
                None,
                Some("campaign cancellation requested".to_string()),
            );
            refresh_state(state, work_root)?;
            write_state(state_path, state)?;
            return Ok(SeedOutcome::Cancelled);
        }
        if let Some(status) = child.try_wait()? {
            let result = validate_seed_result(
                status,
                &report_path,
                &state.git_revision,
                allow_dirty,
                work_root,
            );
            match result {
                Ok(()) => {
                    finish_attempt(
                        state,
                        seed_index,
                        attempt_index,
                        AttemptPhase::Passed,
                        attempt_started,
                        status.code(),
                        None,
                    );
                    state.current_check = None;
                    refresh_state(state, work_root)?;
                    write_state(state_path, state)?;
                    return Ok(SeedOutcome::Passed);
                }
                Err(error) => {
                    let stderr = tail_file(&stderr_path, 8 * 1024).unwrap_or_default();
                    let message = if stderr.is_empty() {
                        format!("{error:#}")
                    } else {
                        format!("{error:#}; stderr tail: {stderr}")
                    };
                    finish_attempt(
                        state,
                        seed_index,
                        attempt_index,
                        AttemptPhase::Failed,
                        attempt_started,
                        status.code(),
                        Some(message.clone()),
                    );
                    refresh_state(state, work_root)?;
                    write_state(state_path, state)?;
                    anyhow::bail!("seed {seed}, attempt {attempt_number}: {message}");
                }
            }
        }

        if progress_path.exists() {
            let progress = read_progress(&progress_path)?;
            state.current_check = progress.current_check;
        }
        refresh_state(state, work_root)?;
        if state.available_bytes < state.min_free_bytes {
            child.terminate()?;
            let message = format!(
                "work root free space {} fell below safety threshold {}",
                state.available_bytes, state.min_free_bytes
            );
            finish_attempt(
                state,
                seed_index,
                attempt_index,
                AttemptPhase::Failed,
                attempt_started,
                None,
                Some(message.clone()),
            );
            write_state(state_path, state)?;
            anyhow::bail!(message);
        }
        let attempt = &mut state.seed_runs[seed_index].attempts[attempt_index];
        attempt.updated_unix_ms = unix_time_ms();
        attempt.elapsed_ms = attempt_started.elapsed().as_millis();
        write_state(state_path, state)?;
        std::thread::sleep(HEARTBEAT_INTERVAL);
    }
}

fn finish_attempt(
    state: &mut CampaignState,
    seed_index: usize,
    attempt_index: usize,
    phase: AttemptPhase,
    started: Instant,
    exit_code: Option<i32>,
    error: Option<String>,
) {
    let attempt = &mut state.seed_runs[seed_index].attempts[attempt_index];
    attempt.state = phase;
    attempt.updated_unix_ms = unix_time_ms();
    attempt.elapsed_ms = started.elapsed().as_millis();
    attempt.exit_code = exit_code;
    attempt.error = error;
}

fn validate_seed_result(
    status: ExitStatus,
    report_path: &Path,
    revision: &str,
    allow_dirty: bool,
    work_root: &Path,
) -> Result<()> {
    ensure!(status.success(), "readiness process exited at {status}");
    let bytes = std::fs::read(report_path)
        .with_context(|| format!("read seed report '{}'", report_path.display()))?;
    let report: RunReport = serde_json::from_slice(&bytes)
        .with_context(|| format!("parse seed report '{}'", report_path.display()))?;
    ensure!(report.passed(), "seed report contains failed checks");
    ensure!(
        report.git_revision() == Some(revision),
        "seed report revision {:?} does not match campaign revision {revision}",
        report.git_revision()
    );
    ensure!(
        allow_dirty || report.git_worktree_dirty() == Some(false),
        "seed report was produced from a dirty worktree"
    );
    ensure!(
        report.work_root() == work_root.display().to_string(),
        "seed report work root '{}' does not match campaign root '{}'",
        report.work_root(),
        work_root.display()
    );
    verify_source(revision, allow_dirty)
}

fn status(output_dir: &Path, watch: Option<Duration>) -> Result<()> {
    if let Some(interval) = watch {
        ensure!(
            !interval.is_zero(),
            "watch interval must be greater than zero"
        );
        loop {
            let state = read_state(&output_dir.join(CAMPAIGN_FILE))?;
            println!("{}", serde_json::to_string(&status_snapshot(&state))?);
            std::io::stdout().flush()?;
            if state.state.is_terminal() {
                return Ok(());
            }
            std::thread::sleep(interval);
        }
    }
    let state = read_state(&output_dir.join(CAMPAIGN_FILE))?;
    println!(
        "{}",
        serde_json::to_string_pretty(&status_snapshot(&state))?
    );
    Ok(())
}

fn stop(output_dir: &Path) -> Result<()> {
    let state_path = output_dir.join(CAMPAIGN_FILE);
    let state = read_state(&state_path)?;
    ensure!(
        state.state == CampaignPhase::Running,
        "campaign is already in terminal state {:?}",
        state.state
    );
    let request = serde_json::json!({
        "campaign_id": state.campaign_id,
        "requested_unix_ms": unix_time_ms(),
        "requested_for_worker_pid": state.worker_pid,
    });
    let path = output_dir.join(CANCEL_FILE);
    atomic_write_json(&path, &request)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "cancellation_requested": true,
            "campaign": state_path,
            "request": path,
        }))?
    );
    Ok(())
}

fn status_snapshot(state: &CampaignState) -> StatusSnapshot {
    let heartbeat_age_ms = unix_time_ms().saturating_sub(state.updated_unix_ms);
    let seed_progress = current_progress(state);
    let seed_heartbeat_age_ms = seed_progress
        .as_ref()
        .map(|progress| unix_time_ms().saturating_sub(progress.updated_unix_ms));
    let monitor_state = match state.state {
        CampaignPhase::Running
            if heartbeat_age_ms > STALE_AFTER.as_millis()
                && seed_progress.as_ref().is_some_and(|progress| {
                    progress.state == crate::progress::RunState::Running
                        && unix_time_ms().saturating_sub(progress.updated_unix_ms)
                            <= STALE_AFTER.as_millis()
                }) =>
        {
            "worker_stale_seed_alive"
        }
        CampaignPhase::Running if heartbeat_age_ms > STALE_AFTER.as_millis() => "stale",
        CampaignPhase::Running => "healthy",
        CampaignPhase::Passed => "passed",
        CampaignPhase::Failed => "failed",
        CampaignPhase::Cancelled => "cancelled",
    };
    let current_check = if heartbeat_age_ms > STALE_AFTER.as_millis() {
        seed_progress
            .as_ref()
            .and_then(|progress| progress.current_check.clone())
            .or_else(|| state.current_check.clone())
    } else {
        state.current_check.clone().or_else(|| {
            seed_progress
                .as_ref()
                .and_then(|progress| progress.current_check.clone())
        })
    };
    StatusSnapshot {
        campaign_id: state.campaign_id.clone(),
        state: state.state,
        monitor_state,
        heartbeat_age_ms,
        seed_heartbeat_age_ms,
        worker_pid: state.worker_pid,
        git_revision: state.git_revision.clone(),
        git_worktree_dirty: state.git_worktree_dirty,
        allow_dirty: state.allow_dirty,
        profile: state.profile.clone(),
        completed_seeds: state.seed_runs.iter().filter(|seed| seed.passed()).count(),
        total_seeds: state.seed_runs.len(),
        current_seed: state.current_seed,
        current_attempt: state.current_attempt,
        current_check,
        elapsed_ms: state.elapsed_ms,
        available_bytes: state.available_bytes,
        output_dir: state.output_dir.clone(),
        history: Path::new(&state.output_dir)
            .join(HISTORY_FILE)
            .display()
            .to_string(),
        work_root: state.work_root.clone(),
        error: state.error.clone(),
    }
}

impl CampaignLock {
    fn acquire(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .with_context(|| format!("open campaign lock '{}'", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;

            let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if result != 0 {
                let error = std::io::Error::last_os_error();
                anyhow::bail!(
                    "another campaign worker holds '{}': {error}",
                    path.display()
                );
            }
        }
        #[cfg(not(unix))]
        anyhow::bail!("campaign locking is currently supported only on Unix");
        Ok(Self { _file: file })
    }
}

fn validate_resume(
    state: &CampaignState,
    config: &CampaignArgs,
    revision: &str,
    work_root: &Path,
    min_free_bytes: u64,
) -> Result<()> {
    ensure!(state.format_version == 1, "unsupported campaign format");
    ensure!(
        state.git_revision == revision,
        "campaign revision {} differs from current revision {revision}",
        state.git_revision
    );
    ensure!(
        state.profile == config.profile.as_str(),
        "campaign profile {} differs from requested {}",
        state.profile,
        config.profile.as_str()
    );
    ensure!(state.seeds == config.seeds, "campaign seed list differs");
    ensure!(
        state.allow_dirty == config.allow_dirty,
        "campaign dirty-worktree policy differs from requested policy"
    );
    ensure!(
        state.work_root == work_root.display().to_string(),
        "campaign work root differs from requested root"
    );
    ensure!(
        state.min_free_bytes == min_free_bytes,
        "campaign free-space threshold differs from requested threshold"
    );
    if state.state == CampaignPhase::Running {
        if let Some(pid) = current_attempt_record(state).and_then(|attempt| attempt.child_pid) {
            ensure!(
                !process_exists(pid),
                "seed process {pid} still exists; refusing a duplicate resume"
            );
        }
        if let Some(progress) = current_progress(state) {
            let heartbeat_age = unix_time_ms().saturating_sub(progress.updated_unix_ms);
            ensure!(
                progress.state != crate::progress::RunState::Running
                    || heartbeat_age > STALE_AFTER.as_millis(),
                "seed {} still has a live heartbeat ({} ms old); refusing a duplicate resume",
                progress.seed,
                heartbeat_age
            );
        }
    }
    Ok(())
}

fn current_progress(state: &CampaignState) -> Option<crate::progress::RunProgress> {
    let path = current_attempt_record(state)?.progress.as_str();
    read_progress(Path::new(path)).ok()
}

fn current_attempt_record(state: &CampaignState) -> Option<&AttemptRecord> {
    let seed = state.current_seed?;
    let attempt = state.current_attempt?;
    state
        .seed_runs
        .iter()
        .find(|record| record.seed == seed)?
        .attempts
        .iter()
        .find(|record| record.attempt == attempt)
}

#[cfg(unix)]
fn process_exists(pid: u32) -> bool {
    let result = unsafe { libc::kill(pid as i32, 0) };
    result == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
fn process_exists(_pid: u32) -> bool {
    false
}

fn verify_source(revision: &str, allow_dirty: bool) -> Result<()> {
    let current = git_revision().context("read current Git revision")?;
    ensure!(
        current == revision,
        "Git revision changed during campaign: {revision} -> {current}"
    );
    let dirty = git_worktree_dirty().context("read current worktree state")?;
    ensure!(
        allow_dirty || !dirty,
        "worktree became dirty during production-readiness campaign"
    );
    Ok(())
}

fn refresh_state(state: &mut CampaignState, work_root: &Path) -> Result<()> {
    let now = unix_time_ms();
    state.updated_unix_ms = now;
    state.elapsed_ms = now.saturating_sub(state.started_unix_ms);
    state.available_bytes = available_bytes(work_root)?;
    Ok(())
}

fn write_state(path: &Path, state: &CampaignState) -> Result<()> {
    atomic_write_json(path, state)?;
    let history_path = path.with_file_name(HISTORY_FILE);
    let mut history = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&history_path)
        .with_context(|| format!("open campaign history '{}'", history_path.display()))?;
    serde_json::to_writer(&mut history, state)?;
    history.write_all(b"\n")?;
    history.flush()?;
    Ok(())
}

fn read_state(path: &Path) -> Result<CampaignState> {
    let bytes =
        std::fs::read(path).with_context(|| format!("read campaign state '{}'", path.display()))?;
    serde_json::from_slice(&bytes)
        .with_context(|| format!("parse campaign state '{}'", path.display()))
}

fn create_and_canonicalize(path: &Path, label: &str) -> Result<PathBuf> {
    std::fs::create_dir_all(path)
        .with_context(|| format!("create {label} '{}'", path.display()))?;
    path.canonicalize()
        .with_context(|| format!("canonicalize {label} '{}'", path.display()))
}

fn required_work_root(work_root: Option<&Path>) -> Result<PathBuf> {
    work_root
        .map(Path::to_path_buf)
        .context("campaign requires --work-root on the filesystem being qualified")
}

fn ensure_unique_seeds(seeds: &[u64]) -> Result<()> {
    ensure!(!seeds.is_empty(), "campaign requires at least one seed");
    let unique: std::collections::BTreeSet<_> = seeds.iter().copied().collect();
    ensure!(
        unique.len() == seeds.len(),
        "campaign seed list contains duplicates"
    );
    Ok(())
}

fn join_seeds(seeds: &[u64]) -> String {
    seeds
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn git_root() -> Result<PathBuf> {
    let output = Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .context("run git rev-parse --show-toplevel")?;
    ensure!(
        output.status.success(),
        "git rev-parse --show-toplevel failed"
    );
    let path = String::from_utf8(output.stdout)?.trim().to_string();
    Ok(PathBuf::from(path))
}

#[cfg(unix)]
fn available_bytes(path: &Path) -> Result<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let path_bytes = CString::new(path.as_os_str().as_bytes())
        .with_context(|| format!("work root '{}' contains a NUL byte", path.display()))?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    let result = unsafe { libc::statvfs(path_bytes.as_ptr(), stats.as_mut_ptr()) };
    if result != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("statvfs campaign work root '{}'", path.display()));
    }
    let stats = unsafe { stats.assume_init() };
    Ok(stats.f_bavail.saturating_mul(stats.f_frsize))
}

#[cfg(not(unix))]
fn available_bytes(_path: &Path) -> Result<u64> {
    anyhow::bail!("campaign free-space monitoring is currently supported only on Unix")
}

#[cfg(unix)]
fn set_new_process_group(command: &mut Command) {
    use std::os::unix::process::CommandExt;

    command.process_group(0);
}

#[cfg(not(unix))]
fn set_new_process_group(_command: &mut Command) {}

#[cfg(unix)]
fn terminate_process_group(child: &mut Child) -> Result<()> {
    let process_group = -(child.id() as i32);
    let result = unsafe { libc::kill(process_group, libc::SIGTERM) };
    if result != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error).context("send SIGTERM to readiness process group");
        }
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let result = unsafe { libc::kill(process_group, libc::SIGKILL) };
    if result != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error).context("send SIGKILL to readiness process group");
        }
    }
    child.wait()?;
    Ok(())
}

#[cfg(not(unix))]
fn terminate_process_group(child: &mut Child) -> Result<()> {
    child.kill()?;
    child.wait()?;
    Ok(())
}

fn remove_if_present(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove '{}'", path.display())),
    }
}

fn tail_file(path: &Path, limit: usize) -> Result<String> {
    let mut file = File::open(path)?;
    let length = file.metadata()?.len();
    if length > limit as u64 {
        use std::io::Seek;
        file.seek(std::io::SeekFrom::Start(length - limit as u64))?;
    }
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_seeds_are_rejected() {
        assert!(ensure_unique_seeds(&[1, 2, 1]).is_err());
        assert!(ensure_unique_seeds(&[1, 2, 3]).is_ok());
    }

    #[test]
    fn resume_rejects_a_different_dirty_worktree_policy() {
        let directory = tempfile::tempdir().unwrap();
        let state = sample_state(directory.path());
        let config = CampaignArgs {
            profile: Profile::Dev,
            seeds: vec![1, 2],
            output_dir: directory.path().to_path_buf(),
            min_free_gib: 0,
            allow_dirty: true,
        };

        assert!(validate_resume(&state, &config, "abc", directory.path(), 1).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn dropping_an_owned_process_group_stops_its_child() {
        let mut command = Command::new("sh");
        command.args(["-c", "sleep 60"]);
        set_new_process_group(&mut command);
        let child = command.spawn().unwrap();
        let pid = child.id();

        drop(ProcessGroupChild::new(child));

        assert!(!process_exists(pid));
    }

    #[test]
    fn old_running_heartbeat_is_reported_as_stale() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = sample_state(directory.path());
        state.updated_unix_ms = unix_time_ms().saturating_sub(STALE_AFTER.as_millis() + 1);
        assert_eq!(status_snapshot(&state).monitor_state, "stale");
        state.state = CampaignPhase::Passed;
        assert_eq!(status_snapshot(&state).monitor_state, "passed");
    }

    #[test]
    fn live_seed_heartbeat_distinguishes_a_stale_worker_from_a_dead_run() {
        let directory = tempfile::tempdir().unwrap();
        let progress_path = directory.path().join("progress.json");
        let now = unix_time_ms();
        atomic_write_json(
            &progress_path,
            &crate::progress::RunProgress {
                format_version: 1,
                pid: 456,
                seed: 1,
                git_revision: Some("abc".to_string()),
                git_worktree_dirty: Some(false),
                work_root: directory.path().display().to_string(),
                command: vec!["readiness".to_string()],
                state: crate::progress::RunState::Running,
                current_check: Some("soak".to_string()),
                completed_checks: Vec::new(),
                started_unix_ms: now,
                updated_unix_ms: now,
                elapsed_ms: 1,
                error: None,
                final_report: None,
            },
        )
        .unwrap();
        let mut state = sample_state(directory.path());
        state.updated_unix_ms = now.saturating_sub(STALE_AFTER.as_millis() + 1);
        state.seed_runs[0].attempts.push(AttemptRecord {
            attempt: 1,
            state: AttemptPhase::Running,
            child_pid: Some(456),
            started_unix_ms: now,
            updated_unix_ms: now,
            elapsed_ms: 1,
            exit_code: None,
            report: directory.path().join("report.json").display().to_string(),
            progress: progress_path.display().to_string(),
            stdout: directory.path().join("stdout").display().to_string(),
            stderr: directory.path().join("stderr").display().to_string(),
            error: None,
        });

        let status = status_snapshot(&state);
        assert_eq!(status.monitor_state, "worker_stale_seed_alive");
        assert_eq!(status.current_check.as_deref(), Some("soak"));
    }

    #[test]
    fn campaign_state_is_published_atomically_and_round_trips() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(CAMPAIGN_FILE);
        let state = sample_state(directory.path());
        write_state(&path, &state).unwrap();
        let loaded = read_state(&path).unwrap();
        assert_eq!(loaded.campaign_id, state.campaign_id);
        assert_eq!(loaded.seeds, vec![1, 2]);
        let history = std::fs::read_to_string(directory.path().join(HISTORY_FILE)).unwrap();
        assert_eq!(history.lines().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn campaign_lock_rejects_a_second_worker() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(LOCK_FILE);
        let first = CampaignLock::acquire(&path).unwrap();
        assert!(CampaignLock::acquire(&path).is_err());
        drop(first);
        assert!(CampaignLock::acquire(&path).is_ok());
    }

    #[test]
    fn stop_writes_a_request_instead_of_signalling_a_stored_pid() {
        let directory = tempfile::tempdir().unwrap();
        let state = sample_state(directory.path());
        write_state(&directory.path().join(CAMPAIGN_FILE), &state).unwrap();
        stop(directory.path()).unwrap();
        let request = std::fs::read_to_string(directory.path().join(CANCEL_FILE)).unwrap();
        assert!(request.contains("test-campaign"));
        assert!(request.contains("123"));
    }

    fn sample_state(directory: &Path) -> CampaignState {
        let now = unix_time_ms();
        CampaignState {
            format_version: 1,
            campaign_id: "test-campaign".to_string(),
            state: CampaignPhase::Running,
            worker_pid: 123,
            git_revision: "abc".to_string(),
            git_worktree_dirty: false,
            allow_dirty: false,
            profile: "dev".to_string(),
            seeds: vec![1, 2],
            output_dir: directory.display().to_string(),
            work_root: directory.display().to_string(),
            min_free_bytes: 1,
            started_unix_ms: now,
            updated_unix_ms: now,
            elapsed_ms: 0,
            available_bytes: 10,
            current_seed: Some(1),
            current_attempt: Some(1),
            current_check: Some("differential".to_string()),
            seed_runs: vec![
                SeedRecord {
                    seed: 1,
                    attempts: Vec::new(),
                },
                SeedRecord {
                    seed: 2,
                    attempts: Vec::new(),
                },
            ],
            error: None,
        }
    }
}
