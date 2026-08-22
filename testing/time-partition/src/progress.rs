use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::report::{unix_time_ms, CheckReport, RunReport};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Running,
    Passed,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CompletedCheck {
    pub name: String,
    pub passed: bool,
    pub elapsed_ms: u128,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RunProgress {
    pub format_version: u32,
    pub pid: u32,
    pub seed: u64,
    pub git_revision: Option<String>,
    pub git_worktree_dirty: Option<bool>,
    pub work_root: String,
    pub command: Vec<String>,
    pub state: RunState,
    pub current_check: Option<String>,
    pub completed_checks: Vec<CompletedCheck>,
    pub started_unix_ms: u128,
    pub updated_unix_ms: u128,
    pub elapsed_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_report: Option<String>,
}

struct Shared {
    path: PathBuf,
    started: Instant,
    snapshot: Mutex<RunProgress>,
    wake: Condvar,
    stopped: Mutex<bool>,
    write_error: Mutex<Option<String>>,
}

pub struct ProgressReporter {
    shared: Option<Arc<Shared>>,
    heartbeat: Option<JoinHandle<()>>,
}

impl ProgressReporter {
    pub fn new(
        path: Option<PathBuf>,
        seed: u64,
        command: Vec<String>,
        report: &RunReport,
        final_report: Option<&Path>,
    ) -> Result<Self> {
        let Some(path) = path else {
            return Ok(Self {
                shared: None,
                heartbeat: None,
            });
        };
        let now = unix_time_ms();
        let shared = Arc::new(Shared {
            path,
            started: Instant::now(),
            snapshot: Mutex::new(RunProgress {
                format_version: 1,
                pid: std::process::id(),
                seed,
                git_revision: report.git_revision().map(str::to_string),
                git_worktree_dirty: report.git_worktree_dirty(),
                work_root: report.work_root().to_string(),
                command,
                state: RunState::Running,
                current_check: None,
                completed_checks: Vec::new(),
                started_unix_ms: now,
                updated_unix_ms: now,
                elapsed_ms: 0,
                error: None,
                final_report: final_report.map(|path| path.display().to_string()),
            }),
            wake: Condvar::new(),
            stopped: Mutex::new(false),
            write_error: Mutex::new(None),
        });
        write_current(&shared)?;
        let thread_shared = shared.clone();
        let heartbeat = std::thread::Builder::new()
            .name("partition-progress".to_string())
            .spawn(move || heartbeat_loop(&thread_shared))
            .context("spawn readiness progress heartbeat")?;
        Ok(Self {
            shared: Some(shared),
            heartbeat: Some(heartbeat),
        })
    }

    pub fn start_check(&self, name: &str) -> Result<()> {
        self.update(|snapshot| snapshot.current_check = Some(name.to_string()))
    }

    pub fn finish_check(&self, check: &CheckReport) -> Result<()> {
        self.update(|snapshot| {
            snapshot.current_check = None;
            snapshot.completed_checks.push(CompletedCheck {
                name: check.name().to_string(),
                passed: check.is_passed(),
                elapsed_ms: check.elapsed_ms(),
            });
        })
    }

    pub fn finish(mut self, passed: bool, error: Option<String>) -> Result<()> {
        self.update(|snapshot| {
            snapshot.state = if passed {
                RunState::Passed
            } else {
                RunState::Failed
            };
            snapshot.current_check = None;
            snapshot.error = error;
        })?;
        self.stop_heartbeat();
        self.check_write_error()
    }

    fn update(&self, update: impl FnOnce(&mut RunProgress)) -> Result<()> {
        let Some(shared) = &self.shared else {
            return Ok(());
        };
        check_write_error(shared)?;
        let mut snapshot = shared.snapshot.lock().expect("progress mutex poisoned");
        update(&mut snapshot);
        refresh_time(&mut snapshot, shared.started);
        atomic_write_json(&shared.path, &*snapshot)
    }

    fn check_write_error(&self) -> Result<()> {
        if let Some(shared) = &self.shared {
            check_write_error(shared)?;
        }
        Ok(())
    }

    fn stop_heartbeat(&mut self) {
        let Some(shared) = &self.shared else {
            return;
        };
        *shared.stopped.lock().expect("progress stop mutex poisoned") = true;
        shared.wake.notify_all();
        if let Some(heartbeat) = self.heartbeat.take() {
            heartbeat.join().expect("progress heartbeat panicked");
        }
    }
}

impl Drop for ProgressReporter {
    fn drop(&mut self) {
        self.stop_heartbeat();
    }
}

fn heartbeat_loop(shared: &Arc<Shared>) {
    loop {
        let stopped = shared.stopped.lock().expect("progress stop mutex poisoned");
        let (stopped, _) = shared
            .wake
            .wait_timeout(stopped, HEARTBEAT_INTERVAL)
            .expect("progress condvar mutex poisoned");
        if *stopped {
            return;
        }
        drop(stopped);

        let mut snapshot = shared.snapshot.lock().expect("progress mutex poisoned");
        refresh_time(&mut snapshot, shared.started);
        if let Err(error) = atomic_write_json(&shared.path, &*snapshot) {
            *shared
                .write_error
                .lock()
                .expect("progress error mutex poisoned") = Some(format!("{error:#}"));
            return;
        }
    }
}

fn write_current(shared: &Shared) -> Result<()> {
    let snapshot = shared.snapshot.lock().expect("progress mutex poisoned");
    atomic_write_json(&shared.path, &*snapshot)
}

fn refresh_time(snapshot: &mut RunProgress, started: Instant) {
    snapshot.updated_unix_ms = unix_time_ms();
    snapshot.elapsed_ms = started.elapsed().as_millis();
}

fn check_write_error(shared: &Shared) -> Result<()> {
    if let Some(error) = shared
        .write_error
        .lock()
        .expect("progress error mutex poisoned")
        .take()
    {
        anyhow::bail!("readiness progress heartbeat failed: {error}");
    }
    Ok(())
}

pub fn atomic_write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create progress directory '{}'", parent.display()))?;
    let temporary = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("create temporary progress file in '{}'", parent.display()))?;
    let mut writer = BufWriter::new(temporary.reopen()?);
    serde_json::to_writer_pretty(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    drop(writer);
    temporary
        .persist(path)
        .map_err(|error| error.error)
        .with_context(|| format!("publish progress file '{}'", path.display()))?;
    Ok(())
}

pub fn read_progress(path: &Path) -> Result<RunProgress> {
    let bytes =
        std::fs::read(path).with_context(|| format!("read progress file '{}'", path.display()))?;
    serde_json::from_slice(&bytes)
        .with_context(|| format!("parse progress file '{}'", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::RunReport;

    #[test]
    fn progress_file_records_check_transitions_and_terminal_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("progress.json");
        let report = RunReport::new(42, vec!["readiness".to_string()], directory.path());
        let progress = ProgressReporter::new(
            Some(path.clone()),
            42,
            vec!["readiness".to_string()],
            &report,
            Some(Path::new("report.json")),
        )
        .unwrap();

        progress.start_check("differential").unwrap();
        assert_eq!(
            read_progress(&path).unwrap().current_check.as_deref(),
            Some("differential")
        );
        let check = CheckReport::passed(
            "differential",
            Duration::from_millis(17),
            serde_json::json!({}),
        );
        progress.finish_check(&check).unwrap();
        progress.finish(true, None).unwrap();

        let snapshot = read_progress(&path).unwrap();
        assert_eq!(snapshot.state, RunState::Passed);
        assert!(snapshot.current_check.is_none());
        assert_eq!(snapshot.completed_checks.len(), 1);
        assert_eq!(snapshot.completed_checks[0].elapsed_ms, 17);
    }
}
