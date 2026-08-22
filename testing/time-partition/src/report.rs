use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CheckReport {
    name: String,
    passed: bool,
    elapsed_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl CheckReport {
    pub fn passed(name: &str, elapsed: Duration, details: serde_json::Value) -> Self {
        Self {
            name: name.to_string(),
            passed: true,
            elapsed_ms: elapsed.as_millis(),
            details: Some(details),
            error: None,
        }
    }

    pub fn failed(name: &str, elapsed: Duration, error: String) -> Self {
        Self {
            name: name.to_string(),
            passed: false,
            elapsed_ms: elapsed.as_millis(),
            details: None,
            error: Some(error),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn is_passed(&self) -> bool {
        self.passed
    }

    pub fn elapsed_ms(&self) -> u128 {
        self.elapsed_ms
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RunReport {
    format_version: u32,
    seed: u64,
    command: Vec<String>,
    git_revision: Option<String>,
    git_worktree_dirty: Option<bool>,
    work_root: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    work_root_device: Option<u64>,
    passed: bool,
    elapsed_ms: u128,
    checks: Vec<CheckReport>,
}

impl RunReport {
    pub fn new(seed: u64, command: Vec<String>, work_root: &Path) -> Self {
        Self {
            format_version: 1,
            seed,
            command,
            git_revision: git_revision(),
            git_worktree_dirty: git_worktree_dirty(),
            work_root: work_root.display().to_string(),
            work_root_device: work_root_device(work_root),
            passed: true,
            elapsed_ms: 0,
            checks: Vec::new(),
        }
    }

    pub fn push(&mut self, check: CheckReport) {
        self.passed &= check.passed;
        self.checks.push(check);
    }

    pub fn finish(&mut self, elapsed: Duration) {
        self.elapsed_ms = elapsed.as_millis();
    }

    pub fn passed(&self) -> bool {
        self.passed
    }

    pub fn git_revision(&self) -> Option<&str> {
        self.git_revision.as_deref()
    }

    pub fn git_worktree_dirty(&self) -> Option<bool> {
        self.git_worktree_dirty
    }

    pub fn work_root(&self) -> &str {
        &self.work_root
    }
}

pub(crate) fn git_revision() -> Option<String> {
    let output = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub(crate) fn git_worktree_dirty() -> Option<bool> {
    let output = std::process::Command::new("git")
        .args(["status", "--porcelain", "--untracked-files=normal"])
        .output()
        .ok()?;
    output.status.success().then_some(!output.stdout.is_empty())
}

pub(crate) fn unix_time_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(unix)]
fn work_root_device(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;

    std::fs::metadata(path).ok().map(|metadata| metadata.dev())
}

#[cfg(not(unix))]
fn work_root_device(_path: &Path) -> Option<u64> {
    None
}
