use std::time::Duration;

use serde::Serialize;

#[derive(Debug, Serialize)]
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
}

#[derive(Debug, Serialize)]
pub struct RunReport {
    format_version: u32,
    seed: u64,
    command: Vec<String>,
    git_revision: Option<String>,
    git_worktree_dirty: Option<bool>,
    passed: bool,
    elapsed_ms: u128,
    checks: Vec<CheckReport>,
}

impl RunReport {
    pub fn new(seed: u64, command: Vec<String>) -> Self {
        Self {
            format_version: 1,
            seed,
            command,
            git_revision: git_revision(),
            git_worktree_dirty: git_worktree_dirty(),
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
}

fn git_revision() -> Option<String> {
    let output = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn git_worktree_dirty() -> Option<bool> {
    let output = std::process::Command::new("git")
        .args(["status", "--porcelain", "--untracked-files=normal"])
        .output()
        .ok()?;
    output.status.success().then_some(!output.stdout.is_empty())
}
