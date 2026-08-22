mod campaign;
mod concurrency;
mod crash;
mod db;
mod differential;
mod faults;
mod progress;
mod report;
mod soak;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use progress::ProgressReporter;
use report::{CheckReport, RunReport};
use serde::{Deserialize, Serialize};

const DEFAULT_SEED: u64 = 0x5eed_d41f_f11e_2026;

#[derive(Debug, Parser)]
#[command(about = "Native daily-partition production-readiness harness")]
struct Cli {
    /// Deterministic seed printed in every report and reproduction command.
    #[arg(long, global = true, default_value_t = DEFAULT_SEED)]
    seed: u64,

    /// Write the machine-readable report to this path.
    #[arg(long, global = true)]
    report: Option<PathBuf>,

    /// Directory whose filesystem receives every temporary workload database.
    #[arg(long, global = true)]
    work_root: Option<PathBuf>,

    /// Atomically updated heartbeat and current-check JSON file.
    #[arg(long, global = true)]
    progress: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Profile {
    Dev,
    Hour,
}

impl Profile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dev => "dev",
            Self::Hour => "hour",
        }
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Manage a resumable multi-seed long-running qualification campaign.
    Campaign {
        #[command(subcommand)]
        command: campaign::CampaignCommand,
    },
    /// Run the repeatable release gate (all checks plus a configured soak).
    All {
        #[arg(long, value_enum, default_value_t = Profile::Dev)]
        profile: Profile,
    },
    /// Compare generated recorder workflows with an ordinary single-file DB.
    Differential {
        #[arg(long, default_value_t = 2_000)]
        steps: u64,
    },
    /// Run exact, non-racy reader/writer/retention schedules.
    Concurrency {
        #[arg(long, default_value_t = 25)]
        iterations: u32,
    },
    /// Kill child processes at every group-commit and retirement boundary.
    Crash {
        #[arg(long, default_value_t = 3)]
        iterations: u32,
    },
    /// Inject recoverable errors before durable commit/retirement decisions.
    Faults {
        #[arg(long, default_value_t = 5)]
        iterations: u32,
    },
    /// Exercise concurrent recorder lifecycles for a fixed duration.
    Soak {
        #[arg(long, default_value = "300s", value_parser = parse_duration)]
        duration: Duration,
        #[arg(long, default_value_t = 4)]
        workers: usize,
        #[arg(long, default_value_t = 14)]
        active_days: u32,
        #[arg(long, default_value_t = 7)]
        retention_days: usize,
    },
    /// Internal child used by the crash matrix. Do not invoke directly.
    #[command(hide = true)]
    CrashChild {
        #[arg(long)]
        kind: crash::ChildKind,
        #[arg(long)]
        database: PathBuf,
        #[arg(long)]
        marker: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long)]
        participant: Option<usize>,
    },
    /// Internal detached campaign worker. Do not invoke directly.
    #[command(hide = true)]
    CampaignWorker {
        #[command(flatten)]
        config: campaign::CampaignArgs,
        #[arg(long)]
        resume: bool,
    },
}

fn parse_duration(value: &str) -> std::result::Result<Duration, String> {
    let value = value.trim();
    let (number, multiplier) = if let Some(value) = value.strip_suffix("ms") {
        (value, 1_u64)
    } else if let Some(value) = value.strip_suffix('s') {
        (value, 1_000)
    } else if let Some(value) = value.strip_suffix('m') {
        (value, 60_000)
    } else if let Some(value) = value.strip_suffix('h') {
        (value, 3_600_000)
    } else {
        return Err("duration must end in ms, s, m, or h".to_string());
    };
    let amount = number
        .parse::<u64>()
        .map_err(|_| format!("invalid duration '{value}'"))?;
    Ok(Duration::from_millis(amount.saturating_mul(multiplier)))
}

fn main() -> Result<()> {
    let Cli {
        seed,
        report,
        work_root,
        progress,
        command,
    } = Cli::parse();
    match command {
        Command::CrashChild {
            kind,
            database,
            marker,
            point,
            participant,
        } => crash::run_child(kind, &database, &marker, &point, participant),
        Command::Campaign { command } => campaign::execute(command, work_root),
        Command::CampaignWorker { config, resume } => {
            campaign::run_hidden(config, work_root, resume)
        }
        command => run_regular(Cli {
            seed,
            report,
            work_root,
            progress,
            command,
        }),
    }
}

fn run_regular(cli: Cli) -> Result<()> {
    let work_root = prepare_work_root(cli.work_root.as_deref())?;
    let command: Vec<String> = std::env::args().collect();

    let started = std::time::Instant::now();
    let mut run = RunReport::new(cli.seed, command.clone(), &work_root);
    let progress =
        ProgressReporter::new(cli.progress, cli.seed, command, &run, cli.report.as_deref())?;
    let checks = match cli.command {
        Command::All { profile } => run_all(profile, cli.seed, &work_root, &mut run, &progress),
        Command::Differential { steps } => {
            run_and_record("differential", &mut run, &progress, || {
                differential::run(cli.seed, steps, &work_root)
            })
        }
        Command::Concurrency { iterations } => {
            run_and_record("concurrency", &mut run, &progress, || {
                concurrency::run(iterations, &work_root)
            })
        }
        Command::Crash { iterations } => run_and_record("crash", &mut run, &progress, || {
            crash::run(iterations, &work_root)
        }),
        Command::Faults { iterations } => run_and_record("faults", &mut run, &progress, || {
            faults::run(iterations, &work_root)
        }),
        Command::Soak {
            duration,
            workers,
            active_days,
            retention_days,
        } => run_and_record("soak", &mut run, &progress, || {
            soak::run(
                cli.seed,
                soak::Config {
                    duration,
                    workers,
                    active_days,
                    retention_days,
                },
                &work_root,
            )
        }),
        Command::CrashChild { .. } => unreachable!(),
        Command::Campaign { .. } | Command::CampaignWorker { .. } => unreachable!(),
    };
    if let Err(error) = checks {
        let message = format!("{error:#}");
        progress.finish(false, Some(message))?;
        return Err(error);
    }
    run.finish(started.elapsed());

    let rendered = match serde_json::to_string_pretty(&run) {
        Ok(rendered) => rendered,
        Err(error) => {
            progress.finish(false, Some(format!("serialize final report: {error}")))?;
            return Err(error.into());
        }
    };
    println!("{rendered}");
    if let Some(path) = &cli.report {
        if let Err(error) = std::fs::write(path, format!("{rendered}\n"))
            .with_context(|| format!("write report '{}'", path.display()))
        {
            progress.finish(false, Some(format!("{error:#}")))?;
            return Err(error);
        }
    }
    if run.passed() {
        progress.finish(true, None)?;
        Ok(())
    } else {
        let error = format!(
            "one or more readiness checks failed; rerun with --seed {}",
            cli.seed
        );
        progress.finish(false, Some(error.clone()))?;
        anyhow::bail!(error)
    }
}

fn prepare_work_root(configured: Option<&Path>) -> Result<PathBuf> {
    let root = configured.map_or_else(std::env::temp_dir, Path::to_path_buf);
    std::fs::create_dir_all(&root)
        .with_context(|| format!("create readiness work root '{}'", root.display()))?;
    root.canonicalize()
        .with_context(|| format!("canonicalize readiness work root '{}'", root.display()))
}

fn run_all(
    profile: Profile,
    seed: u64,
    work_root: &Path,
    run: &mut RunReport,
    progress: &ProgressReporter,
) -> Result<()> {
    let (steps, schedules, crash_iterations, fault_iterations, soak_config) = match profile {
        Profile::Dev => (
            1_000,
            10,
            1,
            2,
            soak::Config {
                duration: Duration::from_secs(30),
                workers: 4,
                active_days: 14,
                retention_days: 7,
            },
        ),
        Profile::Hour => (
            5_000,
            250,
            10,
            25,
            soak::Config {
                duration: Duration::from_secs(45 * 60),
                workers: 8,
                active_days: 90,
                retention_days: 30,
            },
        ),
    };

    run_and_record("differential", run, progress, || {
        differential::run(seed, steps, work_root)
    })?;
    run_and_record("concurrency", run, progress, || {
        concurrency::run(schedules, work_root)
    })?;
    run_and_record("crash", run, progress, || {
        crash::run(crash_iterations, work_root)
    })?;
    run_and_record("faults", run, progress, || {
        faults::run(fault_iterations, work_root)
    })?;
    run_and_record("soak", run, progress, || {
        soak::run(seed, soak_config, work_root)
    })?;
    Ok(())
}

fn run_and_record(
    name: &str,
    run: &mut RunReport,
    progress: &ProgressReporter,
    check: impl FnOnce() -> Result<serde_json::Value>,
) -> Result<()> {
    progress.start_check(name)?;
    let check = run_check(name, check);
    progress.finish_check(&check)?;
    run.push(check);
    Ok(())
}

fn run_check(name: &str, check: impl FnOnce() -> Result<serde_json::Value>) -> CheckReport {
    let started = std::time::Instant::now();
    match check() {
        Ok(details) => CheckReport::passed(name, started.elapsed(), details),
        Err(error) => CheckReport::failed(name, started.elapsed(), format!("{error:#}")),
    }
}
