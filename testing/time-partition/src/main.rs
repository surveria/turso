mod concurrency;
mod crash;
mod db;
mod differential;
mod faults;
mod report;
mod soak;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use report::{CheckReport, RunReport};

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

    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Profile {
    Dev,
    Hour,
}

#[derive(Debug, Subcommand)]
enum Command {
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
    let cli = Cli::parse();
    if let Command::CrashChild {
        kind,
        database,
        marker,
        point,
        participant,
    } = &cli.command
    {
        return crash::run_child(*kind, database, marker, point, *participant);
    }

    let started = std::time::Instant::now();
    let mut run = RunReport::new(cli.seed, std::env::args().collect());
    match cli.command {
        Command::All { profile } => run_all(profile, cli.seed, &mut run)?,
        Command::Differential { steps } => {
            run.push(run_check("differential", || {
                differential::run(cli.seed, steps)
            }));
        }
        Command::Concurrency { iterations } => {
            run.push(run_check("concurrency", || concurrency::run(iterations)));
        }
        Command::Crash { iterations } => {
            run.push(run_check("crash", || crash::run(iterations)));
        }
        Command::Faults { iterations } => {
            run.push(run_check("faults", || faults::run(iterations)));
        }
        Command::Soak {
            duration,
            workers,
            active_days,
            retention_days,
        } => {
            run.push(run_check("soak", || {
                soak::run(
                    cli.seed,
                    soak::Config {
                        duration,
                        workers,
                        active_days,
                        retention_days,
                    },
                )
            }));
        }
        Command::CrashChild { .. } => unreachable!(),
    }
    run.finish(started.elapsed());

    let rendered = serde_json::to_string_pretty(&run)?;
    println!("{rendered}");
    if let Some(path) = cli.report {
        std::fs::write(&path, format!("{rendered}\n"))
            .with_context(|| format!("write report '{}'", path.display()))?;
    }
    if run.passed() {
        Ok(())
    } else {
        anyhow::bail!(
            "one or more readiness checks failed; rerun with --seed {}",
            cli.seed
        )
    }
}

fn run_all(profile: Profile, seed: u64, run: &mut RunReport) -> Result<()> {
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

    run.push(run_check("differential", || differential::run(seed, steps)));
    run.push(run_check("concurrency", || concurrency::run(schedules)));
    run.push(run_check("crash", || crash::run(crash_iterations)));
    run.push(run_check("faults", || faults::run(fault_iterations)));
    run.push(run_check("soak", || soak::run(seed, soak_config)));
    Ok(())
}

fn run_check(name: &str, check: impl FnOnce() -> Result<serde_json::Value>) -> CheckReport {
    let started = std::time::Instant::now();
    match check() {
        Ok(details) => CheckReport::passed(name, started.elapsed(), details),
        Err(error) => CheckReport::failed(name, started.elapsed(), format!("{error:#}")),
    }
}
