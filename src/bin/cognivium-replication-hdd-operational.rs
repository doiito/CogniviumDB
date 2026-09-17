use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use cogniviumdb::hdd_benchmark::report::{OperationalCacheMode, OperationalInterferenceMode};
use cogniviumdb::hdd_benchmark::runner::{OperationalRunConfig, run_operational_scenario};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CacheMode {
    Warm,
    Cold,
}

impl From<CacheMode> for OperationalCacheMode {
    fn from(value: CacheMode) -> Self {
        match value {
            CacheMode::Warm => Self::Warm,
            CacheMode::Cold => Self::Cold,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum InterferenceMode {
    IdleQd1,
    ForegroundQueryRead,
    CheckpointWrite,
}

impl From<InterferenceMode> for OperationalInterferenceMode {
    fn from(value: InterferenceMode) -> Self {
        match value {
            InterferenceMode::IdleQd1 => Self::IdleQd1,
            InterferenceMode::ForegroundQueryRead => Self::ForegroundQueryRead,
            InterferenceMode::CheckpointWrite => Self::CheckpointWrite,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    about = "Generate one fail-closed physical-HDD operational replication report",
    version
)]
struct Arguments {
    #[arg(long)]
    selection: PathBuf,
    #[arg(long)]
    package_root: PathBuf,
    #[arg(long)]
    package_manifest: PathBuf,
    #[arg(long)]
    workspace: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, value_enum)]
    cache_mode: CacheMode,
    #[arg(long, value_enum)]
    interference_mode: InterferenceMode,
    #[arg(long)]
    host_exclusive: bool,
    #[arg(long, env = "COGNIVIUM_HDD_COLD_OPT_IN")]
    cold_opt_in_token: Option<String>,
    #[arg(long)]
    cold_lock_path: Option<PathBuf>,
    #[arg(long)]
    foreground_root: Option<PathBuf>,
    #[arg(long)]
    foreground_manifest: Option<PathBuf>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    let output = arguments.output.clone();
    let digest = run_operational_scenario(OperationalRunConfig {
        selection: arguments.selection,
        package_root: arguments.package_root,
        package_manifest: arguments.package_manifest,
        workspace: arguments.workspace,
        output: output.clone(),
        cache_mode: arguments.cache_mode.into(),
        interference_mode: arguments.interference_mode.into(),
        host_exclusive: arguments.host_exclusive,
        cold_opt_in_token: arguments.cold_opt_in_token,
        cold_lock_path: arguments.cold_lock_path,
        foreground_root: arguments.foreground_root,
        foreground_manifest: arguments.foreground_manifest,
    })?;
    println!(
        "{}",
        serde_json::json!({
            "status": "operational_report_created",
            "output": output,
            "digest": digest,
        })
    );
    Ok(())
}
