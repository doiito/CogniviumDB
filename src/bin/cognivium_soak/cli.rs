use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "cognivium-soak",
    about = "Process-isolated CogniviumDB durability certification runner",
    version
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Freeze a new immutable soak plan without opening the database.
    Init(InitArgs),
    /// Run supervised worker attempts until the selected boundary is reached.
    Run(RunArgs),
    /// Verify and print the committed control-chain state without mutation.
    Inspect(InspectArgs),
    /// Seal and publish the immutable final report for a completed run.
    Report(ReportArgs),
    /// Internal single-window process entrypoint.
    #[command(hide = true)]
    Worker(WorkerArgs),
}

#[derive(Debug, Clone, Args)]
pub struct RuntimeRootsArgs {
    #[command(flatten)]
    pub learned_sparse: crate::learned_sparse_options::LearnedSparseOptions,
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub control_root: PathBuf,
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub database_root: PathBuf,
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub backup_root: PathBuf,
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub restore_root: PathBuf,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum TierArg {
    Smoke,
    Initial24h,
    Candidate7d,
    Production30d,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, ValueEnum)]
pub enum ProfileArg {
    CoreDurable,
    ProductionComplete,
}

#[derive(Debug, Args)]
pub struct InitArgs {
    #[command(flatten)]
    pub roots: RuntimeRootsArgs,
    /// 40- or 64-character lowercase hexadecimal source revision.
    #[arg(long)]
    pub revision: String,
    #[arg(long, default_value_t = false)]
    pub dirty: bool,
    #[arg(long, value_enum, default_value_t = TierArg::Smoke)]
    pub tier: TierArg,
    #[arg(long, value_enum, default_value_t = ProfileArg::CoreDurable)]
    pub profile: ProfileArg,
    #[arg(long, default_value_t = 7_649_823_451_u64)]
    pub seed: u64,
    #[arg(long)]
    pub min_windows: Option<u64>,
    #[arg(long)]
    pub max_events: Option<u64>,
    #[arg(long, default_value_t = 3)]
    pub max_attempts_per_event: u32,
    #[arg(long, default_value_t = 1_000)]
    pub window_target_ms: u64,
    #[arg(long, default_value_t = 60_000)]
    pub max_window_gap_ms: u64,
    #[arg(long, default_value_t = 300_000)]
    pub window_deadline_ms: u64,
    /// Maximum authority suffix records replayed from a durable accelerator.
    #[arg(long, default_value_t = 4_096)]
    pub authority_max_tail_records: u64,
    /// Maximum authority mutations between complete chain rescans.
    #[arg(long, default_value_t = 32_768)]
    pub authority_full_rescan_records: u64,
    /// Maximum accumulated active time between complete chain rescans.
    #[arg(long, default_value_t = 86_400_000)]
    pub authority_full_rescan_ms: u64,
    /// Profile-specific default is used when omitted.
    #[arg(long)]
    pub tenant_count: Option<u16>,
    /// Profile-specific default is used when omitted.
    #[arg(long)]
    pub embedding_dimensions: Option<u16>,
    #[arg(long)]
    pub ingests_per_window: Option<u32>,
    #[arg(long)]
    pub current_queries_per_window: Option<u32>,
    #[arg(long)]
    pub historical_queries_per_window: Option<u32>,
    #[arg(long)]
    pub retrieval_queries_per_window: Option<u32>,
    #[arg(long)]
    pub memory_operations_per_window: Option<u32>,
    #[arg(long)]
    pub graph_queries_per_window: Option<u32>,
    #[arg(long)]
    pub verify_every_windows: Option<u32>,
    #[arg(long)]
    pub checkpoint_every_windows: Option<u32>,
    #[arg(long)]
    pub backup_every_windows: Option<u32>,
    #[arg(long)]
    pub restore_every_windows: Option<u32>,
    #[arg(long)]
    pub index_every_windows: Option<u32>,
    #[arg(long)]
    pub memory_maintenance_every_windows: Option<u32>,
    #[arg(long)]
    pub graph_maintenance_every_windows: Option<u32>,
    #[arg(long)]
    pub fault_every_windows: Option<u32>,
    #[arg(long)]
    pub max_backup_generations: Option<u16>,
    #[arg(long)]
    pub max_results_per_operation: Option<u32>,
    #[arg(long)]
    pub max_text_bytes: Option<u32>,
    #[arg(long)]
    pub max_query_scan_rows: Option<u64>,
    #[arg(long)]
    pub max_query_join_rows: Option<u64>,
}

#[derive(Debug, Args)]
pub struct RunArgs {
    #[command(flatten)]
    pub roots: RuntimeRootsArgs,
    /// Optional per-invocation attempt boundary. It does not change the plan.
    #[arg(long)]
    pub max_attempts: Option<u64>,
    /// Worker executable override used by process-fault tests.
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub worker_program: Option<PathBuf>,
    /// Explicit environment variable name allowlist for the worker.
    #[arg(long, value_delimiter = ',')]
    pub inherit_env: Vec<String>,
    #[arg(long, default_value_t = 50)]
    pub poll_interval_ms: u64,
    #[arg(long, default_value_t = 5_000)]
    pub terminate_grace_ms: u64,
    #[arg(long, default_value_t = 1_000)]
    pub pipe_drain_grace_ms: u64,
    #[arg(long, default_value_t = 1_048_576)]
    pub max_stderr_bytes: u64,
}

#[derive(Debug, Args)]
pub struct InspectArgs {
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub control_root: PathBuf,
}

#[derive(Debug, Args)]
pub struct ReportArgs {
    #[command(flatten)]
    pub roots: RuntimeRootsArgs,
}

#[derive(Debug, Args)]
pub struct WorkerArgs {
    #[command(flatten)]
    pub roots: RuntimeRootsArgs,
    #[arg(long, value_name = "ABSOLUTE_PATH")]
    pub soak_request: PathBuf,
    #[cfg(feature = "fault-injection")]
    #[command(flatten)]
    pub faults: crate::worker_fault::WorkerFaultArgs,
}
