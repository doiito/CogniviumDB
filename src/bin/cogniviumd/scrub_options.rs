use clap::Args;
use cogniviumdb::{DatabaseConfig, ReplicationScrubConfig};

#[derive(Debug, Clone, Args)]
pub(super) struct ScrubOptions {
    /// Enable bounded background integrity coverage for the active generation.
    #[arg(
        long = "replica-scrub",
        env = "COGNIVIUM_REPLICA_SCRUB",
        default_value_t = false
    )]
    enabled: bool,
    #[arg(
        long = "replica-scrub-control-memory-bytes",
        env = "COGNIVIUM_REPLICA_SCRUB_CONTROL_MEMORY_BYTES",
        default_value_t = 1024_usize * 1024
    )]
    control_memory_bytes: usize,
    #[arg(
        long = "replica-scrub-tree-memory-bytes",
        env = "COGNIVIUM_REPLICA_SCRUB_TREE_MEMORY_BYTES",
        default_value_t = 128_usize * 1024 * 1024
    )]
    tree_memory_bytes: usize,
    #[arg(
        long = "replica-scrub-payload-bytes",
        env = "COGNIVIUM_REPLICA_SCRUB_PAYLOAD_BYTES",
        default_value_t = 64_u64 * 1024 * 1024
    )]
    payload_bytes: u64,
    #[arg(
        long = "replica-scrub-leaves",
        env = "COGNIVIUM_REPLICA_SCRUB_LEAVES",
        default_value_t = 1024
    )]
    leaves: u64,
    #[arg(
        long = "replica-scrub-files",
        env = "COGNIVIUM_REPLICA_SCRUB_FILES",
        default_value_t = 1
    )]
    /// V1 receipts prove one file unit; values other than one fail validation.
    files: u64,
    #[arg(
        long = "replica-scrub-sidecar-bytes",
        env = "COGNIVIUM_REPLICA_SCRUB_SIDECAR_BYTES",
        default_value_t = 64_u64 * 1024 * 1024
    )]
    sidecar_bytes: u64,
    /// Page size used by the bounded integrity-sidecar cache.
    #[arg(
        long = "replica-scrub-sidecar-page-bytes",
        env = "COGNIVIUM_REPLICA_SCRUB_SIDECAR_PAGE_BYTES",
        default_value_t = 64_usize * 1024
    )]
    sidecar_page_bytes: usize,
    /// Number of bounded integrity-sidecar cache pages.
    #[arg(
        long = "replica-scrub-sidecar-cache-slots",
        env = "COGNIVIUM_REPLICA_SCRUB_SIDECAR_CACHE_SLOTS",
        default_value_t = 2
    )]
    sidecar_cache_slots: usize,
    #[arg(
        long = "replica-scrub-deadline-ms",
        env = "COGNIVIUM_REPLICA_SCRUB_DEADLINE_MS",
        default_value_t = 30_000
    )]
    deadline_millis: u64,
    #[arg(
        long = "replica-scrub-interval-ms",
        env = "COGNIVIUM_REPLICA_SCRUB_INTERVAL_MS",
        default_value_t = 60_000
    )]
    interval_millis: u64,
    #[arg(
        long = "replica-scrub-failure-backoff-ms",
        env = "COGNIVIUM_REPLICA_SCRUB_FAILURE_BACKOFF_MS",
        default_value_t = 5_u64 * 60_000
    )]
    failure_backoff_millis: u64,
}

impl ScrubOptions {
    pub(super) fn apply(&self, config: &mut DatabaseConfig) {
        config.replication_scrub = ReplicationScrubConfig {
            enabled: self.enabled,
            control_memory_hard_bytes: self.control_memory_bytes,
            maximum_tree_memory_bytes: self.tree_memory_bytes,
            maximum_payload_bytes_per_batch: self.payload_bytes,
            maximum_leaves_per_batch: self.leaves,
            maximum_files_per_batch: self.files,
            maximum_sidecar_bytes_per_open: self.sidecar_bytes,
            sidecar_page_bytes: self.sidecar_page_bytes,
            sidecar_cache_slots: self.sidecar_cache_slots,
            batch_deadline_millis: self.deadline_millis,
            interval_millis: self.interval_millis,
            failure_backoff_millis: self.failure_backoff_millis,
        };
    }
}
