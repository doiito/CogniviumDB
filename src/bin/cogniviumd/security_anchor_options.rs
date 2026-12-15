use clap::Subcommand;
use std::path::PathBuf;

#[derive(Debug, Subcommand)]
pub(super) enum Action {
    /// Explicit host initialization; the independent private directory must exist.
    InitializeSource,
    BindTenant {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        idempotency_key: String,
    },
    BootstrapTenant {
        #[arg(long)]
        tenant: String,
    },
    PublishPolicy {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        document: PathBuf,
        #[arg(long)]
        expected_generation: Option<u64>,
        #[arg(long)]
        idempotency_key: String,
        /// Explicit first-policy privilege; never overrides an existing policy.
        #[arg(long, default_value_t = false)]
        bootstrap: bool,
    },
    Refresh,
}
