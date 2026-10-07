#![forbid(unsafe_code)]

#[path = "cognivium_soak/backup_restore.rs"]
mod backup_restore;
#[path = "cognivium_soak/cli.rs"]
mod cli;
#[path = "cognivium_soak/command.rs"]
mod command;
#[path = "cognivium_soak/durable_generation.rs"]
mod durable_generation;
#[path = "cognivium_soak/environment.rs"]
mod environment;
#[path = "cognivium_soak/error.rs"]
mod error;
#[path = "cognivium_soak/identity.rs"]
mod identity;
#[path = "cognivium_soak/index_registry.rs"]
mod index_registry;
#[path = "cognivium_soak/mounts.rs"]
mod mounts;
#[path = "cognivium_soak/oracle.rs"]
mod oracle;
#[path = "cognivium_soak/paths.rs"]
mod paths;
#[path = "cognivium_soak/profile/mod.rs"]
mod profile;
#[path = "cognivium_soak/report.rs"]
mod report;
#[path = "cognivium_soak/resources.rs"]
mod resources;
#[path = "cognivium_soak/runtime_config.rs"]
mod runtime_config;
#[path = "cognivium_soak/supervisor.rs"]
mod supervisor;
#[path = "cognivium_soak/window_program/mod.rs"]
mod window_program;
#[path = "cognivium_soak/worker.rs"]
mod worker;
#[path = "cognivium_soak/worker_fault.rs"]
mod worker_fault;
#[path = "cognivium_soak/worker_latency.rs"]
mod worker_latency;
#[path = "cognivium_soak/workload/mod.rs"]
mod workload;

use clap::Parser;

#[path = "shared/learned_sparse_options.rs"]
mod learned_sparse_options;

// Shared opt-in asset fixture; some helpers are only used by the inference target.
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../tests/sparse_real_model/assets.rs"]
mod assets;
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../tests/sparse_real_model/fixture_config.rs"]
mod fixture_config;

#[cfg(test)]
#[path = "shared/paired_samples.rs"]
mod paired_samples;

use crate::cli::Cli;

fn main() {
    if let Err(error) = command::execute(Cli::parse()) {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
