use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, ManagedReplicaInstallRequest,
    ManagedReplicaSeedRequest,
};
use serde::Serialize;

const MIN_DEADLINE_SECONDS: u64 = 60;
const MAX_DEADLINE_SECONDS: u64 = 24 * 60 * 60;

#[derive(Debug, Parser)]
#[command(
    about = "Initialize, advance, and verify offline managed CogniviumDB replicas",
    version
)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize an immutable managed replica generation from a verified backup.
    Seed(SeedArguments),
    /// Advance an offline managed replica from a local immutable package spool.
    Install(InstallArguments),
    /// Open and fully verify the CURRENT managed replica generation.
    Verify(VerifyArguments),
}

#[derive(Debug, Args)]
struct SeedArguments {
    #[arg(long)]
    replica_root: PathBuf,
    #[arg(long)]
    backup: PathBuf,
    #[arg(long)]
    lineage: String,
    #[arg(long)]
    source: String,
    #[arg(long)]
    term: u64,
}

#[derive(Debug, Args)]
struct InstallArguments {
    #[arg(long)]
    replica_root: PathBuf,
    #[arg(long)]
    package_spool: PathBuf,
    #[arg(long)]
    target_head: u64,
    #[arg(long, default_value_t = 6 * 60 * 60)]
    deadline_seconds: u64,
    #[arg(long, default_value_t = 65_536)]
    maximum_packages: usize,
    #[arg(long, default_value_t = 1_000_000_000)]
    maximum_records: u64,
    #[arg(long, default_value_t = 1_048_576)]
    maximum_pages: usize,
    #[arg(long, default_value_t = 256 * 1024 * 1024 * 1024)]
    maximum_encoded_bytes: u64,
    #[arg(long, default_value_t = 512 * 1024 * 1024 * 1024)]
    maximum_decoded_bytes: u64,
    #[arg(long, default_value_t = 256 * 1024 * 1024)]
    plan_memory_bytes: usize,
    #[arg(long, default_value_t = 256 * 1024 * 1024)]
    apply_memory_bytes: usize,
    #[arg(long, default_value_t = 8 * 1024 * 1024 * 1024)]
    generation_growth_reserve_bytes: u64,
}

#[derive(Debug, Args)]
struct VerifyArguments {
    #[arg(long)]
    replica_root: PathBuf,
}

#[derive(Debug, Serialize)]
struct Envelope<T> {
    schema_version: u16,
    operation: &'static str,
    receipt: T,
}

#[derive(Debug, Serialize)]
struct VerifyReceipt {
    replica_root: PathBuf,
    verified_head: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    match arguments.command {
        Command::Seed(arguments) => seed(arguments)?,
        Command::Install(arguments) => install(arguments)?,
        Command::Verify(arguments) => verify(arguments)?,
    }
    Ok(())
}

fn seed(arguments: SeedArguments) -> Result<(), Box<dyn std::error::Error>> {
    let replica_root = new_target(&arguments.replica_root, "replica root")?;
    let backup = existing_directory(&arguments.backup, "backup")?;
    let config = replica_config(&replica_root);
    let receipt = Database::initialize_managed_replica(
        config,
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse(arguments.lineage)?,
            source_id: SourceId::parse(arguments.source)?,
            term: arguments.term,
        },
    )?;
    print_receipt("seed", receipt)
}

fn install(arguments: InstallArguments) -> Result<(), Box<dyn std::error::Error>> {
    let replica_root = existing_directory(&arguments.replica_root, "replica root")?;
    let package_spool = existing_directory(&arguments.package_spool, "package spool")?;
    if replica_root.starts_with(&package_spool) || package_spool.starts_with(&replica_root) {
        return Err("replica root and package spool must not overlap".into());
    }
    if !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&arguments.deadline_seconds) {
        return Err("deadline seconds are outside 60..=86400".into());
    }
    let mut config = replica_config(&replica_root);
    config.replication_install.maximum_packages = arguments.maximum_packages;
    config.replication_install.maximum_records = arguments.maximum_records;
    config.replication_install.maximum_pages = arguments.maximum_pages;
    config.replication_install.maximum_encoded_bytes = arguments.maximum_encoded_bytes;
    config.replication_install.maximum_decoded_bytes = arguments.maximum_decoded_bytes;
    config.replication_install.plan_memory_hard_bytes = arguments.plan_memory_bytes;
    config.replication_install.apply_memory_hard_bytes = arguments.apply_memory_bytes;
    config.replication_install.generation_growth_reserve_bytes =
        arguments.generation_growth_reserve_bytes;
    config.replication_install.validate(&config.resources)?;
    let packages = LocalPackageStore::open(
        &package_spool,
        DeviceIoGovernor::new(IoGovernorConfig::default())?,
        config.replication,
    )?;
    let receipt = Database::install_managed_replica(
        config,
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: arguments.target_head,
            deadline: Deadline::after(Duration::from_secs(arguments.deadline_seconds)),
        },
    )?;
    print_receipt("install", receipt)
}

fn verify(arguments: VerifyArguments) -> Result<(), Box<dyn std::error::Error>> {
    let root = existing_directory(&arguments.replica_root, "replica root")?;
    let database = Database::open_managed_replica(replica_config(&root))?;
    let verified = database.verify()?;
    drop(database);
    print_receipt(
        "verify",
        VerifyReceipt {
            replica_root: root,
            verified_head: verified.commit_seq,
        },
    )
}

fn replica_config(path: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config
}

fn absolute_utf8(path: &Path, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(format!("{name} must be an absolute UTF-8 path").into());
    }
    Ok(())
}

fn existing_directory(path: &Path, name: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    absolute_utf8(path, name)?;
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!("{name} must be an existing non-symlink directory").into());
    }
    Ok(fs::canonicalize(path)?)
}

fn new_target(path: &Path, name: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    absolute_utf8(path, name)?;
    let target_name = path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| format!("{name} has no UTF-8 filename"))?;
    if matches!(target_name, "." | "..") {
        return Err(format!("{name} filename is unsafe").into());
    }
    let parent = path.parent().ok_or_else(|| format!("{name} is absent"))?;
    let parent = existing_directory(parent, &format!("{name} parent"))?;
    Ok(parent.join(target_name))
}

fn print_receipt(
    operation: &'static str,
    receipt: impl Serialize,
) -> Result<(), Box<dyn std::error::Error>> {
    println!(
        "{}",
        serde_json::to_string(&Envelope {
            schema_version: 1,
            operation,
            receipt,
        })?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn commands_require_explicit_identity_paths_and_target() {
        assert!(Arguments::try_parse_from(["admin", "verify", "--replica-root", "/db"]).is_ok());
        assert!(
            Arguments::try_parse_from([
                "admin",
                "seed",
                "--replica-root",
                "/replica",
                "--backup",
                "/backup",
                "--lineage",
                "lineage-a",
                "--source",
                "source-a",
                "--term",
                "1",
            ])
            .is_ok()
        );
        assert!(
            Arguments::try_parse_from([
                "admin",
                "install",
                "--replica-root",
                "/replica",
                "--package-spool",
                "/spool",
            ])
            .is_err()
        );
    }

    #[test]
    fn paths_and_deadline_are_fail_closed() {
        assert!(absolute_utf8(Path::new("relative"), "test").is_err());
        assert!(!(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&59));
        assert!(!(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&86_401));
    }
}
