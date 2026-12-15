use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use cognivium_common::{Deadline, Digest, StableError};
use cognivium_replication_api::{
    LineageId, PromotionAuthority, PromotionAuthorityId, PromotionDecisionId,
    ReplicationPromotionAuthorization, ReplicationPromotionChallenge, SourceId,
};
use cognivium_replication_http::{HttpGenerationRepairExtentSource, ReplicationHttpConfig};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, ManagedReplicaInstallRequest,
    ManagedReplicaPromotionRequest, ManagedReplicaRepairConfig, ManagedReplicaRepairRequest,
    ManagedReplicaRepairSemanticCertificationRequest, ManagedReplicaSeedRequest,
};
use serde::Serialize;

#[path = "shared/generation_options.rs"]
mod generation_options;
use generation_options::GenerationOptions;
#[path = "shared/hook_trust_options.rs"]
mod hook_trust_options;
use hook_trust_options::{HookTrustOptions, ParsedHookTrust};
#[path = "shared/hook_trust_operations.rs"]
mod hook_trust_operations;
#[path = "shared/secret_file.rs"]
mod secret_file;
use secret_file::read_private_token;

const MIN_DEADLINE_SECONDS: u64 = 60;
const MAX_DEADLINE_SECONDS: u64 = 24 * 60 * 60;

#[derive(Debug, Parser)]
#[command(
    about = "Initialize, advance, and verify offline managed CogniviumDB replicas",
    version
)]
struct Arguments {
    #[command(flatten)]
    hook_trust: HookTrustOptions,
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
    /// Repair an offline managed replica from a remote immutable generation.
    Repair(RepairArguments),
    /// Certify CURRENT with the production repair semantic verifier without writes.
    CertifyRepairSemantics(CertifyRepairSemanticsArguments),
    /// Promote a verified managed replica after an external old-primary fence.
    Promote(PromoteArguments),
    /// Verify and atomically publish an operator Hook trust snapshot offline.
    HookTrust(HookTrustArguments),
}

#[derive(Debug, Args)]
struct HookTrustArguments {
    #[arg(long)]
    replica_root: PathBuf,
    #[command(subcommand)]
    operation: hook_trust_operations::HookTrustOperation,
    #[command(flatten)]
    generation: GenerationOptions,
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
    #[command(flatten)]
    generation: GenerationOptions,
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
    #[command(flatten)]
    generation: GenerationOptions,
}

#[derive(Debug, Args)]
struct VerifyArguments {
    #[arg(long)]
    replica_root: PathBuf,
    #[command(flatten)]
    generation: GenerationOptions,
}

#[derive(Debug, Args)]
struct RepairArguments {
    #[arg(long)]
    replica_root: PathBuf,
    /// HTTPS origin of the managed read-only source service.
    #[arg(long)]
    source_url: String,
    /// Absolute path to a private regular file containing only the bearer token.
    #[arg(long)]
    bearer_token_file: PathBuf,
    #[arg(long, default_value_t = 60 * 60)]
    deadline_seconds: u64,
    #[arg(long, default_value_t = 5)]
    connect_timeout_seconds: u64,
    #[arg(long, default_value_t = 30)]
    request_timeout_seconds: u64,
    /// Hard cap for all observed local repair data I/O in this invocation.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    repair_io_max_data_bytes: Option<u64>,
    /// Hard cap for all observed local repair metadata operations.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    repair_io_max_metadata_operations: Option<u64>,
    /// Permit plaintext HTTP only when the source origin is loopback.
    #[arg(long, action = clap::ArgAction::SetTrue)]
    allow_insecure_loopback: bool,
    #[command(flatten)]
    generation: GenerationOptions,
}

#[derive(Debug, Args)]
struct CertifyRepairSemanticsArguments {
    #[arg(long)]
    replica_root: PathBuf,
    #[arg(long, default_value_t = 30 * 60)]
    deadline_seconds: u64,
    /// Hard cap for generation-selection and integrity data-read admission.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    generation_io_max_data_bytes: Option<u64>,
    /// Hard cap for generation-selection and integrity metadata operations.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    generation_io_max_metadata_operations: Option<u64>,
    #[command(flatten)]
    generation: GenerationOptions,
}

#[derive(Debug, Args)]
struct PromoteArguments {
    #[arg(long)]
    replica_root: PathBuf,
    #[arg(long)]
    seed_backup: PathBuf,
    #[arg(long)]
    target_database: PathBuf,
    #[arg(long)]
    next_lineage: String,
    #[arg(long)]
    next_source: String,
    #[arg(long)]
    authority_id: String,
    #[arg(long)]
    decision_id: String,
    #[arg(long)]
    fence_token: u64,
    #[arg(long)]
    authorized_at_millis: i64,
    #[arg(long)]
    expires_at_millis: i64,
    #[arg(long)]
    evidence_blake3: String,
    #[arg(long, action = clap::ArgAction::SetTrue, required = true)]
    confirm_old_primary_fenced: bool,
    #[command(flatten)]
    generation: GenerationOptions,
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
    let Arguments {
        hook_trust,
        command,
    } = Arguments::parse();
    match command {
        Command::Seed(command) => seed(command, &hook_trust.load()?)?,
        Command::Install(command) => install(command, &hook_trust.load()?)?,
        Command::Verify(command) => verify(command, &hook_trust.load()?)?,
        Command::Repair(command) => repair(command, &hook_trust.load()?)?,
        Command::CertifyRepairSemantics(command) => {
            certify_repair_semantics(command, &hook_trust.load()?)?
        }
        Command::Promote(command) => promote(command, &hook_trust.load()?)?,
        Command::HookTrust(command) => hook_trust_operation(command, &hook_trust)?,
    }
    Ok(())
}

fn hook_trust_operation(
    arguments: HookTrustArguments,
    options: &HookTrustOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let root = existing_directory(&arguments.replica_root, "replica root")?;
    let receipt = hook_trust_operations::execute(options, arguments.operation, |candidate| {
        Database::verify_managed_replica(replica_config(&root, &arguments.generation, candidate))?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    print_receipt("hook_trust", receipt)
}

#[derive(Debug)]
struct ManualPromotionAuthority {
    authority_id: PromotionAuthorityId,
    decision_id: PromotionDecisionId,
    fence_token: u64,
    authorized_at_millis: i64,
    expires_at_millis: i64,
    evidence_digest: Digest,
}

impl PromotionAuthority for ManualPromotionAuthority {
    fn authorize(
        &self,
        challenge: &ReplicationPromotionChallenge,
    ) -> cognivium_common::Result<ReplicationPromotionAuthorization> {
        Ok(ReplicationPromotionAuthorization {
            format_version: 1,
            challenge_digest: challenge.canonical_digest(),
            authority_id: self.authority_id.clone(),
            decision_id: self.decision_id.clone(),
            fence_token: self.fence_token,
            authorized_at_millis: self.authorized_at_millis,
            expires_at_millis: self.expires_at_millis,
            evidence_digest: self.evidence_digest.clone(),
        })
    }
}

fn promote(
    arguments: PromoteArguments,
    hook_trust: &ParsedHookTrust,
) -> Result<(), Box<dyn std::error::Error>> {
    if !arguments.confirm_old_primary_fenced {
        return Err("promotion requires an explicit old-primary fencing confirmation".into());
    }
    let replica_root = existing_directory(&arguments.replica_root, "replica root")?;
    let seed_backup = new_target(&arguments.seed_backup, "seed backup")?;
    let target_database = new_target(&arguments.target_database, "target database")?;
    let authority = ManualPromotionAuthority {
        authority_id: PromotionAuthorityId::parse(arguments.authority_id)?,
        decision_id: PromotionDecisionId::parse(arguments.decision_id)?,
        fence_token: arguments.fence_token,
        authorized_at_millis: arguments.authorized_at_millis,
        expires_at_millis: arguments.expires_at_millis,
        evidence_digest: parse_blake3(arguments.evidence_blake3)?,
    };
    let receipt = Database::promote_managed_replica(
        replica_config(&replica_root, &arguments.generation, hook_trust),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: seed_backup,
            target_database_directory: target_database,
            next_lineage_id: LineageId::parse(arguments.next_lineage)?,
            next_source_id: SourceId::parse(arguments.next_source)?,
            authority: &authority,
        },
    )?;
    print_receipt("promote", receipt)
}

fn parse_blake3(value: String) -> Result<Digest, StableError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(StableError::new(
            "INVALID_REPLICATION",
            "promotion evidence BLAKE3 must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(Digest {
        algorithm: "blake3".into(),
        value,
    })
}

fn seed(
    arguments: SeedArguments,
    hook_trust: &ParsedHookTrust,
) -> Result<(), Box<dyn std::error::Error>> {
    let replica_root = new_target(&arguments.replica_root, "replica root")?;
    let backup = existing_directory(&arguments.backup, "backup")?;
    let config = replica_config(&replica_root, &arguments.generation, hook_trust);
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

fn install(
    arguments: InstallArguments,
    hook_trust: &ParsedHookTrust,
) -> Result<(), Box<dyn std::error::Error>> {
    let replica_root = existing_directory(&arguments.replica_root, "replica root")?;
    let package_spool = existing_directory(&arguments.package_spool, "package spool")?;
    if replica_root.starts_with(&package_spool) || package_spool.starts_with(&replica_root) {
        return Err("replica root and package spool must not overlap".into());
    }
    if !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&arguments.deadline_seconds) {
        return Err("deadline seconds are outside 60..=86400".into());
    }
    let mut config = replica_config(&replica_root, &arguments.generation, hook_trust);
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

fn verify(
    arguments: VerifyArguments,
    hook_trust: &ParsedHookTrust,
) -> Result<(), Box<dyn std::error::Error>> {
    let root = existing_directory(&arguments.replica_root, "replica root")?;
    let verified =
        Database::verify_managed_replica(replica_config(&root, &arguments.generation, hook_trust))?;
    print_receipt(
        "verify",
        VerifyReceipt {
            replica_root: root,
            verified_head: verified.commit_seq,
        },
    )
}

fn repair(
    arguments: RepairArguments,
    hook_trust: &ParsedHookTrust,
) -> Result<(), Box<dyn std::error::Error>> {
    let root = existing_directory(&arguments.replica_root, "replica root")?;
    if !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&arguments.deadline_seconds) {
        return Err("deadline seconds are outside 60..=86400".into());
    }
    for (name, value) in [
        ("connect timeout", arguments.connect_timeout_seconds),
        ("request timeout", arguments.request_timeout_seconds),
    ] {
        if !(1..=300).contains(&value) {
            return Err(format!("{name} seconds are outside 1..=300").into());
        }
    }
    let token = read_private_token(&arguments.bearer_token_file, "bearer token file")?;
    let http = ReplicationHttpConfig::builder(arguments.source_url, token)
        .connect_timeout(Duration::from_secs(arguments.connect_timeout_seconds))
        .request_timeout(Duration::from_secs(arguments.request_timeout_seconds))
        .allow_insecure_loopback(arguments.allow_insecure_loopback)
        .build()?;
    let source = HttpGenerationRepairExtentSource::new(http)?;
    let config = replica_config(&root, &arguments.generation, hook_trust);
    let mut repair = ManagedReplicaRepairConfig::for_database(&config)?;
    if let Some(bytes) = arguments.repair_io_max_data_bytes {
        repair.operation_io_limits.maximum_admitted_data_bytes = bytes;
    }
    if let Some(operations) = arguments.repair_io_max_metadata_operations {
        repair.operation_io_limits.maximum_metadata_operations = operations;
    }
    let receipt = Database::repair_managed_replica(
        config,
        ManagedReplicaRepairRequest {
            source: &source,
            config: repair,
            deadline: Deadline::after(Duration::from_secs(arguments.deadline_seconds)),
        },
    )?;
    print_receipt("repair", receipt)
}

fn certify_repair_semantics(
    arguments: CertifyRepairSemanticsArguments,
    hook_trust: &ParsedHookTrust,
) -> Result<(), Box<dyn std::error::Error>> {
    let root = existing_directory(&arguments.replica_root, "replica root")?;
    if !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&arguments.deadline_seconds) {
        return Err("deadline seconds are outside 60..=86400".into());
    }
    let database = replica_config(&root, &arguments.generation, hook_trust);
    let repair = ManagedReplicaRepairConfig::for_database(&database)?;
    let mut generation_io_limits = repair.semantic.io_limits;
    if let Some(bytes) = arguments.generation_io_max_data_bytes {
        generation_io_limits.maximum_admitted_data_bytes = bytes;
    }
    if let Some(operations) = arguments.generation_io_max_metadata_operations {
        generation_io_limits.maximum_metadata_operations = operations;
    }
    let receipt = Database::certify_managed_replica_repair_semantics(
        database,
        ManagedReplicaRepairSemanticCertificationRequest {
            config: repair,
            generation_io_limits,
            deadline: Deadline::after(Duration::from_secs(arguments.deadline_seconds)),
        },
    )?;
    print_receipt("certify_repair_semantics", receipt)
}

fn replica_config(
    path: &Path,
    generation: &GenerationOptions,
    hook_trust: &ParsedHookTrust,
) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    generation.apply(&mut config);
    hook_trust.apply_to(&mut config);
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
                "certify-repair-semantics",
                "--replica-root",
                "/replica",
                "--generation-io-max-data-bytes",
                "0",
            ])
            .is_err()
        );
        assert!(
            Arguments::try_parse_from([
                "admin",
                "certify-repair-semantics",
                "--replica-root",
                "/replica",
                "--generation-io-max-data-bytes",
                "1024",
                "--generation-io-max-metadata-operations",
                "32",
            ])
            .is_ok()
        );
        assert!(
            Arguments::try_parse_from([
                "admin",
                "repair",
                "--replica-root",
                "/replica",
                "--source-url",
                "https://replica.example",
                "--bearer-token-file",
                "/run/secrets/repair-token",
                "--repair-io-max-data-bytes",
                "1024",
                "--repair-io-max-metadata-operations",
                "32",
            ])
            .is_ok()
        );
        assert!(
            Arguments::try_parse_from([
                "admin",
                "repair",
                "--replica-root",
                "/replica",
                "--source-url",
                "https://replica.example",
                "--bearer-token-file",
                "/run/secrets/repair-token",
                "--repair-io-max-data-bytes",
                "0",
            ])
            .is_err()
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
        let promotion = [
            "admin",
            "promote",
            "--replica-root",
            "/replica",
            "--seed-backup",
            "/seed",
            "--target-database",
            "/primary",
            "--next-lineage",
            "lineage-b",
            "--next-source",
            "source-b",
            "--authority-id",
            "authority-a",
            "--decision-id",
            "decision-a",
            "--fence-token",
            "2",
            "--authorized-at-millis",
            "1000",
            "--expires-at-millis",
            "2000",
            "--evidence-blake3",
            "0000000000000000000000000000000000000000000000000000000000000000",
        ];
        assert!(Arguments::try_parse_from(promotion).is_err());
        assert!(
            Arguments::try_parse_from(
                promotion
                    .into_iter()
                    .chain(std::iter::once("--confirm-old-primary-fenced"))
            )
            .is_ok()
        );
    }

    #[test]
    fn paths_and_deadline_are_fail_closed() {
        assert!(absolute_utf8(Path::new("relative"), "test").is_err());
        assert!(!(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&59));
        assert!(!(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&86_401));
        assert!(parse_blake3("f".repeat(64)).is_ok());
        assert!(parse_blake3("F".repeat(64)).is_err());
    }

    #[test]
    fn bearer_token_file_is_bounded_private_and_newline_tolerant() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let path = directory.path().join("repair-token");
        fs::write(&path, b"private-repair-token\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(
            read_private_token(&path, "bearer token file").unwrap(),
            "private-repair-token"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
            assert!(read_private_token(&path, "bearer token file").is_err());
        }
    }

    #[test]
    fn generation_v2_is_explicit_and_reaches_database_config() {
        let parsed = Arguments::try_parse_from([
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
            "--generation-format",
            "merkle-v1",
            "--generation-merkle-leaf-bytes",
            "131072",
        ])
        .unwrap();
        let Command::Seed(arguments) = parsed.command else {
            panic!("wrong command")
        };
        let config = replica_config(
            Path::new("/replica"),
            &arguments.generation,
            &ParsedHookTrust::V1(cognivium_hook_ir::TrustedKeys::default()),
        );
        let cogniviumdb::ReplicationGenerationFormat::V2(
            cogniviumdb::GenerationIntegrityPolicy::MerkleV1 { configuration, .. },
        ) = config.replication_generation.format
        else {
            panic!("Merkle V2 was not selected")
        };
        assert_eq!(configuration.leaf_bytes, 131_072);
    }

    #[test]
    fn hook_trust_v2_reaches_the_shared_repair_and_promotion_config() {
        use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};

        let trust = hook_trust_options::decode(
            &serde_json::json!({
                "format":"cognivium.hook-trust.v2",
                "roots":[{
                    "tenant":"tenant-a",
                    "key_id":"key-a",
                    "public_key_base64":STANDARD_NO_PAD.encode([7; 32])
                }],
                "lineages":[{
                    "tenant":"tenant-a",
                    "genesis_key_id":"key-a",
                    "accepted_heads":[{"generation":0,"active_key_id":"key-a"}]
                }]
            })
            .to_string(),
        )
        .unwrap();
        let parsed =
            Arguments::try_parse_from(["admin", "verify", "--replica-root", "/replica"]).unwrap();
        let Command::Verify(arguments) = parsed.command else {
            panic!("wrong command")
        };
        let config = replica_config(Path::new("/replica"), &arguments.generation, &trust);
        assert!(config.hook_trust_roots.is_empty());
        assert_eq!(config.hook_trust_snapshot.unwrap().lineage_count(), 1);
    }
}
