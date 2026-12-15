use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_config::timeout::TimeoutConfig;
use aws_config::{BehaviorVersion, Region};
use aws_sdk_kms::Client;
use clap::{Args, ValueEnum};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_envelope_kms_aws::AwsKmsKeyProvider;
use cogniviumdb::api::{
    EncryptedObservabilityRuntime, HotRouter, encrypted_database_router_with_runtime,
};
use cogniviumdb::{
    DatabaseEncryptionConfig, DatabaseRuntime, Deadline, EncryptedCheckpointMode,
    EncryptedCheckpointOptions, EncryptedDatabase, MAX_DATABASE_HISTORICAL_KEY_IDS,
};
use serde::Deserialize;
use thiserror::Error;
use tracing::{info, warn};
use uuid::Uuid;

use super::{StorageTuning, authorization_runtime, database_config, shutdown_signal, tls_server};

const PROFILE_LABEL: &str = "encrypted database profile";
const MAX_PROFILE_BYTES: u64 = 16 * 1024;
const MAX_PROFILE_DEPTH: usize = 4;
const MAX_PROFILE_NODES: usize = 64;
const MIN_KMS_TIMEOUT: Duration = Duration::from_millis(100);
const MAX_KMS_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_CHECKPOINT_DEADLINE_MILLIS: u64 = 300_000;
const MAX_CHECKPOINT_DEADLINE_MILLIS: u64 = 3_600_000;

#[derive(Args)]
pub(super) struct EncryptedServeOptions {
    #[arg(long, env = "COGNIVIUM_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    #[arg(long, env = "COGNIVIUM_LISTEN", default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    #[command(flatten)]
    tls: super::tls_options::TlsOptions,
    #[arg(
        long,
        env = "COGNIVIUM_API_KEYS",
        hide_env_values = true,
        required_unless_present_any = ["api_keys_file", "signed_token_trust_file", "oidc_authorization_file"],
        conflicts_with_all = ["api_keys_file", "signed_token_trust_file", "oidc_authorization_file"]
    )]
    api_keys: Option<String>,
    #[arg(
        long,
        env = "COGNIVIUM_API_KEYS_FILE",
        required_unless_present_any = ["api_keys", "signed_token_trust_file", "oidc_authorization_file"],
        conflicts_with_all = ["api_keys", "signed_token_trust_file", "oidc_authorization_file"]
    )]
    api_keys_file: Option<PathBuf>,
    #[arg(
        long,
        env = "COGNIVIUM_SIGNED_TOKEN_TRUST_FILE",
        required_unless_present_any = ["api_keys", "api_keys_file", "oidc_authorization_file"],
        conflicts_with_all = ["api_keys", "api_keys_file", "oidc_authorization_file"]
    )]
    signed_token_trust_file: Option<PathBuf>,
    #[arg(
        long,
        env = "COGNIVIUM_OIDC_AUTHORIZATION_FILE",
        required_unless_present_any = ["api_keys", "api_keys_file", "signed_token_trust_file"],
        conflicts_with_all = ["api_keys", "api_keys_file", "signed_token_trust_file"]
    )]
    oidc_authorization_file: Option<PathBuf>,
    #[arg(
        long,
        env = "COGNIVIUM_API_KEYS_RELOAD_INTERVAL_MS",
        conflicts_with = "authorization_reload_interval_ms",
        value_parser = clap::value_parser!(u64).range(250..=300_000)
    )]
    api_keys_reload_interval_ms: Option<u64>,
    #[arg(
        long,
        env = "COGNIVIUM_AUTHORIZATION_RELOAD_INTERVAL_MS",
        conflicts_with = "api_keys_reload_interval_ms",
        value_parser = clap::value_parser!(u64).range(250..=300_000)
    )]
    authorization_reload_interval_ms: Option<u64>,
    #[arg(long, env = "COGNIVIUM_MAX_BODY_BYTES", default_value_t = 2 * 1024 * 1024)]
    max_body_bytes: usize,
    /// Tick for the optional bounded encrypted physical-maintenance worker.
    #[arg(
        long = "encrypted-maintenance-interval-ms",
        env = "COGNIVIUM_ENCRYPTED_MAINTENANCE_INTERVAL_MS",
        default_value_t = 1_000,
        value_parser = clap::value_parser!(u64).range(250..=300_000)
    )]
    maintenance_interval_ms: u64,
    /// Immutable private JSON containing identities and AWS KMS key ARNs.
    #[arg(long, env = "COGNIVIUM_ENCRYPTION_PROFILE_FILE")]
    encryption_profile_file: PathBuf,
    #[command(flatten)]
    storage: StorageTuning,
}

impl fmt::Debug for EncryptedServeOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let authorization_source = if self.api_keys.is_some() {
            "inline"
        } else if self.api_keys_file.is_some() {
            "private-file"
        } else if self.signed_token_trust_file.is_some() {
            "signed-token"
        } else {
            "oidc"
        };
        formatter
            .debug_struct("EncryptedServeOptions")
            .field("data_dir", &"[REDACTED]")
            .field("listen", &self.listen)
            .field("tls", &self.tls)
            .field("authorization_source", &authorization_source)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("maintenance_interval_ms", &self.maintenance_interval_ms)
            .field("encryption_profile_file", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum CheckpointMode {
    Advance,
    Refresh,
}

impl From<CheckpointMode> for EncryptedCheckpointMode {
    fn from(value: CheckpointMode) -> Self {
        match value {
            CheckpointMode::Advance => Self::Advance,
            CheckpointMode::Refresh => Self::Refresh,
        }
    }
}

#[derive(Args)]
pub(super) struct EncryptedCheckpointCommand {
    #[arg(long, env = "COGNIVIUM_DATA_DIR")]
    data_dir: PathBuf,
    /// Immutable private JSON containing identities and AWS KMS key ARNs.
    #[arg(long, env = "COGNIVIUM_ENCRYPTION_PROFILE_FILE")]
    encryption_profile_file: PathBuf,
    #[arg(long, value_enum, default_value_t = CheckpointMode::Advance)]
    mode: CheckpointMode,
    /// Deadline for checkpoint execution after the database is authenticated open.
    #[arg(
        long,
        default_value_t = DEFAULT_CHECKPOINT_DEADLINE_MILLIS,
        value_parser = clap::value_parser!(u64).range(1..=MAX_CHECKPOINT_DEADLINE_MILLIS)
    )]
    checkpoint_deadline_millis: u64,
    #[command(flatten)]
    storage: StorageTuning,
}

impl fmt::Debug for EncryptedCheckpointCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedCheckpointCommand")
            .field("data_dir", &"[REDACTED]")
            .field("encryption_profile_file", &"[REDACTED]")
            .field("mode", &self.mode)
            .field(
                "checkpoint_deadline_millis",
                &self.checkpoint_deadline_millis,
            )
            .finish_non_exhaustive()
    }
}

#[derive(Args)]
pub(super) struct EncryptedKeyAuditCommand {
    #[arg(long, env = "COGNIVIUM_DATA_DIR")]
    data_dir: PathBuf,
    /// Immutable private JSON containing identities and AWS KMS key ARNs.
    #[arg(long, env = "COGNIVIUM_ENCRYPTION_PROFILE_FILE")]
    encryption_profile_file: PathBuf,
    #[command(flatten)]
    storage: StorageTuning,
}

impl fmt::Debug for EncryptedKeyAuditCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedKeyAuditCommand")
            .field("data_dir", &"[REDACTED]")
            .field("encryption_profile_file", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileDocument {
    format_version: u32,
    database_id: Uuid,
    security_domain: Uuid,
    aws_region: String,
    active_key_arn: String,
    #[serde(default)]
    historical_key_arns: Vec<String>,
    kms_timeout_millis: u64,
}

pub(super) struct PreparedEncryptedProfile {
    pub(super) encryption: DatabaseEncryptionConfig,
    aws_region: String,
    kms_timeout: Duration,
}

impl fmt::Debug for PreparedEncryptedProfile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedProfile")
            .field("identities", &"[REDACTED]")
            .field("key_policy", &"[REDACTED]")
            .field("kms_timeout", &self.kms_timeout)
            .finish()
    }
}

#[derive(Debug, Error)]
enum ProfileError {
    #[error("encrypted database profile JSON is invalid")]
    InvalidJson,
    #[error("encrypted database profile format version is unsupported")]
    UnsupportedVersion,
    #[error("encrypted database profile identity is invalid")]
    InvalidIdentity,
    #[error("encrypted database profile AWS region is invalid")]
    InvalidRegion,
    #[error("encrypted database profile KMS timeout is invalid")]
    InvalidTimeout,
    #[error("encrypted database profile key policy is invalid")]
    InvalidKeyPolicy,
}

#[derive(Debug, Error)]
enum CheckpointCommandError {
    #[error("encrypted checkpoint profile rejected (ENCRYPTED_CHECKPOINT_PROFILE)")]
    Profile,
    #[error("encrypted checkpoint key provider unavailable (ENCRYPTED_CHECKPOINT_PROVIDER)")]
    Provider,
    #[error("encrypted checkpoint configuration rejected (ENCRYPTED_CHECKPOINT_CONFIGURATION)")]
    Configuration,
    #[error("encrypted checkpoint database open failed (ENCRYPTED_CHECKPOINT_OPEN)")]
    Open,
    #[error("encrypted checkpoint worker failed (ENCRYPTED_CHECKPOINT_WORKER)")]
    Worker,
    #[error("encrypted checkpoint operation failed (ENCRYPTED_CHECKPOINT_OPERATION)")]
    Operation,
    #[error("encrypted checkpoint report encoding failed (ENCRYPTED_CHECKPOINT_REPORT)")]
    Report,
}

#[derive(Debug, Error)]
enum KeyAuditCommandError {
    #[error("encrypted key audit profile rejected (ENCRYPTED_KEY_AUDIT_PROFILE)")]
    Profile,
    #[error("encrypted key audit provider unavailable (ENCRYPTED_KEY_AUDIT_PROVIDER)")]
    Provider,
    #[error("encrypted key audit configuration rejected (ENCRYPTED_KEY_AUDIT_CONFIGURATION)")]
    Configuration,
    #[error("encrypted key audit database open failed (ENCRYPTED_KEY_AUDIT_OPEN)")]
    Open,
    #[error("encrypted key audit worker failed (ENCRYPTED_KEY_AUDIT_WORKER)")]
    Worker,
    #[error("encrypted key audit failed (ENCRYPTED_KEY_AUDIT_OPERATION)")]
    Operation,
    #[error("encrypted key audit report encoding failed (ENCRYPTED_KEY_AUDIT_REPORT)")]
    Report,
}

impl PreparedEncryptedProfile {
    pub(super) fn load(path: &Path) -> Result<Self, Box<dyn Error>> {
        let snapshot = super::secret_file::read_private_json_configuration(
            path,
            PROFILE_LABEL,
            MAX_PROFILE_BYTES,
        )?;
        let value = cognivium_strict_json::parse_strict_json(
            snapshot.text.as_bytes(),
            MAX_PROFILE_BYTES as usize,
            MAX_PROFILE_DEPTH,
            MAX_PROFILE_NODES,
        )
        .map_err(|_| ProfileError::InvalidJson)?;
        let document: ProfileDocument =
            serde_json::from_value(value).map_err(|_| ProfileError::InvalidJson)?;
        if document.format_version != 1 {
            return Err(ProfileError::UnsupportedVersion.into());
        }
        if document.database_id.is_nil() || document.security_domain.is_nil() {
            return Err(ProfileError::InvalidIdentity.into());
        }
        if !valid_region(&document.aws_region) {
            return Err(ProfileError::InvalidRegion.into());
        }
        let kms_timeout = Duration::from_millis(document.kms_timeout_millis);
        if !(MIN_KMS_TIMEOUT..=MAX_KMS_TIMEOUT).contains(&kms_timeout) {
            return Err(ProfileError::InvalidTimeout.into());
        }
        if document.historical_key_arns.len() > MAX_DATABASE_HISTORICAL_KEY_IDS {
            return Err(ProfileError::InvalidKeyPolicy.into());
        }
        let encryption = DatabaseEncryptionConfig::from_key_policy(
            *document.database_id.as_bytes(),
            *document.security_domain.as_bytes(),
            document.active_key_arn,
            document.historical_key_arns,
        )
        .map_err(|_| ProfileError::InvalidKeyPolicy)?;
        Ok(Self {
            encryption,
            aws_region: document.aws_region,
            kms_timeout,
        })
    }

    pub(super) async fn provider(&self) -> Result<Arc<AwsKmsKeyProvider>, Box<dyn Error>> {
        let timeout = TimeoutConfig::builder()
            .connect_timeout(self.kms_timeout.min(Duration::from_secs(5)))
            .operation_attempt_timeout(self.kms_timeout)
            .operation_timeout(self.kms_timeout)
            .build();
        let sdk = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new(self.aws_region.clone()))
            .timeout_config(timeout)
            .load()
            .await;
        let provider = Arc::new(AwsKmsKeyProvider::new(Client::new(&sdk), self.kms_timeout)?);
        validate_provider_policy(&provider, &self.encryption)?;
        Ok(provider)
    }

    fn database_config(
        &self,
        data_dir: PathBuf,
        storage: &StorageTuning,
    ) -> Result<cogniviumdb::DatabaseConfig, Box<dyn Error>> {
        let mut config = database_config(data_dir, storage)?;
        config.encryption = Some(self.encryption.clone());
        Ok(config)
    }

    fn open_database(
        config: cogniviumdb::DatabaseConfig,
        provider: Arc<AwsKmsKeyProvider>,
    ) -> Result<EncryptedDatabase, Box<dyn Error>> {
        let key_provider: Arc<dyn KeyProvider> = provider;
        let runtime = DatabaseRuntime::default().with_encryption_key_provider(key_provider)?;
        Ok(EncryptedDatabase::open(config, runtime)?)
    }
}

fn validate_provider_policy(
    provider: &AwsKmsKeyProvider,
    encryption: &DatabaseEncryptionConfig,
) -> Result<(), ProfileError> {
    provider
        .validate_key_arn(encryption.active_key_id())
        .map_err(|_| ProfileError::InvalidKeyPolicy)?;
    for key_id in encryption.historical_key_ids() {
        provider
            .validate_key_arn(key_id)
            .map_err(|_| ProfileError::InvalidKeyPolicy)?;
    }
    Ok(())
}

fn valid_region(region: &str) -> bool {
    !region.is_empty()
        && region.len() <= 63
        && region
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

pub(super) async fn serve(
    options: EncryptedServeOptions,
    crc32: cognivium_common::checksum::Crc32KernelInfo,
) -> Result<(), Box<dyn Error>> {
    let profile = PreparedEncryptedProfile::load(&options.encryption_profile_file)?;
    let provider = profile.provider().await?;
    let prepared_tls = options.tls.prepare(options.listen)?;
    let transport_controller = prepared_tls
        .as_ref()
        .map(super::tls_source::PreparedTls::controller);
    let tls_mode = prepared_tls
        .as_ref()
        .map(super::tls_source::PreparedTls::mode);
    let authorization_reload_interval_ms = options
        .authorization_reload_interval_ms
        .or(options.api_keys_reload_interval_ms)
        .unwrap_or(1_000);
    let mut authorization = authorization_runtime::PreparedAuthorization::prepare(
        options.api_keys,
        options.api_keys_file,
        options.signed_token_trust_file,
        options.oidc_authorization_file,
        Duration::from_millis(authorization_reload_interval_ms),
    )
    .await?;
    let legacy_owner_entries = authorization.legacy_owner_entries();
    if legacy_owner_entries > 0 {
        warn!(
            legacy_owner_entries,
            "legacy API key entries grant owner compatibility capabilities"
        );
    }
    let config = profile.database_config(options.data_dir, &options.storage)?;
    let artifact_purge_enabled = config.artifact_purge.enabled;
    let storage_reencryption_enabled = config.storage_reencryption.enabled;
    let index_reencryption_enabled = config.index_reencryption.enabled;
    let maintenance_enabled =
        artifact_purge_enabled || storage_reencryption_enabled || index_reencryption_enabled;
    let maintenance_interval_ms = options.maintenance_interval_ms;
    let database = PreparedEncryptedProfile::open_database(config, provider.clone())?;
    let database = Arc::new(database);
    let listener = tokio::net::TcpListener::bind(options.listen).await?;
    let authorizer = authorization.authorizer();
    let router = encrypted_database_router_with_runtime(
        database.clone(),
        authorizer,
        options.max_body_bytes,
        EncryptedObservabilityRuntime {
            readiness: None,
            transport: transport_controller.clone(),
        },
    );
    let hot_router = HotRouter::new(router);
    let maintenance = maintenance_enabled
        .then(|| EncryptedMaintenanceTask::spawn(database.clone(), maintenance_interval_ms));
    let authorization_reload = authorization.spawn_reload();
    let tls_reload = prepared_tls
        .as_ref()
        .map(super::tls_source::PreparedTls::spawn_reload);
    info!(
        address = %options.listen,
        architecture = std::env::consts::ARCH,
        crc32_policy = ?crc32.policy,
        crc32_kernel = crc32.backend,
        crc32_hardware_available = crc32.hardware_available,
        crc32_fallback_reason = crc32.fallback_reason,
        authorization_policy_generation = authorization.policy_generation(),
        authorization_reload_enabled = authorization.reload_enabled(),
        authorization_reload_interval_ms,
        legacy_owner_entries,
        tls_enabled = transport_controller.is_some(),
        tls_mode = ?tls_mode,
        encrypted = true,
        route_profile = "encrypted-knowledge-index-v1",
        kms_provider = "aws",
        maintenance_enabled,
        artifact_purge_enabled,
        storage_reencryption_enabled,
        index_reencryption_enabled,
        maintenance_interval_ms,
        "CogniviumDB encrypted Knowledge and index service is listening"
    );
    drop(database);
    let result = match transport_controller {
        Some(controller) => {
            tls_server::serve(listener, hot_router, controller, shutdown_signal()).await
        }
        None => {
            axum::serve(listener, tower::make::Shared::new(hot_router))
                .with_graceful_shutdown(shutdown_signal())
                .await
        }
    };
    if let Some(task) = authorization_reload {
        task.abort();
    }
    if let Some(task) = tls_reload {
        task.abort();
    }
    if let Some(task) = maintenance {
        task.stop().await;
    }
    result?;
    drop(provider);
    Ok(())
}

pub(super) async fn checkpoint(options: EncryptedCheckpointCommand) -> Result<(), Box<dyn Error>> {
    let profile = PreparedEncryptedProfile::load(&options.encryption_profile_file)
        .map_err(|_| CheckpointCommandError::Profile)?;
    let provider = profile
        .provider()
        .await
        .map_err(|_| CheckpointCommandError::Provider)?;
    let config = profile
        .database_config(options.data_dir, &options.storage)
        .map_err(|_| CheckpointCommandError::Configuration)?;
    let database = PreparedEncryptedProfile::open_database(config, provider)
        .map_err(|_| CheckpointCommandError::Open)?;
    let cancel = Arc::new(AtomicBool::new(false));
    let worker_cancel = cancel.clone();
    let mode = options.mode.into();
    let deadline = Duration::from_millis(options.checkpoint_deadline_millis);
    let worker = tokio::task::spawn_blocking(move || {
        database.checkpoint(
            EncryptedCheckpointOptions {
                mode,
                deadline: Deadline::after(deadline),
            },
            worker_cancel.as_ref(),
        )
    });
    let report = join_with_cancellation(worker, cancel, super::shutdown_signal())
        .await
        .map_err(|_| CheckpointCommandError::Worker)?
        .map_err(|_| CheckpointCommandError::Operation)?;
    let report =
        serde_json::to_string_pretty(&report).map_err(|_| CheckpointCommandError::Report)?;
    println!("{report}");
    Ok(())
}

pub(super) async fn audit_key_dependencies(
    options: EncryptedKeyAuditCommand,
) -> Result<(), Box<dyn Error>> {
    let profile = PreparedEncryptedProfile::load(&options.encryption_profile_file)
        .map_err(|_| KeyAuditCommandError::Profile)?;
    let provider = profile
        .provider()
        .await
        .map_err(|_| KeyAuditCommandError::Provider)?;
    let config = profile
        .database_config(options.data_dir, &options.storage)
        .map_err(|_| KeyAuditCommandError::Configuration)?;
    let key_provider: Arc<dyn KeyProvider> = provider;
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(key_provider)
        .map_err(|_| KeyAuditCommandError::Open)?;
    let report = tokio::task::spawn_blocking(move || {
        EncryptedDatabase::inspect_key_dependencies(config, runtime)
    })
    .await
    .map_err(|_| KeyAuditCommandError::Worker)?
    .map_err(|_| KeyAuditCommandError::Operation)?;
    let report = serde_json::to_string_pretty(&report).map_err(|_| KeyAuditCommandError::Report)?;
    println!("{report}");
    Ok(())
}

async fn join_with_cancellation<T>(
    mut worker: tokio::task::JoinHandle<T>,
    cancel: Arc<AtomicBool>,
    signal: impl Future<Output = ()>,
) -> Result<T, tokio::task::JoinError> {
    tokio::pin!(signal);
    tokio::select! {
        result = &mut worker => result,
        () = &mut signal => {
            cancel.store(true, Ordering::Release);
            worker.await
        }
    }
}

pub(super) struct EncryptedMaintenanceTask {
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl EncryptedMaintenanceTask {
    pub(super) fn spawn(database: Arc<EncryptedDatabase>, interval_millis: u64) -> Self {
        let (stop, mut stopping) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(interval_millis));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                tokio::select! {
                    changed = stopping.changed() => {
                        if changed.is_err() || *stopping.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        let database = database.clone();
                        match tokio::task::spawn_blocking(move || {
                            database.run_background_maintenance()
                        }).await {
                            Ok(Ok(_)) => {}
                            Ok(Err(error)) => warn!(%error, "encrypted background maintenance failed"),
                            Err(error) => warn!(%error, "encrypted background maintenance task failed"),
                        }
                    }
                }
            }
        });
        Self { stop, task }
    }

    pub(super) async fn stop(self) {
        let _ = self.stop.send(true);
        if let Err(error) = self.task.await {
            warn!(%error, "encrypted background maintenance worker did not join cleanly");
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use aws_sdk_kms::config::{BehaviorVersion as KmsBehaviorVersion, Credentials};
    use clap::Parser;

    use super::*;

    const ACTIVE: &str = "arn:aws:kms:us-east-1:123456789012:key/active-1";
    const OLD: &str = "arn:aws:kms:us-east-1:123456789012:key/old-1";

    fn write_profile(directory: &Path, text: &str) -> PathBuf {
        let path = directory.join("encrypted-profile.json");
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    fn document(extra: &str) -> String {
        format!(
            r#"{{
                "format_version": 1,
                "database_id": "51515151-5151-5151-5151-515151515151",
                "security_domain": "52525252-5252-5252-5252-525252525252",
                "aws_region": "us-east-1",
                "active_key_arn": "{ACTIVE}",
                "historical_key_arns": ["{OLD}"],
                "kms_timeout_millis": 5000{extra}
            }}"#
        )
    }

    #[test]
    fn private_profile_is_strict_bounded_and_redacted() {
        let directory = tempfile::tempdir().unwrap();
        let path = write_profile(directory.path(), &document(""));
        let profile = PreparedEncryptedProfile::load(&path).unwrap();
        assert_eq!(profile.aws_region, "us-east-1");
        assert_eq!(profile.kms_timeout, Duration::from_secs(5));
        assert_eq!(profile.encryption.active_key_id(), ACTIVE);
        assert_eq!(profile.encryption.historical_key_ids(), [OLD]);
        let debug = format!("{profile:?}");
        assert!(!debug.contains(ACTIVE));
        assert!(!debug.contains("51515151"));
        assert!(debug.contains("REDACTED"));

        let unknown = write_profile(directory.path(), &document(",\"unknown\":true"));
        assert!(PreparedEncryptedProfile::load(&unknown).is_err());
        let duplicate = document("").replacen(
            "\"format_version\": 1,",
            "\"format_version\": 1, \"format_version\": 1,",
            1,
        );
        let duplicate = write_profile(directory.path(), &duplicate);
        assert!(PreparedEncryptedProfile::load(&duplicate).is_err());

        std::fs::set_permissions(&duplicate, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(PreparedEncryptedProfile::load(&duplicate).is_err());
        assert!(PreparedEncryptedProfile::load(Path::new("relative-profile.json")).is_err());
        let oversized = write_profile(
            directory.path(),
            &"x".repeat(MAX_PROFILE_BYTES as usize + 1),
        );
        assert!(PreparedEncryptedProfile::load(&oversized).is_err());
    }

    #[test]
    fn profile_identity_region_timeout_and_key_policy_fail_closed() {
        let directory = tempfile::tempdir().unwrap();
        for invalid in [
            document("").replace("\"format_version\": 1", "\"format_version\": 2"),
            document("").replace(
                "51515151-5151-5151-5151-515151515151",
                "00000000-0000-0000-0000-000000000000",
            ),
            document("").replace("us-east-1", "US EAST 1"),
            document("").replace("5000", "99"),
            document("").replace(ACTIVE, "bad key"),
            document("").replace(OLD, ACTIVE),
        ] {
            let path = write_profile(directory.path(), &invalid);
            assert!(PreparedEncryptedProfile::load(&path).is_err());
        }
    }

    #[test]
    fn provider_policy_preflight_rejects_region_without_network() {
        let config = aws_sdk_kms::Config::builder()
            .behavior_version(KmsBehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .build();
        let provider =
            AwsKmsKeyProvider::new(Client::from_conf(config), Duration::from_secs(1)).unwrap();
        let valid =
            DatabaseEncryptionConfig::from_key_policy([1; 16], [2; 16], ACTIVE, vec![OLD.into()])
                .unwrap();
        assert!(validate_provider_policy(&provider, &valid).is_ok());
        let wrong = DatabaseEncryptionConfig::new(
            [1; 16],
            [2; 16],
            "arn:aws:kms:eu-west-1:123456789012:key/wrong",
        )
        .unwrap();
        assert!(matches!(
            validate_provider_policy(&provider, &wrong),
            Err(ProfileError::InvalidKeyPolicy)
        ));
    }

    #[test]
    fn checkpoint_command_is_explicit_bounded_and_redacted() {
        let parsed = super::super::Cli::try_parse_from([
            "cogniviumd",
            "checkpoint-encrypted",
            "--data-dir",
            "/private/database",
            "--encryption-profile-file",
            "/private/profile.json",
            "--mode",
            "refresh",
            "--checkpoint-deadline-millis",
            "3600000",
        ])
        .unwrap();
        let super::super::Command::CheckpointEncrypted(options) = parsed.command else {
            unreachable!()
        };
        assert_eq!(options.mode, CheckpointMode::Refresh);
        assert_eq!(options.checkpoint_deadline_millis, 3_600_000);
        let debug = format!("{options:?}");
        assert!(debug.contains("Refresh"));
        assert!(debug.contains("3600000"));
        assert!(!debug.contains("/private/database"));
        assert!(!debug.contains("/private/profile.json"));

        let parsed = super::super::Cli::try_parse_from([
            "cogniviumd",
            "checkpoint-encrypted",
            "--data-dir",
            "/private/database",
            "--encryption-profile-file",
            "/private/profile.json",
        ])
        .unwrap();
        let super::super::Command::CheckpointEncrypted(options) = parsed.command else {
            unreachable!()
        };
        assert_eq!(options.mode, CheckpointMode::Advance);
        assert_eq!(
            options.checkpoint_deadline_millis,
            DEFAULT_CHECKPOINT_DEADLINE_MILLIS
        );

        for args in [
            vec![
                "cogniviumd",
                "checkpoint-encrypted",
                "--data-dir",
                "/private/database",
            ],
            vec![
                "cogniviumd",
                "checkpoint-encrypted",
                "--data-dir",
                "/private/database",
                "--encryption-profile-file",
                "/private/profile.json",
                "--mode",
                "unknown",
            ],
            vec![
                "cogniviumd",
                "checkpoint-encrypted",
                "--data-dir",
                "/private/database",
                "--encryption-profile-file",
                "/private/profile.json",
                "--checkpoint-deadline-millis",
                "0",
            ],
            vec![
                "cogniviumd",
                "checkpoint-encrypted",
                "--data-dir",
                "/private/database",
                "--encryption-profile-file",
                "/private/profile.json",
                "--checkpoint-deadline-millis",
                "3600001",
            ],
        ] {
            assert!(super::super::Cli::try_parse_from(args).is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn checkpoint_signal_sets_cancellation_and_joins_worker() {
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = cancel.clone();
        let worker = tokio::task::spawn_blocking(move || {
            while !worker_cancel.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            worker_cancel.load(Ordering::Acquire)
        });
        let observed = join_with_cancellation(worker, cancel.clone(), async {}).await;
        assert!(observed.unwrap());
        assert!(cancel.load(Ordering::Acquire));
    }

    #[test]
    fn key_audit_command_is_explicit_and_redacted() {
        let parsed = super::super::Cli::try_parse_from([
            "cogniviumd",
            "audit-encrypted-key-dependencies",
            "--data-dir",
            "/private/database",
            "--encryption-profile-file",
            "/private/profile.json",
            "--process-retained-memory-bytes",
            "1073741824",
        ])
        .unwrap();
        let super::super::Command::AuditEncryptedKeyDependencies(options) = parsed.command else {
            unreachable!()
        };
        assert_eq!(options.storage.process_retained_memory_bytes, 1_073_741_824);
        let debug = format!("{options:?}");
        assert!(!debug.contains("/private/database"));
        assert!(!debug.contains("/private/profile.json"));

        for args in [
            vec![
                "cogniviumd",
                "audit-encrypted-key-dependencies",
                "--data-dir",
                "/private/database",
            ],
            vec![
                "cogniviumd",
                "audit-encrypted-key-dependencies",
                "--encryption-profile-file",
                "/private/profile.json",
            ],
        ] {
            assert!(super::super::Cli::try_parse_from(args).is_err());
        }
    }
}
