use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::Args;
use cognivium_envelope_crypto::KeyProvider;
use cognivium_transport_tls::{ReloadableTls, TransportTlsMode};
use cogniviumdb::api::{
    DatabaseBoundAuthorizer, EncryptedObservabilityRuntime, HotRouter,
    encrypted_database_router_with_runtime,
};
use cogniviumdb::{
    DatabaseName, DatabaseRuntime, EncryptedDatabase, EncryptedDatabaseRegistration,
    EncryptedDatabaseRegistry, MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES,
};
use serde::Deserialize;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{info, warn};

use super::{StorageTuning, database_config, shutdown_signal, tls_server};
use crate::authorization_runtime::PreparedAuthorization;
use crate::encrypted_options::{EncryptedMaintenanceTask, PreparedEncryptedProfile};

const CATALOG_LABEL: &str = "encrypted multi-database catalog";
const MAX_CATALOG_BYTES: u64 = 256 * 1024;
const MAX_CATALOG_DEPTH: usize = 8;
const MAX_CATALOG_NODES: usize = 512;

#[derive(Args)]
pub(super) struct EncryptedMultiServeOptions {
    /// Immutable private JSON assigning each database to one listener and authorization source.
    #[arg(long, env = "COGNIVIUM_DATABASE_CATALOG_FILE")]
    catalog_file: PathBuf,
    /// Checked sum ceiling for all configured per-database retained-memory pools.
    #[arg(long, env = "COGNIVIUM_AGGREGATE_RETAINED_MEMORY_HARD_BYTES")]
    aggregate_retained_memory_hard_bytes: u64,
    #[command(flatten)]
    tls: super::tls_options::TlsOptions,
    #[arg(
        long,
        env = "COGNIVIUM_AUTHORIZATION_RELOAD_INTERVAL_MS",
        default_value_t = 1_000,
        value_parser = clap::value_parser!(u64).range(250..=300_000)
    )]
    authorization_reload_interval_ms: u64,
    #[arg(long, env = "COGNIVIUM_MAX_BODY_BYTES", default_value_t = 2 * 1024 * 1024)]
    max_body_bytes: usize,
    #[arg(
        long = "encrypted-maintenance-interval-ms",
        env = "COGNIVIUM_ENCRYPTED_MAINTENANCE_INTERVAL_MS",
        default_value_t = 1_000,
        value_parser = clap::value_parser!(u64).range(250..=300_000)
    )]
    maintenance_interval_ms: u64,
    #[command(flatten)]
    storage: StorageTuning,
}

impl fmt::Debug for EncryptedMultiServeOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedMultiServeOptions")
            .field("catalog_file", &"[REDACTED]")
            .field(
                "aggregate_retained_memory_hard_bytes",
                &self.aggregate_retained_memory_hard_bytes,
            )
            .field("tls", &self.tls)
            .field(
                "authorization_reload_interval_ms",
                &self.authorization_reload_interval_ms,
            )
            .field("max_body_bytes", &self.max_body_bytes)
            .field("maintenance_interval_ms", &self.maintenance_interval_ms)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogDocument {
    format_version: u32,
    databases: Vec<CatalogEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogEntry {
    name: String,
    listen: SocketAddr,
    data_dir: PathBuf,
    encryption_profile_file: PathBuf,
    #[serde(default)]
    transport_tls_config_file: Option<PathBuf>,
    authorization: CatalogAuthorization,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
enum CatalogAuthorization {
    ApiKeysFile { file: PathBuf },
    SignedToken { file: PathBuf },
    Oidc { file: PathBuf },
}

impl CatalogAuthorization {
    fn path(&self) -> &Path {
        match self {
            Self::ApiKeysFile { file } | Self::SignedToken { file } | Self::Oidc { file } => file,
        }
    }

    async fn prepare(
        self,
        reload_interval: Duration,
    ) -> Result<PreparedAuthorization, Box<dyn Error>> {
        let (api_keys, signed_token, oidc) = match self {
            Self::ApiKeysFile { file } => (Some(file), None, None),
            Self::SignedToken { file } => (None, Some(file), None),
            Self::Oidc { file } => (None, None, Some(file)),
        };
        PreparedAuthorization::prepare(None, api_keys, signed_token, oidc, reload_interval).await
    }
}

#[derive(Debug, Error)]
enum CatalogError {
    #[error("encrypted multi-database catalog JSON is invalid")]
    InvalidJson,
    #[error("encrypted multi-database catalog format version is unsupported")]
    UnsupportedVersion,
    #[error("encrypted multi-database catalog size is invalid")]
    InvalidSize,
    #[error("encrypted multi-database catalog entry is invalid")]
    InvalidEntry,
    #[error("encrypted multi-database catalog listener is duplicated")]
    DuplicateListener,
    #[error("encrypted multi-database catalog authorization source is duplicated")]
    DuplicateAuthorization,
    #[error("encrypted multi-database catalog TLS source is duplicated")]
    DuplicateTransportTls,
    #[error("encrypted multi-database catalog TLS configuration conflicts with command options")]
    ConflictingTransportTls,
}

impl CatalogDocument {
    fn load(path: &Path) -> Result<Self, Box<dyn Error>> {
        let snapshot = super::secret_file::read_private_json_configuration(
            path,
            CATALOG_LABEL,
            MAX_CATALOG_BYTES,
        )?;
        let value = cognivium_strict_json::parse_strict_json(
            snapshot.text.as_bytes(),
            MAX_CATALOG_BYTES as usize,
            MAX_CATALOG_DEPTH,
            MAX_CATALOG_NODES,
        )
        .map_err(|_| CatalogError::InvalidJson)?;
        let document: Self =
            serde_json::from_value(value).map_err(|_| CatalogError::InvalidJson)?;
        document.validate()?;
        Ok(document)
    }

    fn validate(&self) -> Result<(), CatalogError> {
        if !matches!(self.format_version, 1 | 2) {
            return Err(CatalogError::UnsupportedVersion);
        }
        if self.databases.is_empty()
            || self.databases.len() > MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES
        {
            return Err(CatalogError::InvalidSize);
        }
        let mut names = BTreeSet::new();
        let mut listeners = BTreeSet::new();
        let mut authorization_sources = BTreeSet::new();
        let mut transport_tls_sources = BTreeSet::new();
        for entry in &self.databases {
            let name =
                DatabaseName::parse(entry.name.clone()).map_err(|_| CatalogError::InvalidEntry)?;
            if !names.insert(name)
                || entry.listen.port() == 0
                || !is_absolute_normalized(&entry.data_dir)
                || !is_absolute_normalized(&entry.encryption_profile_file)
                || !is_absolute_normalized(entry.authorization.path())
            {
                return Err(CatalogError::InvalidEntry);
            }
            if !listeners.insert(entry.listen) {
                return Err(CatalogError::DuplicateListener);
            }
            if !authorization_sources.insert(entry.authorization.path().to_path_buf()) {
                return Err(CatalogError::DuplicateAuthorization);
            }
            match (self.format_version, &entry.transport_tls_config_file) {
                (1, None) => {}
                (2, Some(path)) if is_absolute_normalized(path) => {
                    if !transport_tls_sources.insert(path.clone()) {
                        return Err(CatalogError::DuplicateTransportTls);
                    }
                }
                _ => return Err(CatalogError::InvalidEntry),
            }
        }
        Ok(())
    }
}

fn is_absolute_normalized(path: &Path) -> bool {
    path.is_absolute()
        && path
            .components()
            .all(|component| matches!(component, Component::RootDir | Component::Normal(_)))
}

impl fmt::Debug for CatalogDocument {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogDocument")
            .field("format_version", &self.format_version)
            .field("database_count", &self.databases.len())
            .field("entries", &"[REDACTED]")
            .finish()
    }
}

struct PreparedEntry {
    name: DatabaseName,
    listen: SocketAddr,
    database_id: [u8; 16],
    maintenance_enabled: bool,
    artifact_purge_enabled: bool,
    storage_reencryption_enabled: bool,
    index_reencryption_enabled: bool,
    authorization: PreparedAuthorization,
    transport: PreparedEntryTransport,
    registration: Option<EncryptedDatabaseRegistration>,
}

struct ReadyEntry {
    name: DatabaseName,
    listen: SocketAddr,
    listener: TcpListener,
    database: Arc<EncryptedDatabase>,
    authorization: PreparedAuthorization,
    hot_router: HotRouter,
    transport: PreparedEntryTransport,
    maintenance_enabled: bool,
    artifact_purge_enabled: bool,
    storage_reencryption_enabled: bool,
    index_reencryption_enabled: bool,
    legacy_owner_entries: usize,
}

#[derive(Clone)]
struct PreparedEntryTransport {
    controller: Option<Arc<ReloadableTls>>,
    mode: Option<TransportTlsMode>,
}

enum TlsReloadSources {
    Shared(Option<super::tls_source::PreparedTls>),
    PerEntry(Vec<super::tls_source::PreparedTls>),
}

struct PreparedCatalogTls {
    entries: Vec<PreparedEntryTransport>,
    reload_sources: TlsReloadSources,
}

impl PreparedCatalogTls {
    fn prepare(
        catalog: &CatalogDocument,
        options: &super::tls_options::TlsOptions,
        listeners: &[SocketAddr],
    ) -> Result<Self, Box<dyn Error>> {
        match catalog.format_version {
            1 => {
                let source = options.prepare_for_listeners(listeners)?;
                let controller = source
                    .as_ref()
                    .map(super::tls_source::PreparedTls::controller);
                let mode = source.as_ref().map(super::tls_source::PreparedTls::mode);
                Ok(Self {
                    entries: (0..catalog.databases.len())
                        .map(|_| PreparedEntryTransport {
                            controller: controller.clone(),
                            mode,
                        })
                        .collect(),
                    reload_sources: TlsReloadSources::Shared(source),
                })
            }
            2 => {
                if options.has_configuration_file() {
                    return Err(CatalogError::ConflictingTransportTls.into());
                }
                let mut sources = Vec::with_capacity(catalog.databases.len());
                let mut entries = Vec::with_capacity(catalog.databases.len());
                for entry in &catalog.databases {
                    let path = entry
                        .transport_tls_config_file
                        .as_ref()
                        .ok_or(CatalogError::InvalidEntry)?;
                    let source = super::tls_source::PreparedTls::prepare(
                        path.clone(),
                        options.reload_interval(),
                    )?;
                    entries.push(PreparedEntryTransport {
                        controller: Some(source.controller()),
                        mode: Some(source.mode()),
                    });
                    sources.push(source);
                }
                Ok(Self {
                    entries,
                    reload_sources: TlsReloadSources::PerEntry(sources),
                })
            }
            _ => Err(CatalogError::UnsupportedVersion.into()),
        }
    }

    fn spawn_reloads(&self) -> Vec<JoinHandle<()>> {
        match &self.reload_sources {
            TlsReloadSources::Shared(Some(source)) => vec![source.spawn_reload()],
            TlsReloadSources::Shared(None) => Vec::new(),
            TlsReloadSources::PerEntry(sources) => sources
                .iter()
                .map(super::tls_source::PreparedTls::spawn_reload)
                .collect(),
        }
    }
}

pub(super) async fn serve(
    options: EncryptedMultiServeOptions,
    crc32: cognivium_common::checksum::Crc32KernelInfo,
) -> Result<(), Box<dyn Error>> {
    let aggregate_memory = usize::try_from(options.aggregate_retained_memory_hard_bytes)
        .ok()
        .filter(|value| *value > 0 && *value <= isize::MAX as usize)
        .ok_or("aggregate retained-memory hard limit is invalid")?;
    let catalog = CatalogDocument::load(&options.catalog_file)?;
    let listens = catalog
        .databases
        .iter()
        .map(|entry| entry.listen)
        .collect::<Vec<_>>();
    let prepared_tls = PreparedCatalogTls::prepare(&catalog, &options.tls, &listens)?;
    let entry_transports = prepared_tls.entries.clone();
    let reload_interval = Duration::from_millis(options.authorization_reload_interval_ms);

    let mut prepared_entries = Vec::with_capacity(catalog.databases.len());
    for (entry, transport) in catalog.databases.into_iter().zip(entry_transports) {
        let name = DatabaseName::parse(entry.name)?;
        let profile = PreparedEncryptedProfile::load(&entry.encryption_profile_file)?;
        let provider = profile.provider().await?;
        let database_id = profile.encryption.database_id();
        let mut config = database_config(entry.data_dir, &options.storage)?;
        config.encryption = Some(profile.encryption);
        let artifact_purge_enabled = config.artifact_purge.enabled;
        let storage_reencryption_enabled = config.storage_reencryption.enabled;
        let index_reencryption_enabled = config.index_reencryption.enabled;
        let maintenance_enabled =
            artifact_purge_enabled || storage_reencryption_enabled || index_reencryption_enabled;
        let key_provider: Arc<dyn KeyProvider> = provider;
        let registration = EncryptedDatabaseRegistration::new(name.clone(), config, key_provider);
        let authorization = entry.authorization.prepare(reload_interval).await?;
        prepared_entries.push(PreparedEntry {
            name,
            listen: entry.listen,
            database_id,
            maintenance_enabled,
            artifact_purge_enabled,
            storage_reencryption_enabled,
            index_reencryption_enabled,
            authorization,
            transport,
            registration: Some(registration),
        });
    }

    // Bind every route before opening any database. Address conflicts therefore
    // cannot publish or mutate only a prefix of the catalog.
    let mut listeners = Vec::with_capacity(prepared_entries.len());
    for entry in &prepared_entries {
        listeners.push(TcpListener::bind(entry.listen).await?);
    }

    let registrations = prepared_entries
        .iter_mut()
        .map(|entry| {
            entry
                .registration
                .take()
                .expect("prepared registration is consumed exactly once")
        })
        .collect();
    let registry = EncryptedDatabaseRegistry::open(
        registrations,
        DatabaseRuntime::default(),
        aggregate_memory,
    )?;

    let mut ready_entries = Vec::with_capacity(prepared_entries.len());
    for (entry, listener) in prepared_entries.into_iter().zip(listeners) {
        let database = registry
            .get(&entry.name)
            .ok_or("prepared encrypted database registry entry is missing")?;
        let legacy_owner_entries = entry.authorization.legacy_owner_entries();
        if legacy_owner_entries > 0 {
            warn!(
                database = %entry.name,
                legacy_owner_entries,
                "legacy API key entries grant owner compatibility capabilities"
            );
        }
        let authorizer =
            DatabaseBoundAuthorizer::shared(entry.authorization.authorizer(), entry.database_id);
        let router = encrypted_database_router_with_runtime(
            database.clone(),
            authorizer,
            options.max_body_bytes,
            EncryptedObservabilityRuntime {
                readiness: None,
                transport: entry.transport.controller.clone(),
            },
        );
        let hot_router = HotRouter::new(router);
        ready_entries.push(ReadyEntry {
            name: entry.name,
            listen: entry.listen,
            listener,
            database,
            authorization: entry.authorization,
            hot_router,
            transport: entry.transport,
            maintenance_enabled: entry.maintenance_enabled,
            artifact_purge_enabled: entry.artifact_purge_enabled,
            storage_reencryption_enabled: entry.storage_reencryption_enabled,
            index_reencryption_enabled: entry.index_reencryption_enabled,
            legacy_owner_entries,
        });
    }

    // Every database, authorization source, listener and router exists before
    // the first accept loop becomes reachable.
    let tls_reloads = prepared_tls.spawn_reloads();
    let (stop, _) = watch::channel(false);
    let mut servers = JoinSet::new();
    let mut authorization_reloads = Vec::<JoinHandle<()>>::new();
    let mut maintenance = Vec::new();
    for mut entry in ready_entries {
        let authorization_policy_generation = entry.authorization.policy_generation();
        let authorization_reload_enabled = entry.authorization.reload_enabled();
        if entry.maintenance_enabled {
            maintenance.push(EncryptedMaintenanceTask::spawn(
                entry.database,
                options.maintenance_interval_ms,
            ));
        }
        if let Some(task) = entry.authorization.spawn_reload() {
            authorization_reloads.push(task);
        }
        spawn_server(
            &mut servers,
            entry.listener,
            entry.hot_router,
            entry.transport.controller.clone(),
            stop.subscribe(),
        );
        info!(
            database = %entry.name,
            address = %entry.listen,
            architecture = std::env::consts::ARCH,
            crc32_policy = ?crc32.policy,
            crc32_kernel = crc32.backend,
            authorization_policy_generation,
            authorization_reload_enabled,
            authorization_reload_interval_ms = options.authorization_reload_interval_ms,
            legacy_owner_entries = entry.legacy_owner_entries,
            tls_enabled = entry.transport.controller.is_some(),
            tls_mode = ?entry.transport.mode,
            encrypted = true,
            route_profile = "encrypted-knowledge-index-v1",
            kms_provider = "aws",
            maintenance_enabled = entry.maintenance_enabled,
            artifact_purge_enabled = entry.artifact_purge_enabled,
            storage_reencryption_enabled = entry.storage_reencryption_enabled,
            index_reencryption_enabled = entry.index_reencryption_enabled,
            "CogniviumDB encrypted multi-database entry is listening"
        );
    }

    info!(
        database_count = registry.len(),
        declared_retained_memory_bytes = registry.declared_retained_memory_bytes(),
        "CogniviumDB encrypted multi-database catalog is active"
    );

    let server_result = supervise_servers(servers, stop, shutdown_signal()).await;
    for task in authorization_reloads {
        task.abort();
    }
    for task in tls_reloads {
        task.abort();
    }
    for task in maintenance {
        task.stop().await;
    }
    drop(registry);
    server_result?;
    Ok(())
}

fn spawn_server(
    servers: &mut JoinSet<io::Result<()>>,
    listener: TcpListener,
    hot_router: HotRouter,
    controller: Option<Arc<ReloadableTls>>,
    stop: watch::Receiver<bool>,
) {
    let shutdown = wait_for_shutdown(stop);
    servers.spawn(async move {
        match controller {
            Some(controller) => tls_server::serve(listener, hot_router, controller, shutdown).await,
            None => {
                axum::serve(listener, tower::make::Shared::new(hot_router))
                    .with_graceful_shutdown(shutdown)
                    .await
            }
        }
    });
}

async fn supervise_servers<F>(
    mut servers: JoinSet<io::Result<()>>,
    stop: watch::Sender<bool>,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()>,
{
    let mut server_error = None;
    tokio::select! {
        () = shutdown => {}
        result = servers.join_next() => {
            server_error = Some(unexpected_server_result(result));
        }
    }
    let _ = stop.send(true);
    while let Some(result) = servers.join_next().await {
        if server_error.is_none() {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => server_error = Some(error),
                Err(error) => server_error = Some(io::Error::other(error)),
            }
        }
    }
    match server_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn wait_for_shutdown(mut stop: watch::Receiver<bool>) {
    if *stop.borrow() {
        return;
    }
    while stop.changed().await.is_ok() {
        if *stop.borrow() {
            return;
        }
    }
}

fn unexpected_server_result(
    result: Option<Result<io::Result<()>, tokio::task::JoinError>>,
) -> io::Error {
    match result {
        Some(Ok(Err(error))) => error,
        Some(Err(error)) => io::Error::other(error),
        Some(Ok(Ok(()))) => io::Error::other("multi-database server exited unexpectedly"),
        None => io::Error::other("multi-database server set became empty unexpectedly"),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use axum::Router;
    use axum::routing::get;
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    fn write_catalog(directory: &Path, text: &str) -> PathBuf {
        let path = directory.join("catalog.json");
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    fn document(extra: &str) -> String {
        format!(
            r#"{{
                "format_version": 1,
                "databases": [{{
                    "name": "alpha",
                    "listen": "127.0.0.1:8181",
                    "data_dir": "/var/lib/cogniviumdb/alpha",
                    "encryption_profile_file": "/run/secrets/alpha-encryption.json",
                    "authorization": {{
                        "kind": "signed-token",
                        "file": "/run/secrets/alpha-trust.json"
                    }}{extra}
                }}]
            }}"#
        )
    }

    fn catalog_document(version: u32, tls_paths: &[Option<&Path>]) -> String {
        let mut databases = Vec::with_capacity(tls_paths.len());
        for (index, tls_path) in tls_paths.iter().enumerate() {
            let name = format!("database-{index:02}");
            let mut entry = json!({
                "name": name,
                "listen": format!("127.0.0.1:{}", 8181 + index),
                "data_dir": format!("/var/lib/cogniviumdb/{name}"),
                "encryption_profile_file": format!("/run/secrets/{name}-encryption.json"),
                "authorization": {
                    "kind": "signed-token",
                    "file": format!("/run/secrets/{name}-trust.json")
                }
            });
            if let Some(path) = tls_path {
                entry.as_object_mut().unwrap().insert(
                    "transport_tls_config_file".to_owned(),
                    Value::String(path.to_str().unwrap().to_owned()),
                );
            }
            databases.push(entry);
        }
        serde_json::to_string_pretty(&json!({
            "format_version": version,
            "databases": databases
        }))
        .unwrap()
    }

    struct TestTlsSource {
        configuration: PathBuf,
        certificate: PathBuf,
        private_key: PathBuf,
    }

    impl TestTlsSource {
        fn new(directory: &Path, name: &str) -> Self {
            let source = Self {
                configuration: directory.join(format!("{name}-tls.json")),
                certificate: directory.join(format!("{name}-server.pem")),
                private_key: directory.join(format!("{name}-server.key")),
            };
            source.write_identity();
            source.write_configuration(1);
            source
        }

        fn write_identity(&self) {
            let CertifiedKey { cert, key_pair } =
                generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            write_private(&self.certificate, cert.pem().as_bytes());
            write_private(&self.private_key, key_pair.serialize_pem().as_bytes());
        }

        fn write_configuration(&self, generation: u64) {
            write_private(
                &self.configuration,
                &serde_json::to_vec_pretty(&json!({
                    "format": "cognivium.transport-tls.v1",
                    "generation": generation,
                    "mode": "server",
                    "certificateChainFile": self.certificate,
                    "privateKeyFile": self.private_key,
                    "connections": {
                        "maximumConcurrent": 8,
                        "maximumPerIp": 4
                    },
                    "handshake": {
                        "timeoutMillis": 1_000,
                        "maximumConcurrent": 4,
                        "acceptedQueue": 4
                    }
                }))
                .unwrap(),
            );
        }
    }

    fn write_tls_source(directory: &Path, name: &str) -> TestTlsSource {
        TestTlsSource::new(directory, name)
    }

    fn write_private(path: &Path, bytes: &[u8]) {
        std::fs::write(path, bytes).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    async fn wait_until(timeout: Duration, predicate: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + timeout;
        while !predicate() {
            assert!(std::time::Instant::now() < deadline, "condition timed out");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn private_catalog_is_strict_bounded_and_redacted() {
        let directory = tempfile::tempdir().unwrap();
        let path = write_catalog(directory.path(), &document(""));
        let catalog = CatalogDocument::load(&path).unwrap();
        assert_eq!(catalog.databases.len(), 1);
        let debug = format!("{catalog:?}");
        assert!(!debug.contains("alpha-encryption"));
        assert!(!debug.contains("/var/lib"));

        let unknown = write_catalog(directory.path(), &document(",\"unknown\":true"));
        assert!(CatalogDocument::load(&unknown).is_err());
        let duplicate = document("").replacen(
            "\"format_version\": 1,",
            "\"format_version\": 1, \"format_version\": 1,",
            1,
        );
        let duplicate = write_catalog(directory.path(), &duplicate);
        assert!(CatalogDocument::load(&duplicate).is_err());
        std::fs::set_permissions(&duplicate, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(CatalogDocument::load(&duplicate).is_err());
    }

    #[test]
    fn catalog_rejects_duplicate_routes_authorization_and_invalid_paths() {
        let directory = tempfile::tempdir().unwrap();
        let first = document("");
        let entry = r#"{
            "name":"beta",
            "listen":"127.0.0.1:8181",
            "data_dir":"/var/lib/cogniviumdb/beta",
            "encryption_profile_file":"/run/secrets/beta-encryption.json",
            "authorization":{"kind":"oidc","file":"/run/secrets/beta-oidc.json"}
        }"#;
        let duplicate_listener =
            first.replacen("]\n            }", &format!(",{entry}]\n            }}"), 1);
        assert!(
            CatalogDocument::load(&write_catalog(directory.path(), &duplicate_listener)).is_err()
        );

        let duplicate_authorization = duplicate_listener
            .replace(
                "127.0.0.1:8181\",\n            \"data_dir\":\"/var/lib/cogniviumdb/beta",
                "127.0.0.1:8182\",\n            \"data_dir\":\"/var/lib/cogniviumdb/beta",
            )
            .replace(
                "/run/secrets/beta-oidc.json",
                "/run/secrets/alpha-trust.json",
            );
        assert!(
            CatalogDocument::load(&write_catalog(directory.path(), &duplicate_authorization))
                .is_err()
        );

        let relative = document("").replace("/var/lib/cogniviumdb/alpha", "relative/database");
        assert!(CatalogDocument::load(&write_catalog(directory.path(), &relative)).is_err());

        let ephemeral_listener = document("").replace("127.0.0.1:8181", "127.0.0.1:0");
        assert!(
            CatalogDocument::load(&write_catalog(directory.path(), &ephemeral_listener)).is_err()
        );

        let aliased_private_path = document("").replace(
            "/run/secrets/alpha-trust.json",
            "/run/secrets/../alpha-trust.json",
        );
        assert!(
            CatalogDocument::load(&write_catalog(directory.path(), &aliased_private_path)).is_err()
        );
    }

    #[test]
    fn catalog_v2_requires_unique_private_tls_sources_and_independent_controllers() {
        let directory = tempfile::tempdir().unwrap();
        let alpha_tls = write_tls_source(directory.path(), "alpha");
        let beta_tls = write_tls_source(directory.path(), "beta");

        let missing = catalog_document(2, &[None]);
        assert!(CatalogDocument::load(&write_catalog(directory.path(), &missing)).is_err());
        let legacy_with_entry_tls = catalog_document(1, &[Some(&alpha_tls.configuration)]);
        assert!(
            CatalogDocument::load(&write_catalog(directory.path(), &legacy_with_entry_tls))
                .is_err()
        );
        let relative = catalog_document(2, &[Some(Path::new("relative/tls.json"))]);
        assert!(CatalogDocument::load(&write_catalog(directory.path(), &relative)).is_err());
        let duplicate = catalog_document(
            2,
            &[
                Some(&alpha_tls.configuration),
                Some(&alpha_tls.configuration),
            ],
        );
        assert!(CatalogDocument::load(&write_catalog(directory.path(), &duplicate)).is_err());

        let valid = catalog_document(
            2,
            &[
                Some(&alpha_tls.configuration),
                Some(&beta_tls.configuration),
            ],
        );
        let catalog = CatalogDocument::load(&write_catalog(directory.path(), &valid)).unwrap();
        let listeners = catalog
            .databases
            .iter()
            .map(|entry| entry.listen)
            .collect::<Vec<_>>();
        let conflict =
            super::super::tls_options::TlsOptions::for_test(Some(alpha_tls.configuration.clone()));
        assert!(PreparedCatalogTls::prepare(&catalog, &conflict, &listeners).is_err());

        let options = super::super::tls_options::TlsOptions::for_test(None);
        let prepared = PreparedCatalogTls::prepare(&catalog, &options, &listeners).unwrap();
        assert_eq!(prepared.entries.len(), 2);
        let alpha = prepared.entries[0].controller.as_ref().unwrap();
        let beta = prepared.entries[1].controller.as_ref().unwrap();
        assert!(!Arc::ptr_eq(alpha, beta));
        assert_eq!(prepared.entries[0].mode, Some(TransportTlsMode::Server));
        assert_eq!(prepared.entries[1].mode, Some(TransportTlsMode::Server));
        assert!(matches!(
            prepared.reload_sources,
            TlsReloadSources::PerEntry(ref sources) if sources.len() == 2
        ));

        let legacy = catalog_document(1, &[None, None]);
        let legacy = CatalogDocument::load(&write_catalog(directory.path(), &legacy)).unwrap();
        let listeners = legacy
            .databases
            .iter()
            .map(|entry| entry.listen)
            .collect::<Vec<_>>();
        let options =
            super::super::tls_options::TlsOptions::for_test(Some(alpha_tls.configuration));
        let prepared = PreparedCatalogTls::prepare(&legacy, &options, &listeners).unwrap();
        let alpha = prepared.entries[0].controller.as_ref().unwrap();
        let beta = prepared.entries[1].controller.as_ref().unwrap();
        assert!(Arc::ptr_eq(alpha, beta));
        assert!(matches!(
            prepared.reload_sources,
            TlsReloadSources::Shared(Some(_))
        ));
    }

    #[test]
    fn catalog_v2_prepares_32_distinct_transport_controllers() {
        let directory = tempfile::tempdir().unwrap();
        let sources = (0..MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES)
            .map(|index| write_tls_source(directory.path(), &format!("database-{index:02}")))
            .collect::<Vec<_>>();
        let paths = sources
            .iter()
            .map(|source| Some(source.configuration.as_path()))
            .collect::<Vec<_>>();
        let document = catalog_document(2, &paths);
        let catalog = CatalogDocument::load(&write_catalog(directory.path(), &document)).unwrap();
        let listeners = catalog
            .databases
            .iter()
            .map(|entry| entry.listen)
            .collect::<Vec<_>>();
        let options = super::super::tls_options::TlsOptions::for_test(None);
        let prepared = PreparedCatalogTls::prepare(&catalog, &options, &listeners).unwrap();
        assert_eq!(
            prepared.entries.len(),
            MAX_ENCRYPTED_DATABASE_REGISTRY_ENTRIES
        );
        for (index, entry) in prepared.entries.iter().enumerate() {
            let controller = entry.controller.as_ref().unwrap();
            assert_eq!(entry.mode, Some(TransportTlsMode::Server));
            assert!(
                prepared.entries[..index]
                    .iter()
                    .all(|other| { !Arc::ptr_eq(controller, other.controller.as_ref().unwrap()) })
            );
        }
    }

    #[tokio::test]
    async fn catalog_v2_tls_reload_failure_and_rotation_are_entry_local() {
        let directory = tempfile::tempdir().unwrap();
        let alpha_tls = write_tls_source(directory.path(), "alpha-reload");
        let beta_tls = write_tls_source(directory.path(), "beta-reload");
        let document = catalog_document(
            2,
            &[
                Some(&alpha_tls.configuration),
                Some(&beta_tls.configuration),
            ],
        );
        let catalog = CatalogDocument::load(&write_catalog(directory.path(), &document)).unwrap();
        let listeners = catalog
            .databases
            .iter()
            .map(|entry| entry.listen)
            .collect::<Vec<_>>();
        let options = super::super::tls_options::TlsOptions::for_test(None);
        let prepared = PreparedCatalogTls::prepare(&catalog, &options, &listeners).unwrap();
        let alpha = prepared.entries[0].controller.as_ref().unwrap().clone();
        let beta = prepared.entries[1].controller.as_ref().unwrap().clone();
        let reloads = prepared.spawn_reloads();

        write_private(&alpha_tls.configuration, b"{");
        wait_until(Duration::from_secs(2), || !alpha.is_available()).await;
        assert!(beta.is_available());
        assert_eq!(beta.metrics().configuration_generation, 1);

        alpha_tls.write_configuration(1);
        wait_until(Duration::from_secs(2), || alpha.is_available()).await;
        assert_eq!(alpha.metrics().configuration_generation, 1);
        assert_eq!(beta.metrics().configuration_generation, 1);

        alpha_tls.write_configuration(2);
        wait_until(Duration::from_secs(2), || {
            alpha.metrics().configuration_generation == 2 && alpha.is_available()
        })
        .await;
        assert_eq!(beta.metrics().configuration_generation, 1);
        assert!(beta.is_available());
        assert_eq!(alpha.metrics().configuration_reload_failures, 1);
        assert_eq!(alpha.metrics().configuration_reload_successes, 2);
        assert_eq!(beta.metrics().configuration_reload_failures, 0);
        assert_eq!(beta.metrics().configuration_reload_successes, 0);

        for reload in reloads {
            reload.abort();
        }
    }

    async fn request(address: SocketAddr) -> String {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        String::from_utf8(response).unwrap()
    }

    #[tokio::test]
    async fn fixed_listeners_serve_distinct_routers_and_stop_as_one_group() {
        let alpha = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let beta = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let alpha_address = alpha.local_addr().unwrap();
        let beta_address = beta.local_addr().unwrap();
        let (stop, _) = watch::channel(false);
        let mut servers = JoinSet::new();
        spawn_server(
            &mut servers,
            alpha,
            HotRouter::new(Router::new().route("/", get(|| async { "alpha" }))),
            None,
            stop.subscribe(),
        );
        spawn_server(
            &mut servers,
            beta,
            HotRouter::new(Router::new().route("/", get(|| async { "beta" }))),
            None,
            stop.subscribe(),
        );
        let (shutdown, shutdown_requested) = tokio::sync::oneshot::channel();
        let supervisor = tokio::spawn(supervise_servers(servers, stop, async move {
            let _ = shutdown_requested.await;
        }));

        let alpha_response = request(alpha_address).await;
        let beta_response = request(beta_address).await;
        assert!(alpha_response.ends_with("alpha"));
        assert!(beta_response.ends_with("beta"));
        shutdown.send(()).unwrap();
        assert!(supervisor.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn unexpected_server_exit_stops_the_remaining_group() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (stop, _) = watch::channel(false);
        let mut servers = JoinSet::new();
        spawn_server(
            &mut servers,
            listener,
            HotRouter::new(Router::new().route("/", get(|| async { "active" }))),
            None,
            stop.subscribe(),
        );
        servers.spawn(async { Ok(()) });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            supervise_servers(servers, stop, std::future::pending()),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Other);
    }
}
