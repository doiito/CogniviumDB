use std::{fmt, path::PathBuf, sync::Arc, time::Duration};

use cognivium_private_file::{
    PrivateByteSnapshot, PrivateFileIdentity, inspect_private_configuration, read_private_bytes,
    read_private_json_configuration,
};
use cognivium_transport_tls::{
    MAXIMUM_CA_PEM_BYTES, MAXIMUM_CERTIFICATE_PEM_BYTES, MAXIMUM_CONFIG_BYTES,
    MAXIMUM_CRL_PEM_BYTES, MAXIMUM_PRIVATE_KEY_PEM_BYTES, ReloadableTls, TlsMaterial,
    TransportSnapshot, TransportTlsConfig, TransportTlsMode,
};
use cogniviumdb::api::Action;
use tokio::task::JoinHandle;
use tracing::{info, warn};
use zeroize::Zeroizing;

const CONFIGURATION_LABEL: &str = "TLS configuration file";
const CERTIFICATE_LABEL: &str = "TLS server certificate chain";
const PRIVATE_KEY_LABEL: &str = "TLS server private key";
const CLIENT_CA_LABEL: &str = "TLS client CA bundle";
const CLIENT_CRL_LABEL: &str = "TLS client CRL bundle";

pub(super) struct PreparedTls {
    source_path: PathBuf,
    reload_interval: Duration,
    controller: Arc<ReloadableTls>,
    watch: WatchSet,
    digest: [u8; 32],
    mode: TransportTlsMode,
}

impl fmt::Debug for PreparedTls {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedTls")
            .field("source_path", &"[REDACTED]")
            .field("reload_interval", &self.reload_interval)
            .field("controller", &self.controller)
            .field("watch", &self.watch)
            .field("digest", &"[REDACTED]")
            .field("mode", &self.mode)
            .finish()
    }
}

impl PreparedTls {
    pub(super) fn prepare(
        source_path: PathBuf,
        reload_interval: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let loaded = load(&source_path)?;
        let mode = loaded.snapshot.mode();
        Ok(Self {
            source_path,
            reload_interval,
            controller: Arc::new(ReloadableTls::new(loaded.snapshot)),
            watch: loaded.watch,
            digest: loaded.digest,
            mode,
        })
    }

    #[must_use]
    pub(super) fn controller(&self) -> Arc<ReloadableTls> {
        self.controller.clone()
    }

    #[must_use]
    pub(super) const fn mode(&self) -> TransportTlsMode {
        self.mode
    }

    pub(super) fn spawn_reload(&self) -> JoinHandle<()> {
        let source_path = self.source_path.clone();
        let reload_interval = self.reload_interval;
        let controller = self.controller.clone();
        let mut watch = self.watch.clone();
        let mut digest = self.digest;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(reload_interval);
            interval.tick().await;
            loop {
                interval.tick().await;
                if controller.expire_if_needed() {
                    warn!("TLS snapshot became unavailable at its revocation deadline");
                }
                if !watch.changed(&source_path) {
                    continue;
                }
                match load(&source_path) {
                    Ok(loaded) if loaded.digest == digest => {
                        let recovered = controller.recover_same_snapshot(&digest);
                        watch = loaded.watch;
                        if recovered {
                            info!("TLS snapshot recovered without a semantic change");
                        }
                    }
                    Ok(loaded) => {
                        let next_generation = loaded.snapshot.generation();
                        match controller.activate(loaded.snapshot) {
                            Ok((previous_generation, _)) => {
                                digest = loaded.digest;
                                watch = loaded.watch;
                                info!(
                                    previous_generation,
                                    next_generation, "TLS snapshot activated"
                                );
                            }
                            Err(error) => {
                                watch = loaded.watch;
                                controller.mark_unavailable();
                                warn!(reason = %error, "TLS snapshot activation rejected");
                            }
                        }
                    }
                    Err(error) => {
                        if let Some(observed) = observe_watch_set(&source_path) {
                            watch = observed;
                        }
                        controller.mark_unavailable();
                        warn!(reason = %error, "TLS snapshot reload failed");
                    }
                }
            }
        })
    }
}

struct Loaded {
    snapshot: TransportSnapshot,
    watch: WatchSet,
    digest: [u8; 32],
}

#[derive(Clone)]
struct WatchSet {
    configuration: PrivateFileIdentity,
    materials: Vec<MaterialWatch>,
}

impl fmt::Debug for WatchSet {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WatchSet")
            .field("configuration", &self.configuration)
            .field("material_count", &self.materials.len())
            .finish()
    }
}

impl WatchSet {
    fn changed(&self, source_path: &std::path::Path) -> bool {
        if match inspect_private_configuration(
            source_path,
            CONFIGURATION_LABEL,
            MAXIMUM_CONFIG_BYTES as u64,
        ) {
            Ok(identity) => identity != self.configuration,
            Err(_) => true,
        } {
            return true;
        }
        self.materials.iter().any(MaterialWatch::changed)
    }
}

#[derive(Clone)]
struct MaterialWatch {
    path: PathBuf,
    label: &'static str,
    maximum_bytes: u64,
    identity: Option<PrivateFileIdentity>,
}

impl MaterialWatch {
    fn changed(&self) -> bool {
        let observed =
            inspect_private_configuration(&self.path, self.label, self.maximum_bytes).ok();
        observed.as_ref() != self.identity.as_ref()
    }
}

fn observe_watch_set(path: &std::path::Path) -> Option<WatchSet> {
    let source =
        read_private_json_configuration(path, CONFIGURATION_LABEL, MAXIMUM_CONFIG_BYTES as u64)
            .ok()?;
    let config = TransportTlsConfig::from_json(source.text.as_bytes(), |action| {
        Action::parse(action).is_some()
    });
    let materials = config.map_or_else(
        |_| Vec::new(),
        |config| {
            let mut materials = Vec::with_capacity(4);
            materials.push(observe_material(
                config.certificate_chain_file().to_owned(),
                CERTIFICATE_LABEL,
                MAXIMUM_CERTIFICATE_PEM_BYTES,
            ));
            materials.push(observe_material(
                config.private_key_file().to_owned(),
                PRIVATE_KEY_LABEL,
                MAXIMUM_PRIVATE_KEY_PEM_BYTES,
            ));
            if let Some(path) = config.client_ca_file() {
                materials.push(observe_material(
                    path.to_owned(),
                    CLIENT_CA_LABEL,
                    MAXIMUM_CA_PEM_BYTES,
                ));
            }
            if let Some(path) = config.client_crl_file() {
                materials.push(observe_material(
                    path.to_owned(),
                    CLIENT_CRL_LABEL,
                    MAXIMUM_CRL_PEM_BYTES,
                ));
            }
            materials
        },
    );
    Some(WatchSet {
        configuration: source.identity,
        materials,
    })
}

fn observe_material(path: PathBuf, label: &'static str, maximum_bytes: u64) -> MaterialWatch {
    let identity = inspect_private_configuration(&path, label, maximum_bytes).ok();
    MaterialWatch {
        path,
        label,
        maximum_bytes,
        identity,
    }
}

fn load(path: &std::path::Path) -> Result<Loaded, Box<dyn std::error::Error>> {
    let source =
        read_private_json_configuration(path, CONFIGURATION_LABEL, MAXIMUM_CONFIG_BYTES as u64)?;
    let config = TransportTlsConfig::from_json(source.text.as_bytes(), |action| {
        Action::parse(action).is_some()
    })?;
    let certificate = read_material(
        config.certificate_chain_file(),
        CERTIFICATE_LABEL,
        MAXIMUM_CERTIFICATE_PEM_BYTES,
    )?;
    let private_key = read_material(
        config.private_key_file(),
        PRIVATE_KEY_LABEL,
        MAXIMUM_PRIVATE_KEY_PEM_BYTES,
    )?;
    let private_key_identity = private_key.identity.clone();
    let key = Zeroizing::new(private_key.bytes);
    let client_ca = config
        .client_ca_file()
        .map(|path| read_material(path, CLIENT_CA_LABEL, MAXIMUM_CA_PEM_BYTES))
        .transpose()?;
    let client_crl = config
        .client_crl_file()
        .map(|path| read_material(path, CLIENT_CRL_LABEL, MAXIMUM_CRL_PEM_BYTES))
        .transpose()?;

    let mut watches = Vec::with_capacity(4);
    watches.push(watch(
        config.certificate_chain_file().to_owned(),
        CERTIFICATE_LABEL,
        MAXIMUM_CERTIFICATE_PEM_BYTES,
        certificate.identity.clone(),
    ));
    watches.push(watch(
        config.private_key_file().to_owned(),
        PRIVATE_KEY_LABEL,
        MAXIMUM_PRIVATE_KEY_PEM_BYTES,
        private_key_identity,
    ));
    if let (Some(path), Some(material)) = (config.client_ca_file(), client_ca.as_ref()) {
        watches.push(watch(
            path.to_owned(),
            CLIENT_CA_LABEL,
            MAXIMUM_CA_PEM_BYTES,
            material.identity.clone(),
        ));
    }
    if let (Some(path), Some(material)) = (config.client_crl_file(), client_crl.as_ref()) {
        watches.push(watch(
            path.to_owned(),
            CLIENT_CRL_LABEL,
            MAXIMUM_CRL_PEM_BYTES,
            material.identity.clone(),
        ));
    }
    confirm_identity(
        path,
        CONFIGURATION_LABEL,
        MAXIMUM_CONFIG_BYTES as u64,
        &source.identity,
    )?;
    for material in &watches {
        let expected = material
            .identity
            .as_ref()
            .ok_or("loaded TLS material has no stable identity")?;
        confirm_identity(
            &material.path,
            material.label,
            material.maximum_bytes,
            expected,
        )?;
    }

    let digest = composite_digest(
        source.text.as_bytes(),
        &certificate.bytes,
        &key,
        client_ca.as_ref().map(|value| value.bytes.as_slice()),
        client_crl.as_ref().map(|value| value.bytes.as_slice()),
    );
    let snapshot = TransportSnapshot::build(
        &config,
        TlsMaterial {
            certificate_chain_pem: &certificate.bytes,
            private_key_pem: &key,
            client_ca_pem: client_ca.as_ref().map(|value| value.bytes.as_slice()),
            client_crl_pem: client_crl.as_ref().map(|value| value.bytes.as_slice()),
        },
        digest,
    )?;
    Ok(Loaded {
        snapshot,
        watch: WatchSet {
            configuration: source.identity,
            materials: watches,
        },
        digest,
    })
}

fn read_material(
    path: &std::path::Path,
    label: &'static str,
    maximum_bytes: u64,
) -> Result<PrivateByteSnapshot, Box<dyn std::error::Error>> {
    Ok(read_private_bytes(path, label, maximum_bytes)?)
}

fn watch(
    path: PathBuf,
    label: &'static str,
    maximum_bytes: u64,
    identity: PrivateFileIdentity,
) -> MaterialWatch {
    MaterialWatch {
        path,
        label,
        maximum_bytes,
        identity: Some(identity),
    }
}

fn confirm_identity(
    path: &std::path::Path,
    label: &'static str,
    maximum_bytes: u64,
    expected: &PrivateFileIdentity,
) -> Result<(), Box<dyn std::error::Error>> {
    if &inspect_private_configuration(path, label, maximum_bytes)? != expected {
        return Err(format!("{label}: source identity changed during snapshot assembly").into());
    }
    Ok(())
}

fn composite_digest(
    configuration: &[u8],
    certificate: &[u8],
    private_key: &[u8],
    client_ca: Option<&[u8]>,
    client_crl: Option<&[u8]>,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.transport-tls.snapshot.v1\0");
    for value in [
        Some(configuration),
        Some(certificate),
        Some(private_key),
        client_ca,
        client_crl,
    ] {
        match value {
            Some(value) => {
                hasher.update(&[1]);
                hasher.update(&(value.len() as u64).to_le_bytes());
                hasher.update(value);
            }
            None => {
                hasher.update(&[0]);
            }
        };
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Instant};

    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use serde_json::json;

    use super::*;

    struct Files {
        _root: tempfile::TempDir,
        configuration: PathBuf,
        certificate: PathBuf,
        private_key: PathBuf,
    }

    impl Files {
        fn new(generation: u64) -> Self {
            let root = tempfile::tempdir().unwrap();
            let configuration = root.path().join("tls.json");
            let certificate = root.path().join("server.pem");
            let private_key = root.path().join("server.key");
            let files = Self {
                _root: root,
                configuration,
                certificate,
                private_key,
            };
            files.write_identity();
            files.write_config(generation);
            files
        }

        fn write_identity(&self) {
            let CertifiedKey { cert, key_pair } =
                generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            write_private(&self.certificate, cert.pem().as_bytes());
            write_private(&self.private_key, key_pair.serialize_pem().as_bytes());
        }

        fn write_config(&self, generation: u64) {
            let document = serde_json::to_vec_pretty(&json!({
                "format": "cognivium.transport-tls.v1",
                "generation": generation,
                "mode": "server",
                "certificateChainFile": self.certificate,
                "privateKeyFile": self.private_key,
                "handshake": {
                    "timeoutMillis": 1000,
                    "maximumConcurrent": 4,
                    "acceptedQueue": 4
                }
            }))
            .unwrap();
            write_private(&self.configuration, &document);
        }
    }

    fn write_private(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    async fn wait_until(timeout: Duration, predicate: impl Fn() -> bool) {
        let deadline = Instant::now() + timeout;
        while !predicate() {
            assert!(Instant::now() < deadline, "condition timed out");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn complete_snapshot_loads_and_all_debug_output_is_redacted() {
        let files = Files::new(1);
        let prepared =
            PreparedTls::prepare(files.configuration.clone(), Duration::from_millis(250)).unwrap();
        assert_eq!(prepared.mode(), TransportTlsMode::Server);
        assert!(prepared.controller().is_available());
        let debug = format!("{prepared:?}");
        assert!(!debug.contains(files._root.path().to_str().unwrap()));

        fs::set_permissions(&files.private_key, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(load(&files.configuration).is_err());
    }

    #[tokio::test]
    async fn reload_fails_closed_recovers_same_and_activates_higher_generation() {
        let files = Files::new(7);
        let prepared =
            PreparedTls::prepare(files.configuration.clone(), Duration::from_millis(250)).unwrap();
        let controller = prepared.controller();
        let reload = prepared.spawn_reload();

        write_private(&files.configuration, b"{");
        wait_until(Duration::from_secs(2), || !controller.is_available()).await;
        files.write_config(7);
        wait_until(Duration::from_secs(2), || controller.is_available()).await;
        assert_eq!(controller.metrics().configuration_generation, 7);

        files.write_identity();
        files.write_config(8);
        wait_until(Duration::from_secs(2), || {
            controller.metrics().configuration_generation == 8 && controller.is_available()
        })
        .await;
        assert_eq!(controller.metrics().configuration_reload_failures, 1);
        assert_eq!(controller.metrics().configuration_reload_successes, 2);
        assert_eq!(
            controller.authorize(
                Some(&cognivium_transport_tls::TransportSession::server_authenticated(7)),
                "tenant",
                "subject",
                "knowledge.read"
            ),
            Err(cognivium_transport_tls::TransportPolicyDenial::StaleSession)
        );
        reload.abort();
    }
}
