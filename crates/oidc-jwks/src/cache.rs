use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use cognivium_auth_token::{SignatureAlgorithmRegistry, TrustSnapshot};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use serde_json::{Map, Value, json};

use crate::compose::{ComposedTrust, compose_trust};
use crate::config::OidcConfig;
use crate::error::{OidcError, cache};
use crate::{MAXIMUM_DISCOVERY_BYTES, MAXIMUM_JWKS_BYTES, validate_discovery};

const CACHE_FORMAT: &str = "cognivium.oidc-cache.v1";
const LOCK_FILE: &str = "LOCK";
const STAGING_FILE: &str = "STAGING";
const SLOT_FILES: [&str; 2] = ["slot-0.json", "slot-1.json"];
const MAXIMUM_CACHE_BYTES: usize = 48 * 1024 * 1024;
const MAXIMUM_TOTAL_REMOTE_BYTES: usize = 34 * 1024 * 1024;
const MAXIMUM_ISSUERS: usize = 32;
const MAXIMUM_ETAG_BYTES: usize = 512;

#[derive(Clone, PartialEq, Eq)]
pub struct CachedIssuer {
    issuer: String,
    discovery: Vec<u8>,
    jwks: Vec<u8>,
    discovery_etag: Option<String>,
    jwks_etag: Option<String>,
}

impl fmt::Debug for CachedIssuer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CachedIssuer")
            .field("issuer", &"[REDACTED]")
            .field("discovery_bytes", &self.discovery.len())
            .field("jwks_bytes", &self.jwks.len())
            .field(
                "discovery_etag",
                &self.discovery_etag.as_ref().map(|_| "[REDACTED]"),
            )
            .field("jwks_etag", &self.jwks_etag.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl CachedIssuer {
    pub fn new(
        issuer: impl Into<String>,
        discovery: Vec<u8>,
        jwks: Vec<u8>,
        discovery_etag: Option<String>,
        jwks_etag: Option<String>,
    ) -> Result<Self, OidcError> {
        let issuer = issuer.into();
        if !valid_text(&issuer, 512)
            || discovery.is_empty()
            || discovery.len() > MAXIMUM_DISCOVERY_BYTES
            || jwks.is_empty()
            || jwks.len() > MAXIMUM_JWKS_BYTES
            || discovery_etag
                .as_deref()
                .is_some_and(|value| !valid_etag(value))
            || jwks_etag.as_deref().is_some_and(|value| !valid_etag(value))
        {
            return Err(cache("OIDC cached issuer material violates its boundary"));
        }
        Ok(Self {
            issuer,
            discovery,
            jwks,
            discovery_etag,
            jwks_etag,
        })
    }

    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }
    #[must_use]
    pub fn discovery(&self) -> &[u8] {
        &self.discovery
    }
    #[must_use]
    pub fn jwks(&self) -> &[u8] {
        &self.jwks
    }
    #[must_use]
    pub fn discovery_etag(&self) -> Option<&str> {
        self.discovery_etag.as_deref()
    }
    #[must_use]
    pub fn jwks_etag(&self) -> Option<&str> {
        self.jwks_etag.as_deref()
    }

    fn wire(&self) -> Value {
        json!({
            "issuer": self.issuer,
            "discovery": URL_SAFE_NO_PAD.encode(&self.discovery),
            "jwks": URL_SAFE_NO_PAD.encode(&self.jwks),
            "discovery_etag": self.discovery_etag,
            "jwks_etag": self.jwks_etag,
        })
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct CacheRecord {
    sequence: u64,
    previous_seal: [u8; 32],
    policy_epoch: u64,
    policy_digest: [u8; 32],
    semantic_digest: [u8; 32],
    policy_generation: u64,
    validated_at_unix_seconds: u64,
    issuers: BTreeMap<String, CachedIssuer>,
    seal: [u8; 32],
}

/// Result of validating cached trust material against the current policy and clock.
pub enum CacheTrustState {
    Fresh(ComposedTrust),
    Stale(StaleCacheTrust),
}

impl fmt::Debug for CacheTrustState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fresh(trust) => formatter
                .debug_tuple("Fresh")
                .field(&trust.snapshot().policy_generation())
                .finish(),
            Self::Stale(trust) => formatter.debug_tuple("Stale").field(trust).finish(),
        }
    }
}

/// Fully validated but expired trust that may only seed an unavailable provider.
pub struct StaleCacheTrust {
    snapshot: TrustSnapshot,
}

impl StaleCacheTrust {
    /// Consumes the cache material for a provider that must be marked unavailable
    /// before it is published to any request-serving component.
    #[must_use]
    pub fn into_snapshot_for_unavailable_authorizer(self) -> TrustSnapshot {
        self.snapshot
    }
}

impl fmt::Debug for StaleCacheTrust {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StaleCacheTrust")
            .field("policy_generation", &self.snapshot.policy_generation())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for CacheRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CacheRecord")
            .field("sequence", &self.sequence)
            .field("policy_epoch", &self.policy_epoch)
            .field("policy_generation", &self.policy_generation)
            .field("validated_at_unix_seconds", &self.validated_at_unix_seconds)
            .field("issuer_count", &self.issuers.len())
            .finish_non_exhaustive()
    }
}

impl CacheRecord {
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }
    #[must_use]
    pub const fn policy_epoch(&self) -> u64 {
        self.policy_epoch
    }
    #[must_use]
    pub const fn policy_generation(&self) -> u64 {
        self.policy_generation
    }
    #[must_use]
    pub const fn validated_at_unix_seconds(&self) -> u64 {
        self.validated_at_unix_seconds
    }
    #[must_use]
    pub const fn semantic_digest(&self) -> &[u8; 32] {
        &self.semantic_digest
    }
    #[must_use]
    pub const fn policy_digest(&self) -> &[u8; 32] {
        &self.policy_digest
    }
    #[must_use]
    pub fn issuers(&self) -> impl ExactSizeIterator<Item = &CachedIssuer> {
        self.issuers.values()
    }
    #[must_use]
    pub fn issuer(&self, issuer: &str) -> Option<&CachedIssuer> {
        self.issuers.get(issuer)
    }

    pub fn restore(
        &self,
        config: &OidcConfig,
        now_unix_seconds: u64,
        algorithms: &SignatureAlgorithmRegistry,
    ) -> Result<ComposedTrust, OidcError> {
        match self.restore_classified(config, now_unix_seconds, algorithms)? {
            CacheTrustState::Fresh(trust) => Ok(trust),
            CacheTrustState::Stale(_) => Err(cache("OIDC cache is stale")),
        }
    }

    /// Validates policy binding and all cached Discovery/JWKS material before
    /// classifying freshness. Stale material remains wrapped so callers cannot
    /// accidentally treat it as an ordinary available restore.
    pub fn restore_classified(
        &self,
        config: &OidcConfig,
        now_unix_seconds: u64,
        algorithms: &SignatureAlgorithmRegistry,
    ) -> Result<CacheTrustState, OidcError> {
        if now_unix_seconds < self.validated_at_unix_seconds {
            return Err(cache("OIDC cache clock moved backwards"));
        }
        let stale = now_unix_seconds - self.validated_at_unix_seconds
            >= config.refresh().stale_if_error().as_secs();
        let trust = self.restore_material(config, algorithms)?;
        if stale {
            Ok(CacheTrustState::Stale(StaleCacheTrust {
                snapshot: trust.into_snapshot(),
            }))
        } else {
            Ok(CacheTrustState::Fresh(trust))
        }
    }

    fn restore_material(
        &self,
        config: &OidcConfig,
        algorithms: &SignatureAlgorithmRegistry,
    ) -> Result<ComposedTrust, OidcError> {
        if self.policy_epoch != config.policy_epoch()
            || &self.policy_digest != config.semantic_digest()
        {
            return Err(cache("OIDC cache does not match the configured policy"));
        }
        let trust = validate_material(
            config,
            self.issuers.values(),
            self.policy_generation,
            algorithms,
        )?;
        if trust.semantic_digest() != &self.semantic_digest {
            return Err(cache(
                "OIDC cache semantic digest does not match its material",
            ));
        }
        Ok(trust)
    }

    fn encoded(&self) -> Result<Vec<u8>, OidcError> {
        let mut value = self.wire_without_seal();
        value.insert("seal".into(), Value::String(encode_digest(&self.seal)));
        let encoded = serde_json::to_vec(&Value::Object(value))
            .map_err(|_| cache("OIDC cache record could not be encoded"))?;
        if encoded.len() > MAXIMUM_CACHE_BYTES {
            return Err(cache("OIDC cache record exceeds its byte boundary"));
        }
        Ok(encoded)
    }

    fn wire_without_seal(&self) -> Map<String, Value> {
        let mut value = Map::new();
        value.insert("format".into(), Value::String(CACHE_FORMAT.into()));
        value.insert("sequence".into(), json!(self.sequence));
        value.insert(
            "previous_seal".into(),
            Value::String(encode_digest(&self.previous_seal)),
        );
        value.insert("policy_epoch".into(), json!(self.policy_epoch));
        value.insert(
            "policy_digest".into(),
            Value::String(encode_digest(&self.policy_digest)),
        );
        value.insert(
            "semantic_digest".into(),
            Value::String(encode_digest(&self.semantic_digest)),
        );
        value.insert("policy_generation".into(), json!(self.policy_generation));
        value.insert(
            "validated_at_unix_seconds".into(),
            json!(self.validated_at_unix_seconds),
        );
        value.insert(
            "issuers".into(),
            Value::Array(self.issuers.values().map(CachedIssuer::wire).collect()),
        );
        value
    }

    pub(crate) fn decode(source: &[u8]) -> Result<Self, OidcError> {
        let value =
            cognivium_strict_json::parse_strict_json(source, MAXIMUM_CACHE_BYTES, 16, 16_384)
                .map_err(|_| cache("OIDC cache JSON is invalid"))?;
        let root = value
            .as_object()
            .ok_or_else(|| cache("OIDC cache root must be an object"))?;
        exact(
            root,
            &[
                "format",
                "issuers",
                "policy_digest",
                "policy_epoch",
                "policy_generation",
                "previous_seal",
                "seal",
                "semantic_digest",
                "sequence",
                "validated_at_unix_seconds",
            ],
        )?;
        if string(root, "format", 128)? != CACHE_FORMAT {
            return Err(cache("OIDC cache format is unsupported"));
        }
        let sequence = integer(root, "sequence")?;
        let previous_seal = digest(root, "previous_seal")?;
        let policy_epoch = integer(root, "policy_epoch")?;
        let policy_digest = digest(root, "policy_digest")?;
        let semantic_digest = digest(root, "semantic_digest")?;
        let policy_generation = integer(root, "policy_generation")?;
        let validated_at_unix_seconds = integer(root, "validated_at_unix_seconds")?;
        if sequence == 0
            || policy_epoch == 0
            || policy_generation == 0
            || validated_at_unix_seconds == 0
            || (sequence == 1 && previous_seal != [0; 32])
            || (sequence > 1 && previous_seal == [0; 32])
        {
            return Err(cache("OIDC cache monotonic fields are invalid"));
        }
        let values = root
            .get("issuers")
            .and_then(Value::as_array)
            .filter(|values| (1..=MAXIMUM_ISSUERS).contains(&values.len()))
            .ok_or_else(|| cache("OIDC cache issuer array is invalid"))?;
        let mut issuers = BTreeMap::new();
        let mut total_remote_bytes = 0_usize;
        for value in values {
            let issuer = decode_issuer(value)?;
            total_remote_bytes = total_remote_bytes
                .checked_add(issuer.discovery.len())
                .and_then(|total| total.checked_add(issuer.jwks.len()))
                .ok_or_else(|| cache("OIDC cache remote byte count overflow"))?;
            if total_remote_bytes > MAXIMUM_TOTAL_REMOTE_BYTES
                || issuers.insert(issuer.issuer.clone(), issuer).is_some()
            {
                return Err(cache("OIDC cache issuers are duplicated or too large"));
            }
        }
        let seal = digest(root, "seal")?;
        let record = Self {
            sequence,
            previous_seal,
            policy_epoch,
            policy_digest,
            semantic_digest,
            policy_generation,
            validated_at_unix_seconds,
            issuers,
            seal,
        };
        if record.compute_seal()? != record.seal {
            return Err(cache("OIDC cache seal verification failed"));
        }
        Ok(record)
    }

    fn compute_seal(&self) -> Result<[u8; 32], OidcError> {
        let encoded = serde_json::to_vec(&Value::Object(self.wire_without_seal()))
            .map_err(|_| cache("OIDC cache seal input could not be encoded"))?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-oidc-cache-record-v1\0");
        hasher.update(&encoded);
        Ok(*hasher.finalize().as_bytes())
    }
}

pub struct PreparedCacheRecord {
    record: CacheRecord,
    trust: ComposedTrust,
}

impl fmt::Debug for PreparedCacheRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedCacheRecord")
            .field("record", &self.record)
            .field("trust", &self.trust)
            .finish()
    }
}

impl PreparedCacheRecord {
    #[must_use]
    pub const fn record(&self) -> &CacheRecord {
        &self.record
    }
    #[must_use]
    pub const fn trust(&self) -> &ComposedTrust {
        &self.trust
    }
    #[must_use]
    pub fn into_parts(self) -> (CacheRecord, ComposedTrust) {
        (self.record, self.trust)
    }
}

pub fn prepare_cache_record(
    config: &OidcConfig,
    previous: Option<&CacheRecord>,
    material: Vec<CachedIssuer>,
    validated_at_unix_seconds: u64,
    algorithms: &SignatureAlgorithmRegistry,
) -> Result<PreparedCacheRecord, OidcError> {
    if validated_at_unix_seconds == 0 || !(1..=MAXIMUM_ISSUERS).contains(&material.len()) {
        return Err(cache("OIDC cache candidate boundary is invalid"));
    }
    let mut issuers = BTreeMap::new();
    let mut total_remote_bytes = 0_usize;
    for issuer in material {
        total_remote_bytes = total_remote_bytes
            .checked_add(issuer.discovery.len())
            .and_then(|total| total.checked_add(issuer.jwks.len()))
            .ok_or_else(|| cache("OIDC cache candidate byte count overflow"))?;
        if total_remote_bytes > MAXIMUM_TOTAL_REMOTE_BYTES
            || issuers.insert(issuer.issuer.clone(), issuer).is_some()
        {
            return Err(cache("OIDC cache candidate is duplicated or too large"));
        }
    }
    let preliminary =
        validate_material(config, issuers.values(), config.policy_epoch(), algorithms)?;
    let (sequence, previous_seal, policy_generation) = match previous {
        None => (1, [0; 32], config.policy_epoch()),
        Some(previous) => {
            if validated_at_unix_seconds < previous.validated_at_unix_seconds {
                return Err(cache("OIDC cache validation clock moved backwards"));
            }
            if config.policy_epoch() < previous.policy_epoch {
                return Err(cache("OIDC policy epoch moved backwards"));
            }
            let policy_changed = config.semantic_digest() != &previous.policy_digest;
            if policy_changed && config.policy_epoch() == previous.policy_epoch {
                return Err(cache("OIDC policy changed without increasing its epoch"));
            }
            let sequence = previous
                .sequence
                .checked_add(1)
                .ok_or_else(|| cache("OIDC cache sequence is exhausted"))?;
            let generation = if policy_changed {
                previous
                    .policy_generation
                    .checked_add(1)
                    .map(|next| next.max(config.policy_epoch()))
            } else if preliminary.semantic_digest() != &previous.semantic_digest {
                previous.policy_generation.checked_add(1)
            } else {
                Some(previous.policy_generation)
            }
            .ok_or_else(|| cache("OIDC policy generation is exhausted"))?;
            (sequence, previous.seal, generation)
        }
    };
    let trust = if policy_generation == config.policy_epoch() {
        preliminary
    } else {
        validate_material(config, issuers.values(), policy_generation, algorithms)?
    };
    let mut record = CacheRecord {
        sequence,
        previous_seal,
        policy_epoch: config.policy_epoch(),
        policy_digest: *config.semantic_digest(),
        semantic_digest: *trust.semantic_digest(),
        policy_generation,
        validated_at_unix_seconds,
        issuers,
        seal: [0; 32],
    };
    record.seal = record.compute_seal()?;
    if record.encoded()?.len() > MAXIMUM_CACHE_BYTES {
        return Err(cache("OIDC cache candidate exceeds its encoded boundary"));
    }
    Ok(PreparedCacheRecord { record, trust })
}

fn validate_material<'a>(
    config: &OidcConfig,
    material: impl ExactSizeIterator<Item = &'a CachedIssuer>,
    generation: u64,
    algorithms: &SignatureAlgorithmRegistry,
) -> Result<ComposedTrust, OidcError> {
    if material.len() != config.issuers().len() {
        return Err(cache("OIDC cached issuer set does not match policy"));
    }
    let mut jwks = BTreeMap::new();
    for cached in material {
        let policy = config
            .issuer(cached.issuer())
            .ok_or_else(|| cache("OIDC cache contains an unknown issuer"))?;
        validate_discovery(cached.discovery(), policy)?;
        if jwks
            .insert(cached.issuer().to_owned(), cached.jwks().to_vec())
            .is_some()
        {
            return Err(cache("OIDC cache contains a duplicate issuer"));
        }
    }
    compose_trust(config, &jwks, generation, algorithms)
}

pub struct CacheStore {
    root: PathBuf,
    current: Option<CacheRecord>,
    _lock: OwnedFileLock,
}

/// Deterministic publication seams used by crash-recovery integration tests.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CachePublishPoint {
    StagingCreated,
    StagingWritten,
    StagingSynchronized,
    ReadbackVerified,
    SlotReplaced,
    DirectorySynchronized,
}

impl fmt::Debug for CacheStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CacheStore")
            .field("root", &"[REDACTED]")
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

impl CacheStore {
    pub fn open_or_create(root: &Path) -> Result<Self, OidcError> {
        require_absolute(root)?;
        create_or_validate_directory(root)?;
        let lock = open_lock(root)?;
        clean_staging(root)?;
        let slots = scan_slots(root)?;
        let current = select_slots(slots)?;
        Ok(Self {
            root: root.to_owned(),
            current,
            _lock: lock,
        })
    }

    #[must_use]
    pub const fn current(&self) -> Option<&CacheRecord> {
        self.current.as_ref()
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn publish(&mut self, candidate: &CacheRecord) -> Result<(), OidcError> {
        self.publish_with_hook(candidate, |_| Ok(()))
    }

    /// Publishes through the production path while exposing deterministic
    /// post-operation fault points. It is not an alternative persistence API.
    #[doc(hidden)]
    pub fn publish_with_hook<F>(
        &mut self,
        candidate: &CacheRecord,
        mut hook: F,
    ) -> Result<(), OidcError>
    where
        F: FnMut(CachePublishPoint) -> Result<(), OidcError>,
    {
        match self.current.as_ref() {
            None if candidate.sequence != 1 || candidate.previous_seal != [0; 32] => {
                return Err(cache("initial OIDC cache record is not sequence one"));
            }
            Some(current)
                if current.sequence.checked_add(1) != Some(candidate.sequence)
                    || candidate.previous_seal != current.seal =>
            {
                return Err(cache("OIDC cache publication is not a direct successor"));
            }
            None | Some(_) => {}
        }
        if candidate.compute_seal()? != candidate.seal {
            return Err(cache("OIDC cache candidate seal is invalid"));
        }
        let encoded = candidate.encoded()?;
        let staging = self.root.join(STAGING_FILE);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staging)
            .map_err(|_| cache("OIDC cache staging file could not be created"))?;
        hook(CachePublishPoint::StagingCreated)?;
        file.write_all(&encoded)
            .map_err(|_| cache("OIDC cache staging file could not be written"))?;
        hook(CachePublishPoint::StagingWritten)?;
        file.sync_all()
            .map_err(|_| cache("OIDC cache staging file could not be synchronized"))?;
        hook(CachePublishPoint::StagingSynchronized)?;
        drop(file);
        let readback = read_record(&staging)?;
        if &readback != candidate {
            return Err(cache("OIDC cache staging readback differs"));
        }
        hook(CachePublishPoint::ReadbackVerified)?;
        let target = self
            .root
            .join(SLOT_FILES[(candidate.sequence % 2) as usize]);
        fs::rename(&staging, &target)
            .map_err(|_| cache("OIDC cache slot could not be atomically replaced"))?;
        hook(CachePublishPoint::SlotReplaced)?;
        sync_directory(&self.root)?;
        hook(CachePublishPoint::DirectorySynchronized)?;
        self.current = Some(candidate.clone());
        Ok(())
    }
}

fn create_or_validate_directory(root: &Path) -> Result<(), OidcError> {
    match fs::symlink_metadata(root) {
        Ok(metadata) => validate_directory(&metadata),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let parent = root
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .ok_or_else(|| cache("OIDC cache directory has no parent"))?;
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            match builder.create(root) {
                Ok(()) => {
                    sync_directory(root)?;
                    sync_directory(parent)
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                    let metadata = fs::symlink_metadata(root)
                        .map_err(|_| cache("OIDC cache directory could not be inspected"))?;
                    validate_directory(&metadata)
                }
                Err(_) => Err(cache("OIDC cache directory could not be created")),
            }
        }
        Err(_) => Err(cache("OIDC cache directory could not be inspected")),
    }
}

fn validate_directory(metadata: &fs::Metadata) -> Result<(), OidcError> {
    if metadata.file_type().is_symlink() || !metadata.is_dir() || metadata.mode() & 0o777 != 0o700 {
        return Err(cache("OIDC cache directory must be a real 0700 directory"));
    }
    Ok(())
}

fn open_lock(root: &Path) -> Result<OwnedFileLock, OidcError> {
    let path = root.join(LOCK_FILE);
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(file) => {
            file.sync_all()
                .map_err(|_| cache("OIDC cache lock file could not be synchronized"))?;
            sync_directory(root)?;
            file
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            let named = fs::symlink_metadata(&path)
                .map_err(|_| cache("OIDC cache lock file could not be inspected"))?;
            validate_private_file(&named, 0)?;
            let descriptor = rustix::fs::openat(
                rustix::fs::CWD,
                &path,
                rustix::fs::OFlags::RDWR
                    | rustix::fs::OFlags::CLOEXEC
                    | rustix::fs::OFlags::NOFOLLOW,
                rustix::fs::Mode::empty(),
            )
            .map_err(|_| cache("OIDC cache lock file could not be opened safely"))?;
            let file = File::from(descriptor);
            let opened = file
                .metadata()
                .map_err(|_| cache("OIDC cache lock identity could not be inspected"))?;
            validate_private_file(&opened, 0)?;
            if named.dev() != opened.dev() || named.ino() != opened.ino() {
                return Err(cache("OIDC cache lock identity changed during open"));
            }
            file
        }
        Err(_) => return Err(cache("OIDC cache lock file could not be created")),
    };
    OwnedFileLock::try_acquire(file, FileLockMode::Exclusive)
        .map_err(|_| cache("OIDC cache directory is already owned"))
}

fn clean_staging(root: &Path) -> Result<(), OidcError> {
    let path = root.join(STAGING_FILE);
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            validate_private_file(&metadata, MAXIMUM_CACHE_BYTES as u64)?;
            fs::remove_file(&path)
                .map_err(|_| cache("stale OIDC cache staging file could not be removed"))?;
            sync_directory(root)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => Err(cache("OIDC cache staging file could not be inspected")),
    }
}

fn scan_slots(root: &Path) -> Result<[Option<CacheRecord>; 2], OidcError> {
    let mut slots = [None, None];
    for entry in fs::read_dir(root).map_err(|_| cache("OIDC cache directory could not be read"))? {
        let entry = entry.map_err(|_| cache("OIDC cache entry could not be read"))?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| cache("OIDC cache filename is not UTF-8"))?;
        if name == LOCK_FILE {
            continue;
        }
        let Some(slot) = SLOT_FILES.iter().position(|expected| *expected == name) else {
            return Err(cache("OIDC cache directory contains an unknown entry"));
        };
        if slots[slot].is_some() {
            return Err(cache("OIDC cache slot is duplicated"));
        }
        let record = read_record(&entry.path())?;
        if record.sequence % 2 != slot as u64 {
            return Err(cache("OIDC cache slot parity is invalid"));
        }
        slots[slot] = Some(record);
    }
    Ok(slots)
}

fn select_slots(mut slots: [Option<CacheRecord>; 2]) -> Result<Option<CacheRecord>, OidcError> {
    match (slots[0].take(), slots[1].take()) {
        (None, None) => Ok(None),
        (Some(record), None) | (None, Some(record)) if record.sequence == 1 => Ok(Some(record)),
        (Some(_), None) | (None, Some(_)) => {
            Err(cache("OIDC cache lost one side of its monotonic chain"))
        }
        (Some(first), Some(second)) => {
            let (older, newer) = if first.sequence < second.sequence {
                (first, second)
            } else {
                (second, first)
            };
            if older.sequence.checked_add(1) != Some(newer.sequence)
                || newer.previous_seal != older.seal
            {
                return Err(cache("OIDC cache slot chain is inconsistent"));
            }
            Ok(Some(newer))
        }
    }
}

fn read_record(path: &Path) -> Result<CacheRecord, OidcError> {
    let source = cognivium_private_file::read_private_json_configuration(
        path,
        "OIDC cache slot",
        MAXIMUM_CACHE_BYTES as u64,
    )
    .map_err(|_| cache("OIDC cache slot could not be read safely"))?;
    CacheRecord::decode(source.text.as_bytes())
}

fn decode_issuer(value: &Value) -> Result<CachedIssuer, OidcError> {
    let value = value
        .as_object()
        .ok_or_else(|| cache("OIDC cached issuer must be an object"))?;
    exact(
        value,
        &["discovery", "discovery_etag", "issuer", "jwks", "jwks_etag"],
    )?;
    CachedIssuer::new(
        string(value, "issuer", 512)?.to_owned(),
        bytes(value, "discovery", MAXIMUM_DISCOVERY_BYTES)?,
        bytes(value, "jwks", MAXIMUM_JWKS_BYTES)?,
        optional_string(value, "discovery_etag", MAXIMUM_ETAG_BYTES)?.map(str::to_owned),
        optional_string(value, "jwks_etag", MAXIMUM_ETAG_BYTES)?.map(str::to_owned),
    )
}

fn bytes(value: &Map<String, Value>, name: &str, maximum: usize) -> Result<Vec<u8>, OidcError> {
    let encoded = string(value, name, encoded_maximum(maximum))?;
    if encoded.contains('=') {
        return Err(cache("OIDC cache base64url value is padded"));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| cache("OIDC cache base64url value is invalid"))?;
    if decoded.is_empty() || decoded.len() > maximum || URL_SAFE_NO_PAD.encode(&decoded) != encoded
    {
        return Err(cache("OIDC cache decoded value violates its boundary"));
    }
    Ok(decoded)
}

const fn encoded_maximum(bytes: usize) -> usize {
    bytes.saturating_add(2) / 3 * 4
}

fn digest(value: &Map<String, Value>, name: &str) -> Result<[u8; 32], OidcError> {
    let encoded = string(value, name, 43)?;
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| cache("OIDC cache digest is invalid"))?;
    let digest: [u8; 32] = decoded
        .try_into()
        .map_err(|_| cache("OIDC cache digest length is invalid"))?;
    if encode_digest(&digest) != encoded {
        return Err(cache("OIDC cache digest is not canonical"));
    }
    Ok(digest)
}

fn encode_digest(value: &[u8; 32]) -> String {
    URL_SAFE_NO_PAD.encode(value)
}

fn exact(value: &Map<String, Value>, allowed: &[&str]) -> Result<(), OidcError> {
    if value.len() != allowed.len() || value.keys().any(|name| !allowed.contains(&name.as_str())) {
        return Err(cache("OIDC cache has missing or unknown members"));
    }
    Ok(())
}

fn integer(value: &Map<String, Value>, name: &str) -> Result<u64, OidcError> {
    value
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| cache("OIDC cache integer member is invalid"))
}

fn string<'a>(
    value: &'a Map<String, Value>,
    name: &str,
    maximum: usize,
) -> Result<&'a str, OidcError> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| valid_text(value, maximum))
        .ok_or_else(|| cache("OIDC cache string member is invalid"))
}

fn optional_string<'a>(
    value: &'a Map<String, Value>,
    name: &str,
    maximum: usize,
) -> Result<Option<&'a str>, OidcError> {
    match value.get(name) {
        Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|value| valid_text(value, maximum))
            .map(Some)
            .ok_or_else(|| cache("OIDC cache optional string member is invalid")),
        None => Err(cache("OIDC cache optional string member is missing")),
    }
}

fn valid_text(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

pub(crate) fn valid_etag(value: &str) -> bool {
    if value.is_empty() || value.len() > MAXIMUM_ETAG_BYTES || !value.is_ascii() {
        return false;
    }
    let opaque = value.strip_prefix("W/").unwrap_or(value);
    opaque.len() >= 2
        && opaque.starts_with('"')
        && opaque.ends_with('"')
        && opaque[1..opaque.len() - 1]
            .bytes()
            .all(|byte| byte == 0x21 || (0x23..=0x7e).contains(&byte))
}

fn require_absolute(path: &Path) -> Result<(), OidcError> {
    if !path.is_absolute()
        || path.to_str().is_none()
        || path == Path::new("/")
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        return Err(cache("OIDC cache path must be an absolute UTF-8 directory"));
    }
    Ok(())
}

fn validate_private_file(metadata: &fs::Metadata, maximum_bytes: u64) -> Result<(), OidcError> {
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() > maximum_bytes
        || metadata.mode() & 0o777 != 0o600
    {
        return Err(cache("OIDC cache file shape or permissions are invalid"));
    }
    Ok(())
}

fn sync_directory(path: &Path) -> Result<(), OidcError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| cache("OIDC cache directory could not be synchronized"))
}

#[cfg(test)]
#[path = "cache/tests.rs"]
mod tests;
