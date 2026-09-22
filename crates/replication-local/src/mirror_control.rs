use std::fs::{self, File, TryLockError};
use std::path::{Path, PathBuf};

use cognivium_common::{Digest, Result};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_replication_api::{LineageId, ReplicationBatch, SourceId};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use serde::{Deserialize, Serialize};

use crate::{LocalReplicationConfig, bounded_json, capacity, corrupt, error, io};

const CONTROL_FILE: &str = "MIRROR.json";
const NEXT_FILE: &str = "MIRROR.next";
const INITIAL_FILE: &str = "MIRROR.init";
const LOCK_FILE: &str = "MIRROR-LOCK";
const FORMAT_VERSION: u16 = 1;
const MAX_ORIGIN_BYTES: usize = 2_048;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MirrorState {
    pub origin: String,
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub seed_base_commit_seq: u64,
    pub bootstrap_head: u64,
    pub bootstrap_package_digest: Digest,
    pub mirrored_head: u64,
    pub last_package_digest: Digest,
    pub seed_digest: Option<Digest>,
    pub revision: u64,
}

impl MirrorState {
    #[allow(clippy::too_many_arguments)]
    pub fn bootstrap(
        origin: impl Into<String>,
        lineage_id: LineageId,
        source_id: SourceId,
        term: u64,
        seed_base_commit_seq: u64,
        mirrored_head: u64,
        last_package_digest: Digest,
        seed_digest: Option<Digest>,
    ) -> Result<Self> {
        let state = Self {
            origin: origin.into(),
            lineage_id,
            source_id,
            term,
            seed_base_commit_seq,
            bootstrap_head: mirrored_head,
            bootstrap_package_digest: last_package_digest.clone(),
            mirrored_head,
            last_package_digest,
            seed_digest,
            revision: 1,
        };
        state.validate()?;
        Ok(state)
    }

    pub fn validate(&self) -> Result<()> {
        if self.origin.is_empty()
            || self.origin.len() > MAX_ORIGIN_BYTES
            || !self.origin.is_ascii()
            || self.origin.bytes().any(|value| value.is_ascii_control())
            || self.term == 0
            || self.seed_base_commit_seq > self.bootstrap_head
            || self.bootstrap_head > self.mirrored_head
            || self.revision == 0
        {
            return Err(error(
                "REPLICATION_MIRROR_STATE",
                "replication mirror state fields are invalid",
            ));
        }
        validate_digest(&self.last_package_digest)?;
        validate_digest(&self.bootstrap_package_digest)?;
        if self.mirrored_head == self.bootstrap_head
            && self.last_package_digest != self.bootstrap_package_digest
        {
            return Err(error(
                "REPLICATION_MIRROR_STATE",
                "replication mirror current head differs from its bootstrap anchor",
            ));
        }
        if let Some(seed) = &self.seed_digest {
            validate_digest(seed)?;
            if self.mirrored_head == self.seed_base_commit_seq && seed != &self.last_package_digest
            {
                return Err(error(
                    "REPLICATION_MIRROR_STATE",
                    "replication mirror seed anchor disagrees with its chain root",
                ));
            }
            if self.bootstrap_head == self.seed_base_commit_seq
                && seed != &self.bootstrap_package_digest
            {
                return Err(error(
                    "REPLICATION_MIRROR_STATE",
                    "replication mirror bootstrap differs from its seed anchor",
                ));
            }
        }
        if self.bootstrap_head == self.seed_base_commit_seq
            && self.seed_digest.as_ref() != Some(&self.bootstrap_package_digest)
        {
            return Err(error(
                "REPLICATION_MIRROR_STATE",
                "replication mirror seed digest is absent at its chain root",
            ));
        }
        Ok(())
    }

    pub fn compatible_bootstrap(&self, expected: &Self) -> Result<()> {
        self.validate()?;
        expected.validate()?;
        let same_identity = self.origin == expected.origin
            && self.lineage_id == expected.lineage_id
            && self.source_id == expected.source_id
            && self.term == expected.term
            && self.seed_base_commit_seq == expected.seed_base_commit_seq
            && self.bootstrap_head == expected.bootstrap_head
            && self.bootstrap_package_digest == expected.bootstrap_package_digest;
        let same_anchor = self.mirrored_head >= expected.mirrored_head;
        let compatible_seed = self.seed_digest.is_none()
            || expected.seed_digest.is_none()
            || self.seed_digest == expected.seed_digest;
        if !same_identity || !same_anchor || !compatible_seed {
            return Err(error(
                "REPLICATION_MIRROR_CONFLICT",
                "existing replication mirror differs from the requested bootstrap",
            ));
        }
        Ok(())
    }

    pub fn admit(&self, batch: &ReplicationBatch) -> Result<()> {
        self.validate()?;
        batch.validate()?;
        let expected_first = self.mirrored_head.checked_add(1).ok_or_else(|| {
            error(
                "REPLICATION_MIRROR_CONTINUITY",
                "replication mirror head is exhausted",
            )
        })?;
        if batch.lineage_id != self.lineage_id
            || batch.source_id != self.source_id
            || batch.term != self.term
            || batch.first_commit_seq != expected_first
            || batch.previous_package_digest != self.last_package_digest
            || self
                .seed_digest
                .as_ref()
                .is_some_and(|seed| seed != &batch.seed_digest)
        {
            return Err(error(
                "REPLICATION_MIRROR_CONTINUITY",
                "replication package differs from the durable mirror chain",
            ));
        }
        Ok(())
    }

    pub fn advance(&mut self, batch: &ReplicationBatch) -> Result<()> {
        self.admit(batch)?;
        self.mirrored_head = batch.last_commit_seq;
        self.last_package_digest = batch.package_digest.clone();
        self.seed_digest = Some(batch.seed_digest.clone());
        self.revision = self.revision.checked_add(1).ok_or_else(|| {
            error(
                "REPLICATION_MIRROR_STATE",
                "replication mirror revision overflows",
            )
        })?;
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-mirror-state-v1\0");
        update_string(&mut hasher, &self.origin);
        update_string(&mut hasher, self.lineage_id.as_str());
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        hasher.update(&self.seed_base_commit_seq.to_be_bytes());
        hasher.update(&self.bootstrap_head.to_be_bytes());
        update_digest(&mut hasher, &self.bootstrap_package_digest);
        hasher.update(&self.mirrored_head.to_be_bytes());
        update_digest(&mut hasher, &self.last_package_digest);
        match &self.seed_digest {
            Some(value) => {
                hasher.update(&[1]);
                update_digest(&mut hasher, value);
            }
            None => {
                hasher.update(&[0]);
            }
        }
        hasher.update(&self.revision.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MirrorEnvelope {
    format_version: u16,
    state: MirrorState,
    state_digest: Digest,
}

#[derive(Debug)]
pub struct LocalMirrorControl {
    root: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    state: MirrorState,
    _lock: OwnedFileLock,
}

impl LocalMirrorControl {
    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        let lock = acquire_lock(&root, &governor, context)?;
        remove_temporary(&root, &governor, context)?;
        if !io::path_exists(&root.join(CONTROL_FILE), &governor, context)? {
            return Err(error(
                "REPLICATION_MIRROR_NOT_INITIALIZED",
                "replication mirror control is absent",
            ));
        }
        let state = load(&root, &governor, context, config)?;
        Ok(Self {
            root,
            governor,
            context,
            config,
            state,
            _lock: lock,
        })
    }

    pub fn open_or_initialize(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        bootstrap: MirrorState,
    ) -> Result<Self> {
        bootstrap.validate()?;
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        let lock = acquire_lock(&root, &governor, context)?;
        remove_temporary(&root, &governor, context)?;
        let state = if io::path_exists(&root.join(CONTROL_FILE), &governor, context)? {
            let state = load(&root, &governor, context, config)?;
            state.compatible_bootstrap(&bootstrap)?;
            state
        } else {
            publish_initial(&root, &governor, context, config, &bootstrap)?;
            bootstrap
        };
        Ok(Self {
            root,
            governor,
            context,
            config,
            state,
            _lock: lock,
        })
    }

    pub fn state(&self) -> &MirrorState {
        &self.state
    }

    pub fn record_published(&mut self, batch: &ReplicationBatch) -> Result<()> {
        let mut next_state = self.state.clone();
        next_state.advance(batch)?;
        publish_replace(
            &self.root,
            &self.governor,
            self.context,
            self.config,
            &next_state,
        )?;
        self.state = next_state;
        Ok(())
    }
}

fn acquire_lock(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<OwnedFileLock> {
    let path = root.join(LOCK_FILE);
    reject_non_regular_if_present(&path)?;
    let file = io::open_lock_file(&path, governor, context)?;
    let lock = match OwnedFileLock::try_acquire(file, FileLockMode::Exclusive) {
        Ok(lock) => lock,
        Err(TryLockError::WouldBlock) => {
            return Err(error(
                "REPLICATION_MIRROR_BUSY",
                "another replication mirror owns this spool",
            ));
        }
        Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
    };
    validate_identity(&path, lock.as_file())?;
    Ok(lock)
}

fn load(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<MirrorState> {
    let bytes = io::read_bounded(
        &root.join(CONTROL_FILE),
        config.max_control_bytes,
        "mirror control",
        governor,
        context,
    )?;
    let envelope: MirrorEnvelope = serde_json::from_slice(&bytes)
        .map_err(|value| corrupt(format!("replication mirror control is invalid: {value}")))?;
    envelope.state.validate()?;
    if envelope.format_version != FORMAT_VERSION
        || envelope.state_digest != envelope.state.canonical_digest()
    {
        return Err(corrupt(
            "replication mirror control version or digest is invalid",
        ));
    }
    Ok(envelope.state)
}

fn publish_initial(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    state: &MirrorState,
) -> Result<()> {
    let bytes = encode(config, state)?;
    let _capacity = reserve_capacity(root, governor, context, config)?;
    let temporary = root.join(INITIAL_FILE);
    let mut cleanup = PendingFile::new(temporary.clone());
    let mut file = io::create_new_file(&temporary, governor, context)?;
    io::write_bytes(&mut file, &bytes, governor, context)?;
    io::sync_file(&file, governor, context)?;
    drop(file);
    if !io::rename_no_replace(&temporary, &root.join(CONTROL_FILE), governor, context)? {
        return Err(error(
            "REPLICATION_MIRROR_CONFLICT",
            "replication mirror was initialized concurrently",
        ));
    }
    cleanup.installed = true;
    io::sync_directory(root, governor, context)
}

fn publish_replace(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    state: &MirrorState,
) -> Result<()> {
    let bytes = encode(config, state)?;
    let _capacity = reserve_capacity(root, governor, context, config)?;
    remove_temporary(root, governor, context)?;
    let next = root.join(NEXT_FILE);
    let mut cleanup = PendingFile::new(next.clone());
    let mut file = io::create_new_file(&next, governor, context)?;
    io::write_bytes(&mut file, &bytes, governor, context)?;
    io::sync_file(&file, governor, context)?;
    drop(file);
    io::rename_replace(&next, &root.join(CONTROL_FILE), governor, context)?;
    cleanup.installed = true;
    io::sync_directory(root, governor, context)
}

fn encode(config: LocalReplicationConfig, state: &MirrorState) -> Result<Vec<u8>> {
    state.validate()?;
    bounded_json::serialize(
        &MirrorEnvelope {
            format_version: FORMAT_VERSION,
            state: state.clone(),
            state_digest: state.canonical_digest(),
        },
        config.max_control_bytes,
    )
    .map_err(|value| error("REPLICATION_MIRROR_WRITE", value.to_string()))
}

fn reserve_capacity(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<DeviceCapacityPermit> {
    let filesystem = metadata_result_operation(governor, context, || filesystem_capacity(root))?;
    let requested = capacity::file_publication_upper_bound(
        config.max_control_bytes,
        filesystem.allocation_unit_bytes,
    )?;
    governor.reserve_capacity(
        filesystem.available_bytes,
        requested,
        config.capacity_emergency_reserve_bytes,
    )
}

fn remove_temporary(root: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<()> {
    for name in [NEXT_FILE, INITIAL_FILE] {
        let path = root.join(name);
        if io::path_exists(&path, governor, context)? {
            reject_non_regular_if_present(&path)?;
            io::remove_file(&path, governor, context)?;
            io::sync_directory(root, governor, context)?;
        }
    }
    Ok(())
}

fn reject_non_regular_if_present(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.file_type().is_file() || metadata.file_type().is_symlink() => {
            Err(corrupt(
                "replication mirror control member is not a real regular file",
            ))
        }
        Ok(_) => Ok(()),
        Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(value) => Err(crate::io_error(value)),
    }
}

#[cfg(unix)]
fn validate_identity(path: &Path, file: &File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let handle = file.metadata().map_err(crate::io_error)?;
    let named = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !named.file_type().is_file()
        || named.file_type().is_symlink()
        || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
    {
        return Err(corrupt(
            "replication mirror lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_identity(path: &Path, _file: &File) -> Result<()> {
    reject_non_regular_if_present(path)
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|value| value.is_ascii_hexdigit() && !value.is_ascii_uppercase())
    {
        Err(error(
            "REPLICATION_MIRROR_STATE",
            "replication mirror digest is invalid",
        ))
    } else {
        Ok(())
    }
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_string(hasher, &digest.algorithm);
    update_string(hasher, &digest.value);
}

#[derive(Debug)]
struct PendingFile {
    path: PathBuf,
    installed: bool,
}

impl PendingFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            installed: false,
        }
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        if !self.installed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use cognivium_replication_api::REPLICATION_FORMAT_VERSION;
    use cognivium_resource_governor::IoGovernorConfig;

    use super::*;
    use crate::{LocalPackageStore, ReplicationRecord, encode_raw_page};

    fn config() -> LocalReplicationConfig {
        LocalReplicationConfig {
            capacity_emergency_reserve_bytes: 0,
            ..LocalReplicationConfig::default()
        }
    }

    fn bootstrap() -> MirrorState {
        MirrorState::bootstrap(
            "https://source.example/",
            LineageId::parse("lineage-a").unwrap(),
            SourceId::parse("source-a").unwrap(),
            7,
            10,
            10,
            Digest::blake3(b"seed"),
            Some(Digest::blake3(b"seed")),
        )
        .unwrap()
    }

    fn batch(previous: Digest) -> ReplicationBatch {
        let encoded = encode_raw_page(&[ReplicationRecord {
            commit_seq: 11,
            payload: b"mirror-page".to_vec(),
        }])
        .unwrap();
        let page = encoded.descriptor(0, 0).unwrap();
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: LineageId::parse("lineage-a").unwrap(),
            source_id: SourceId::parse("source-a").unwrap(),
            term: 7,
            seed_digest: Digest::blake3(b"seed"),
            first_commit_seq: 11,
            last_commit_seq: 11,
            record_count: 1,
            previous_package_digest: previous,
            payload_bytes: encoded.bytes.len() as u64,
            payload_digest: Digest::blake3(&encoded.bytes),
            pages: vec![page],
            package_digest: Digest::blake3(b"pending"),
        };
        batch.package_digest = batch.canonical_digest();
        batch
    }

    #[test]
    fn mirror_state_fences_identity_chain_and_seed() {
        let mut state = bootstrap();
        let accepted = batch(state.last_package_digest.clone());
        state.advance(&accepted).unwrap();
        assert_eq!(state.mirrored_head, 11);
        assert_eq!(state.revision, 2);

        let mut wrong_source = accepted.clone();
        wrong_source.source_id = SourceId::parse("other-source").unwrap();
        wrong_source.package_digest = wrong_source.canonical_digest();
        assert_eq!(
            state.admit(&wrong_source).unwrap_err().code,
            "REPLICATION_MIRROR_CONTINUITY"
        );

        let mut wrong_seed = batch(state.last_package_digest.clone());
        wrong_seed.first_commit_seq = 12;
        wrong_seed.last_commit_seq = 12;
        wrong_seed.pages[0].first_commit_seq = 12;
        wrong_seed.pages[0].last_commit_seq = 12;
        wrong_seed.seed_digest = Digest::blake3(b"other-seed");
        wrong_seed.package_digest = wrong_seed.canonical_digest();
        assert_eq!(
            state.admit(&wrong_seed).unwrap_err().code,
            "REPLICATION_MIRROR_CONTINUITY"
        );
    }

    #[test]
    fn mirror_control_is_durable_monotonic_and_exclusive() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let _store = LocalPackageStore::open(root.path(), governor.clone(), config()).unwrap();
        let initial = bootstrap();
        let mut control = LocalMirrorControl::open_or_initialize(
            root.path(),
            governor.clone(),
            config(),
            initial.clone(),
        )
        .unwrap();
        assert_eq!(
            LocalMirrorControl::open_or_initialize(
                root.path(),
                governor.clone(),
                config(),
                initial.clone(),
            )
            .unwrap_err()
            .code,
            "REPLICATION_MIRROR_BUSY"
        );
        let next = batch(initial.last_package_digest.clone());
        control.record_published(&next).unwrap();
        drop(control);

        let reopened =
            LocalMirrorControl::open_or_initialize(root.path(), governor, config(), initial)
                .unwrap();
        assert_eq!(reopened.state().mirrored_head, 11);
        assert_eq!(reopened.state().last_package_digest, next.package_digest);
    }

    #[test]
    fn mirror_control_digest_tampering_fails_closed() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let _store = LocalPackageStore::open(root.path(), governor.clone(), config()).unwrap();
        let initial = bootstrap();
        let control = LocalMirrorControl::open_or_initialize(
            root.path(),
            governor.clone(),
            config(),
            initial.clone(),
        )
        .unwrap();
        drop(control);
        let path = root.path().join(CONTROL_FILE);
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        document["state"]["revision"] = serde_json::json!(9);
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
        assert!(
            LocalMirrorControl::open_or_initialize(root.path(), governor, config(), initial,)
                .is_err()
        );
    }
}
