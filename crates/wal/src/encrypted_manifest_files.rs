//! WAL v4 manifest file publication and strict recovery. The caller owns a
//! checked encrypted root and an exclusive root lock for this object's lifetime.
use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use cognivium_common::{
    Deadline, Result,
    publication::{PublicationPhase, RecoveryFence, RecoveryStatus},
};
use cognivium_envelope_crypto::{KeyProvider, MAX_HEADER_BYTES, ObjectIdentity, ObjectKind};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{
    WalConfig, WalRecoveryMemory, WalRetentionAnchor,
    deadline_io::WalIo,
    encrypted_io::{header_slice, read_exact_file, read_header},
    encrypted_manifest::{
        EncryptedManifest, SegmentIdentity, SettlementCheckpoint, UnresolvedCommitRange,
    },
    encrypted_manifest_head::{self, ManifestHead},
    encrypted_manifest_stream,
    encrypted_root_policy::TrustedEncryptedRoot as TrustedManifestRoot,
    faults::{FaultPoint, Hooks},
    model::{corrupt, io_error, limit},
    namespace::{self, WalNamespaceCounters},
    publication_error::{PublicationStage as Stage, at},
};

const HEAD_NAME: &str = "MANIFEST.head";
const SLOT_NAMES: [&str; 2] = ["MANIFEST-0.enc", "MANIFEST-1.enc"];
const FILE_METADATA_ALLOWANCE: u64 = 64 * 1024;

mod prepared;
pub(crate) use prepared::PreparedManifestPublication;
mod authenticated_parent;
pub(crate) use authenticated_parent::AuthenticatedManifestParent;
mod read_control;
mod resident_control;
pub(crate) use read_control::VerifiedControlModel;
pub(crate) use resident_control::ResidentControlVersion;
#[cfg(test)]
pub(crate) use resident_control::resident_control_charge_bytes;
use resident_control::{ControlFile, ControlVersionData, current_identity_digest};

/// Minted only after the authenticated manifest pointer has been durably
/// replaced. The segment writer checks it before accepting an append.
pub(crate) struct ManifestPublicationReceipt {
    database_id: [u8; 16],
    security_domain: [u8; 16],
    generation: u64,
    current: SegmentIdentity,
    durable_head: u64,
    control: Arc<ResidentControlVersion>,
}

impl std::fmt::Debug for ManifestPublicationReceipt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManifestPublicationReceipt")
            .field("generation", &self.generation)
            .field("durable_head", &self.durable_head)
            .finish_non_exhaustive()
    }
}

impl ManifestPublicationReceipt {
    pub(crate) fn control_version(
        &self,
        database: [u8; 16],
        domain: [u8; 16],
        current: &SegmentIdentity,
    ) -> Result<Arc<ResidentControlVersion>> {
        if !self.expects_current(database, domain, current)
            || !self.control.matches_current(database, domain, current)
        {
            return Err(corrupt("encrypted WAL Control receipt owner differs"));
        }
        Ok(Arc::clone(&self.control))
    }
    pub(crate) fn expects_current(
        &self,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        current: &SegmentIdentity,
    ) -> bool {
        self.database_id == database_id
            && self.security_domain == security_domain
            && self.generation == current.generation
            && self.current == *current
            && self.durable_head.checked_add(1) == Some(current.first_commit_seq)
    }
}

/// Private until the v4 root and segment owners can supply the trusted inputs.
/// A failed publication fences this instance; reopen through the checked root.
pub(crate) struct EncryptedManifestFiles<'a> {
    directory: PathBuf,
    config: &'a WalConfig,
    governor: &'a DeviceIoGovernor,
    memory: &'a WalRecoveryMemory,
    provider: &'a dyn KeyProvider,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    key_id: &'a str,
    historical_key_ids: &'a [&'a str],
    namespace: WalNamespaceCounters,
    fence: RecoveryFence,
    head: Option<ManifestHead>,
    published_model_digest: Option<[u8; 32]>,
    published_unresolved_count: usize,
    published_unresolved_digest: Option<[u8; 32]>,
    published_settlement: Option<SettlementCheckpoint>,
    published_anchor: Option<crate::WalRetentionAnchor>,
    published_anchor_generation: Option<u64>,
    deadline: Option<Deadline>,
    authenticated_head: Option<authenticated_parent::HeadCiphertextBinding>,
    _authenticated_parent_owner: Option<cognivium_common::MemoryReservation>,
}

impl<'a> EncryptedManifestFiles<'a> {
    fn new(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
    ) -> Result<Self> {
        Self::new_with_deadline(directory, config, governor, memory, provider, root, None)
    }

    pub(crate) fn new_with_deadline(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        config.validate()?;
        memory.validate_limit(config.recovery_memory_hard_bytes)?;
        root.validate()?;
        let namespace = WalNamespaceCounters::default();
        let io = WalIo::with_optional_deadline(governor, IoContext::commit_recovery(), deadline);
        namespace::ensure_directory_io(directory, io, &namespace)?;
        namespace::count_regular_entries_io(
            directory,
            config.max_directory_entries,
            io,
            &namespace,
        )?;
        if namespace::path_exists_io(&directory.join("MANIFEST.json"), io, &namespace)? {
            return Err(corrupt(
                "encrypted and plaintext WAL manifests cannot coexist",
            ));
        }
        Ok(Self {
            directory: directory.to_owned(),
            config,
            governor,
            memory,
            provider,
            database_id: root.database_id,
            security_domain: root.security_domain,
            key_id: root.key_id,
            historical_key_ids: root.historical_key_ids,
            namespace,
            fence: RecoveryFence::default(),
            head: None,
            published_model_digest: None,
            published_unresolved_count: 0,
            published_unresolved_digest: None,
            published_settlement: None,
            published_anchor: None,
            published_anchor_generation: None,
            deadline,
            authenticated_head: None,
            _authenticated_parent_owner: None,
        })
    }

    /// Initialization is permitted only after a separately validated empty v4
    /// root. Refuse old/plaintext manifests and pre-existing v4 state.
    pub(crate) fn initialize(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
    ) -> Result<Self> {
        let owner = Self::new(directory, config, governor, memory, provider, root)?;
        if namespace::count_regular_entries(
            &owner.directory,
            config.max_directory_entries,
            governor,
            IoContext::commit_recovery(),
            &owner.namespace,
        )? != 0
        {
            return Err(corrupt(
                "encrypted WAL manifest initialization is not empty",
            ));
        }
        Ok(owner)
    }

    /// Never guesses the other slot when the pointer or chosen slot is bad.
    pub(crate) fn reopen(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
    ) -> Result<(Self, EncryptedManifest)> {
        Self::reopen_with_deadline(directory, config, governor, memory, provider, root, None)
    }

    pub(crate) fn reopen_until(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
        deadline: Deadline,
    ) -> Result<(Self, EncryptedManifest)> {
        Self::reopen_with_deadline(
            directory,
            config,
            governor,
            memory,
            provider,
            root,
            Some(deadline),
        )
    }

    pub(crate) fn reopen_with_deadline(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
        deadline: Option<Deadline>,
    ) -> Result<(Self, EncryptedManifest)> {
        let mut owner = Self::new_with_deadline(
            directory, config, governor, memory, provider, root, deadline,
        )?;
        let (head, authenticated_head) = owner.read_head()?;
        let manifest = owner.read_manifest(&head)?;
        let _encode_memory = memory.reserve_adapter_decode(config.max_manifest_bytes)?;
        let canonical =
            manifest.encode_plaintext(config, root.database_id, root.security_domain)?;
        owner.published_model_digest = Some(*blake3::hash(&canonical).as_bytes());
        owner.published_unresolved_count = manifest.unresolved_commits.len();
        owner.published_unresolved_digest = Some(unresolved_digest(&manifest.unresolved_commits));
        owner.published_settlement = manifest.settlement.clone();
        owner.published_anchor = manifest.retention_anchor.clone();
        owner.published_anchor_generation = manifest.retention_generation;
        owner.head = Some(head);
        owner.authenticated_head = Some(authenticated_head);
        Ok((owner, manifest))
    }

    pub(super) fn io(&self, context: IoContext) -> WalIo<'_> {
        WalIo::with_optional_deadline(self.governor, context, self.deadline)
    }

    pub(crate) fn selected_slot_path(&self) -> Result<PathBuf> {
        let slot = self
            .head
            .as_ref()
            .and_then(|head| SLOT_NAMES.get(usize::from(head.slot)))
            .ok_or_else(|| corrupt("encrypted WAL selected manifest slot is unavailable"))?;
        Ok(self.directory.join(slot))
    }

    /// Prevent a caller from rotating a model other than this owner's last
    /// authenticated and published manifest, even if its generation matches.
    pub(crate) fn confirms_published(
        &self,
        directory: &Path,
        manifest: &EncryptedManifest,
    ) -> Result<bool> {
        let Some(expected) = self.published_model_digest else {
            return Ok(false);
        };
        if !self.fence.is_healthy() || self.directory != directory {
            return Ok(false);
        }
        let _encode_memory = self
            .memory
            .reserve_adapter_decode(self.config.max_manifest_bytes)?;
        let canonical =
            manifest.encode_plaintext(self.config, self.database_id, self.security_domain)?;
        Ok(*blake3::hash(&canonical).as_bytes() == expected)
    }

    pub(crate) fn recovery_status(&self) -> RecoveryStatus {
        self.fence.status()
    }

    fn policy(&self) -> TrustedManifestRoot<'a> {
        TrustedManifestRoot {
            database_id: self.database_id,
            security_domain: self.security_domain,
            key_id: self.key_id,
            historical_key_ids: self.historical_key_ids,
        }
    }

    /// Write the inactive complete object before moving the authenticated head.
    /// On every error after publication begins, reopen instead of retrying.
    pub(crate) fn publish(
        &mut self,
        manifest: &EncryptedManifest,
        hooks: &Hooks,
    ) -> Result<ManifestPublicationReceipt> {
        self.publish_with_capacity(manifest, hooks, None)
    }

    pub(crate) fn publish_with_capacity(
        &mut self,
        manifest: &EncryptedManifest,
        hooks: &Hooks,
        capacity: Option<cognivium_resource_governor::DeviceCapacityPermit>,
    ) -> Result<ManifestPublicationReceipt> {
        self.validate_publication_transition(manifest)?;
        let prepared = self.prepare_publication_with_capacity(manifest, capacity)?;
        self.publish_with_prepared(manifest, prepared, hooks)
    }

    pub(crate) fn publish_with_prepared(
        &mut self,
        manifest: &EncryptedManifest,
        mut prepared: PreparedManifestPublication,
        hooks: &Hooks,
    ) -> Result<ManifestPublicationReceipt> {
        self.validate_publication_transition(manifest)
            .map_err(at(Stage::ControlAdmission))?;
        if !prepared.shares_account(self.memory) {
            return Err(corrupt(
                "encrypted WAL prepared Control memory owner differs",
            ));
        }
        let _encode_memory = self
            .memory
            .reserve_adapter_decode(self.config.max_manifest_bytes)
            .map_err(at(Stage::ControlAdmission))?;
        let payload = manifest
            .encode_plaintext(self.config, self.database_id, self.security_domain)
            .map_err(at(Stage::ControlEncode))?;
        let context = IoContext::commit_recovery();
        let io = self.io(context);
        let slot = self.head.as_ref().map_or(0, |head| 1 - head.slot);
        let _capacity = self
            .reserve_publication_capacity(slot, 0, prepared.capacity.take())
            .map_err(at(Stage::ControlAdmission))?;
        if !self
            .validate_prepared_publication(&prepared, manifest)
            .map_err(at(Stage::ControlAdmission))?
        {
            return Err(corrupt("encrypted WAL prepared manifest changed"));
        }
        let (object_id, sealer, head_sealer, control) = prepared.into_parts();
        let current_digest = current_identity_digest(&manifest.current);
        let model_digest = *blake3::hash(&payload).as_bytes();
        let header_digest = *blake3::hash(sealer.header().encoded()).as_bytes();
        let suffix = u128::from_le_bytes(object_id);
        let slot_temp = self
            .directory
            .join(format!(".MANIFEST-{slot}.tmp-{suffix:032x}"));
        let head_temp = self
            .directory
            .join(format!(".MANIFEST.head.tmp-{suffix:032x}"));
        let mut attempt = self.fence.begin_io(PublicationPhase::FileCreate)?;
        let mut slot_file =
            namespace::create_new_file_io(&slot_temp, true, true, io, &self.namespace)
                .map_err(at(Stage::SlotCreate))?;
        attempt.at(PublicationPhase::DataWrite);
        let mut digest_writer = DigestWriter::new(io.writer(&mut slot_file));
        let plan = encrypted_manifest_stream::seal_to(
            sealer,
            &payload,
            self.config.max_manifest_bytes,
            &mut digest_writer,
        )
        .map_err(at(Stage::SlotWrite))?;
        let (file_bytes, file_digest) = digest_writer.finish();
        if file_bytes != plan.encoded_bytes as u64 {
            return Err(corrupt("encrypted WAL manifest write length differs"));
        }
        attempt.at(PublicationPhase::FileSync);
        io.metadata(|| slot_file.sync_all())
            .map_err(at(Stage::SlotSync))?;
        hooks
            .hit(FaultPoint::V4SlotFileSynced)
            .map_err(at(Stage::SlotSync))?;
        let head = ManifestHead {
            slot,
            generation: manifest.generation,
            object_id,
            key_id: self.key_id.to_owned(),
            file_bytes,
            header_digest,
            file_digest,
            durable_head: manifest.durable_head,
        };
        attempt.at(PublicationPhase::PointerReplace);
        namespace::replace_io(
            &slot_temp,
            &self.directory.join(SLOT_NAMES[slot as usize]),
            io,
            &self.namespace,
        )
        .map_err(at(Stage::SlotReplace))?;
        hooks
            .hit(FaultPoint::V4SlotReplaced)
            .map_err(at(Stage::SlotReplace))?;
        // Stage the private head after the inactive-slot rename, so the
        // original directory barrier can cover its creation too. Both file
        // syncs and both directory syncs retain their original order.
        attempt.at(PublicationPhase::FileCreate);
        let mut head_file =
            namespace::create_new_file_io(&head_temp, true, true, io, &self.namespace)
                .map_err(at(Stage::HeadCreate))?;
        attempt.at(PublicationPhase::DataWrite);
        let mut writer = DigestWriter::new(io.writer(&mut head_file));
        let expected_head_bytes = encrypted_manifest_head::seal_head_to(
            head_sealer,
            self.database_id,
            self.security_domain,
            &head,
            self.config.max_manifest_bytes,
            &mut writer,
        )
        .map_err(at(Stage::HeadWrite))?;
        let (head_bytes, head_digest) = writer.finish();
        if head_bytes != expected_head_bytes as u64 {
            return Err(corrupt("encrypted WAL head write length differs"));
        }
        attempt.at(PublicationPhase::DirectorySync);
        namespace::sync_directory_io(&self.directory, io, &self.namespace)
            .map_err(at(Stage::SlotDirectorySync))?;
        hooks
            .hit(FaultPoint::V4SlotDirectorySynced)
            .map_err(at(Stage::SlotDirectorySync))?;
        attempt.at(PublicationPhase::FileSync);
        io.metadata(|| head_file.sync_all())
            .map_err(at(Stage::HeadSync))?;
        hooks
            .hit(FaultPoint::V4HeadFileSynced)
            .map_err(at(Stage::HeadSync))?;
        attempt.at(PublicationPhase::PointerReplace);
        namespace::replace_io(
            &head_temp,
            &self.directory.join(HEAD_NAME),
            io,
            &self.namespace,
        )
        .map_err(at(Stage::HeadReplace))?;
        hooks
            .hit(FaultPoint::V4HeadReplaced)
            .map_err(at(Stage::HeadReplace))?;
        attempt.at(PublicationPhase::DirectorySync);
        namespace::sync_directory_io(&self.directory, io, &self.namespace)
            .map_err(at(Stage::HeadDirectorySync))?;
        hooks
            .hit(FaultPoint::V4HeadDirectorySynced)
            .map_err(at(Stage::HeadDirectorySync))?;
        io.check().map_err(at(Stage::ControlInstall))?;
        attempt.at(PublicationPhase::MemoryInstall);
        hooks
            .hit(FaultPoint::V4BeforeMemoryInstall)
            .map_err(at(Stage::ControlInstall))?;
        io.check().map_err(at(Stage::ControlInstall))?;
        let control = control.complete(ControlVersionData {
            database_id: self.database_id,
            security_domain: self.security_domain,
            key_digest: *blake3::hash(self.key_id.as_bytes()).as_bytes(),
            current_digest,
            generation: head.generation,
            durable_head: head.durable_head,
            slot: head.slot,
            slot_object_id: head.object_id,
            slot_header_digest: head.header_digest,
            model_digest,
            head: ControlFile::new(head_file, head_bytes, head_digest),
            manifest: ControlFile::new(slot_file, file_bytes, file_digest),
        });
        self.head = Some(head);
        self.authenticated_head = None;
        self.published_model_digest = Some(model_digest);
        self.published_unresolved_count = manifest.unresolved_commits.len();
        self.published_unresolved_digest = Some(unresolved_digest(&manifest.unresolved_commits));
        self.published_settlement = manifest.settlement.clone();
        self.published_anchor = manifest.retention_anchor.clone();
        self.published_anchor_generation = manifest.retention_generation;
        WalIo::with_optional_deadline(self.governor, context, self.deadline)
            .check()
            .map_err(at(Stage::ControlInstall))?;
        attempt.complete();
        Ok(ManifestPublicationReceipt {
            database_id: self.database_id,
            security_domain: self.security_domain,
            generation: manifest.generation,
            current: manifest.current.clone(),
            durable_head: manifest.durable_head,
            control,
        })
    }

    fn control_reader(&self) -> read_control::ControlReader<'_> {
        read_control::ControlReader {
            config: self.config,
            governor: self.governor,
            memory: self.memory,
            provider: self.provider,
            root: self.policy(),
            deadline: self.deadline,
        }
    }

    fn read_head(&self) -> Result<(ManifestHead, authenticated_parent::HeadCiphertextBinding)> {
        let opened = namespace::verified_open_io(
            &self.directory.join(HEAD_NAME),
            false,
            self.io(IoContext::commit_recovery()),
            &self.namespace,
        )?;
        self.control_reader()
            .read_head_input(opened.file, opened.bytes, None)
    }

    fn read_manifest(&self, head: &ManifestHead) -> Result<EncryptedManifest> {
        if !self.policy().allows_key(&head.key_id) {
            return Err(corrupt("encrypted WAL manifest key policy differs"));
        }
        let opened = namespace::verified_open_io(
            &self.directory.join(SLOT_NAMES[head.slot as usize]),
            false,
            self.io(IoContext::commit_recovery()),
            &self.namespace,
        )?;
        self.control_reader()
            .read_manifest_input(opened.file, opened.bytes, head, None)
            .map(|verified| verified.manifest)
    }
}

pub(crate) fn same_sequence_refresh(
    previous: &WalRetentionAnchor,
    next: &WalRetentionAnchor,
) -> bool {
    previous.commit_seq == next.commit_seq
        && previous.provider == next.provider
        && previous.artifact_format_version == next.artifact_format_version
        && previous.first_commit_seq == next.first_commit_seq
        && previous.last_commit_seq == next.last_commit_seq
        && previous.record_count == next.record_count
        && previous.artifact_path != next.artifact_path
        && previous.artifact_digest != next.artifact_digest
}

fn unresolved_digest(ranges: &[UnresolvedCommitRange]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cogniviumdb-v4-unresolved-commits-v1");
    for range in ranges {
        hasher.update(&range.segment_id.to_le_bytes());
        hasher.update(&range.first_commit_seq.to_le_bytes());
        hasher.update(&range.last_commit_seq.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

struct DigestWriter<W> {
    writer: W,
    hash: blake3::Hasher,
    bytes: u64,
}

impl<W> DigestWriter<W> {
    fn new(writer: W) -> Self {
        Self {
            writer,
            hash: blake3::Hasher::new(),
            bytes: 0,
        }
    }
    fn finish(self) -> (u64, [u8; 32]) {
        (self.bytes, *self.hash.finalize().as_bytes())
    }
}

impl<W: Write> Write for DigestWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.writer.write(bytes)?;
        self.hash.update(&bytes[..written]);
        self.bytes += written as u64;
        Ok(written)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

struct DigestReader<R> {
    reader: R,
    hash: blake3::Hasher,
}

impl<R> DigestReader<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            hash: blake3::Hasher::new(),
        }
    }
    fn finish(self) -> [u8; 32] {
        *self.hash.finalize().as_bytes()
    }
}

impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let read = self.reader.read(bytes)?;
        self.hash.update(&bytes[..read]);
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[cfg(unix)]
    use std::{
        os::unix::process::ExitStatusExt, panic::AssertUnwindSafe, path::PathBuf, process::Command,
    };

    use cognivium_common::Digest;
    use cognivium_envelope_crypto::{
        GeneratedDataKey, Header, KMS_CONTEXT_BYTES, KeyProviderError,
    };
    #[cfg(unix)]
    use cognivium_testkit::process::{
        ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker,
    };
    use zeroize::Zeroizing;

    use super::*;
    include!("encrypted_manifest_files/resident_control_tests.rs");
    include!("encrypted_manifest_files/staged_head_tests.rs");
    use crate::encrypted_root_policy::MAX_HISTORICAL_KEY_IDS;
    use crate::{FaultAction, IoGovernorConfig};

    const DATABASE: [u8; 16] = [1; 16];
    const DOMAIN: [u8; 16] = [2; 16];
    const KEY: &str = "arn:aws:kms:local:key/test";
    const ROTATED_KEY: &str = "arn:aws:kms:local:key/rotated";
    const OLD_KEYS: &[&str] = &[KEY];

    fn trusted_root() -> TrustedManifestRoot<'static> {
        TrustedManifestRoot {
            database_id: DATABASE,
            security_domain: DOMAIN,
            key_id: KEY,
            historical_key_ids: &[],
        }
    }

    fn rotated_root() -> TrustedManifestRoot<'static> {
        TrustedManifestRoot {
            key_id: ROTATED_KEY,
            historical_key_ids: OLD_KEYS,
            ..trusted_root()
        }
    }

    #[derive(Default)]
    struct FakeProvider {
        generates: AtomicUsize,
        decrypts: AtomicUsize,
    }

    impl KeyProvider for FakeProvider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            self.generates.fetch_add(1, Ordering::SeqCst);
            if !matches!(expected_key_id, KEY | ROTATED_KEY) {
                return Err(KeyProviderError::AccessDenied);
            }
            let mut key = [0; 32];
            getrandom::fill(&mut key).map_err(|_| KeyProviderError::Unavailable)?;
            GeneratedDataKey::new(
                expected_key_id.to_owned(),
                key.to_vec(),
                Zeroizing::new(key),
            )
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped_key: &[u8],
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.decrypts.fetch_add(1, Ordering::SeqCst);
            if !matches!(expected_key_id, KEY | ROTATED_KEY) || wrapped_key.len() != 32 {
                return Err(KeyProviderError::AccessDenied);
            }
            let mut key = [0; 32];
            key.copy_from_slice(wrapped_key);
            Ok(Zeroizing::new(key))
        }
    }

    fn manifest(generation: u64) -> EncryptedManifest {
        manifest_with_current_key(generation, KEY)
    }

    fn manifest_with_current_key(generation: u64, current_key: &str) -> EncryptedManifest {
        let digest = "a".repeat(64);
        serde_json::from_value(serde_json::json!({
            "format_version": 4,
            "generation": generation,
            "database_id": DATABASE,
            "security_domain": DOMAIN,
            "sealed": [],
            "unresolved_commits": [],
            "settlement": null,
            "current": {
                "id": 1,
                "generation": generation,
                "object_id": vec![3_u8; 16],
                "key_id": current_key,
                "first_commit_seq": 1,
                "header_digest": { "algorithm": "blake3", "value": digest },
                "witness_header_digest": { "algorithm": "blake3", "value": "11".repeat(32) },
            },
            "durable_head": 0,
            "retention_anchor": null,
        }))
        .unwrap()
    }

    fn setup() -> (
        tempfile::TempDir,
        WalConfig,
        DeviceIoGovernor,
        WalRecoveryMemory,
        FakeProvider,
    ) {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("wal");
        std::fs::create_dir(&directory).unwrap();
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        (root, config, governor, memory, FakeProvider::default())
    }

    fn initialize<'a>(
        root: &tempfile::TempDir,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a FakeProvider,
    ) -> EncryptedManifestFiles<'a> {
        EncryptedManifestFiles::initialize(
            &root.path().join("wal"),
            config,
            governor,
            memory,
            provider,
            trusted_root(),
        )
        .unwrap()
    }

    fn reopen<'a>(
        root: &tempfile::TempDir,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a FakeProvider,
    ) -> Result<(EncryptedManifestFiles<'a>, EncryptedManifest)> {
        EncryptedManifestFiles::reopen(
            &root.path().join("wal"),
            config,
            governor,
            memory,
            provider,
            trusted_root(),
        )
    }

    #[test]
    fn real_files_publish_and_reopen_two_slots_without_changing_old_slot() {
        let (root, config, governor, memory, provider) = setup();
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        owner.publish(&manifest(1), &Hooks::default()).unwrap();
        let slot_zero = std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap();
        let (mut owner, old) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
        assert_eq!(old.generation, 1);
        owner.publish(&manifest(2), &Hooks::default()).unwrap();
        assert_eq!(
            std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap(),
            slot_zero
        );
        let (_, newest) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
        assert_eq!(newest.generation, 2);
        assert!(root.path().join("wal/MANIFEST-1.enc").is_file());
    }

    #[test]
    fn settlement_publication_keeps_cumulative_proof_monotonic_before_writing() {
        use crate::encrypted_manifest::{Digest32, SealedSegment};

        let (root, config, governor, memory, provider) = setup();
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        let initial = manifest(1);
        owner.publish(&initial, &Hooks::default()).unwrap();

        let mut unresolved = manifest(2);
        unresolved.sealed.push(SealedSegment {
            identity: initial.current.clone(),
            last_commit_seq: 1,
            bytes: 264,
            frame_count: 2,
            digest: Digest32::blake3([1; 32]),
            previous_digest: None,
        });
        unresolved.unresolved_commits.push(UnresolvedCommitRange {
            segment_id: 1,
            first_commit_seq: 1,
            last_commit_seq: 1,
        });
        unresolved.durable_head = 1;
        unresolved.current.id = 2;
        unresolved.current.generation = 2;
        unresolved.current.object_id = [4; 16];
        unresolved.current.first_commit_seq = 2;
        owner.publish(&unresolved, &Hooks::default()).unwrap();

        let first = SettlementCheckpoint {
            covered_range_count: 1,
            covered_head: 1,
            record_count: 1,
            replay_digest: Digest32::blake3([9; 32]),
            predecessor: None,
        };
        let mut settled = unresolved.clone();
        settled.generation = 3;
        settled.current.id = 3;
        settled.current.generation = 3;
        settled.current.object_id = [5; 16];
        settled.settlement = Some(first.clone());
        let mut wrong_first = settled.clone();
        wrong_first.settlement.as_mut().unwrap().predecessor = Some(Digest32::blake3([0; 32]));
        let pointer = root.path().join("wal/MANIFEST.head");
        let before = std::fs::read(&pointer).unwrap();
        assert!(owner.publish(&wrong_first, &Hooks::default()).is_err());
        assert_eq!(std::fs::read(&pointer).unwrap(), before);
        owner.publish(&settled, &Hooks::default()).unwrap();
        let after_first = std::fs::read(&pointer).unwrap();
        let (mut owner, persisted) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
        assert_eq!(persisted.settlement, Some(first.clone()));

        let mut next = settled.clone();
        next.generation = 4;
        next.current.id = 4;
        next.current.generation = 4;
        next.current.object_id = [6; 16];
        let mut removed = next.clone();
        removed.settlement = None;
        assert!(owner.publish(&removed, &Hooks::default()).is_err());
        let mut changed = next.clone();
        changed.settlement.as_mut().unwrap().replay_digest = Digest32::blake3([8; 32]);
        assert!(owner.publish(&changed, &Hooks::default()).is_err());
        assert_eq!(std::fs::read(&pointer).unwrap(), after_first);
        owner.publish(&next, &Hooks::default()).unwrap();

        let mut extended = next.clone();
        extended.generation = 5;
        extended.sealed.push(SealedSegment {
            identity: next.current.clone(),
            last_commit_seq: 2,
            bytes: 264,
            frame_count: 2,
            digest: Digest32::blake3([2; 32]),
            previous_digest: Some(unresolved.sealed[0].digest),
        });
        extended.unresolved_commits.push(UnresolvedCommitRange {
            segment_id: 4,
            first_commit_seq: 2,
            last_commit_seq: 2,
        });
        extended.durable_head = 2;
        extended.current.id = 5;
        extended.current.generation = 5;
        extended.current.object_id = [7; 16];
        extended.current.first_commit_seq = 3;
        extended.settlement = Some(SettlementCheckpoint {
            covered_range_count: 2,
            covered_head: 2,
            record_count: 2,
            replay_digest: Digest32::blake3([10; 32]),
            predecessor: Some(first.identity_digest()),
        });
        let mut wrong_predecessor = extended.clone();
        wrong_predecessor.settlement.as_mut().unwrap().predecessor =
            Some(Digest32::blake3([0; 32]));
        let before_extension = std::fs::read(&pointer).unwrap();
        assert!(
            owner
                .publish(&wrong_predecessor, &Hooks::default())
                .is_err()
        );
        assert_eq!(std::fs::read(&pointer).unwrap(), before_extension);
        owner.publish(&extended, &Hooks::default()).unwrap();
        let (_, reopened) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
        assert_eq!(reopened.settlement, extended.settlement);
    }

    #[test]
    fn retention_publication_preserves_settled_ranges_and_anchor_identity() {
        use crate::encrypted_manifest::{Digest32, SealedSegment};

        let (root, config, governor, memory, provider) = setup();
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        let initial = manifest(1);
        owner.publish(&initial, &Hooks::default()).unwrap();
        let mut settled = manifest(2);
        settled.sealed.push(SealedSegment {
            identity: initial.current,
            last_commit_seq: 1,
            bytes: 264,
            frame_count: 2,
            digest: Digest32::blake3([1; 32]),
            previous_digest: None,
        });
        settled.unresolved_commits.push(UnresolvedCommitRange {
            segment_id: 1,
            first_commit_seq: 1,
            last_commit_seq: 1,
        });
        settled.settlement = Some(SettlementCheckpoint {
            covered_range_count: 1,
            covered_head: 1,
            record_count: 1,
            replay_digest: Digest32::blake3([9; 32]),
            predecessor: None,
        });
        settled.durable_head = 1;
        settled.current.id = 2;
        settled.current.generation = 2;
        settled.current.object_id = [4; 16];
        settled.current.first_commit_seq = 2;
        owner.publish(&settled, &Hooks::default()).unwrap();

        let anchor = crate::WalRetentionAnchor {
            commit_seq: 1,
            provider: "cognivium.recovery-pack.local.v2".into(),
            artifact_path: "recovery-encrypted/PACK-00000000000000000001.cvpack.enc".into(),
            artifact_format_version: 2,
            artifact_bytes: 128,
            artifact_digest: Digest::blake3(b"ciphertext"),
            first_commit_seq: 1,
            last_commit_seq: 1,
            record_count: 1,
            provider_descriptor: serde_json::json!({"binding": "publisher-test"}),
        };
        let (empty_root, empty_config, empty_governor, empty_memory, empty_provider) = setup();
        let mut empty_owner = initialize(
            &empty_root,
            &empty_config,
            &empty_governor,
            &empty_memory,
            &empty_provider,
        );
        let mut fabricated = manifest(1);
        fabricated.retention_anchor = Some(anchor.clone());
        fabricated.retention_generation = Some(1);
        fabricated.durable_head = 1;
        fabricated.current.first_commit_seq = 2;
        assert!(empty_owner.publish(&fabricated, &Hooks::default()).is_err());
        assert!(!empty_root.path().join("wal/MANIFEST.head").exists());
        let mut retained = settled.clone();
        retained.generation = 3;
        retained.sealed.clear();
        retained.current.id = 3;
        retained.current.generation = 3;
        retained.current.object_id = [5; 16];
        retained.retention_anchor = Some(anchor.clone());
        retained.retention_generation = Some(3);
        let pointer = root.path().join("wal/MANIFEST.head");
        let before = std::fs::read(&pointer).unwrap();
        let mut invalid = retained.clone();
        invalid.settlement = None;
        assert!(owner.publish(&invalid, &Hooks::default()).is_err());
        assert_eq!(std::fs::read(&pointer).unwrap(), before);
        owner.publish(&retained, &Hooks::default()).unwrap();
        let after = std::fs::read(&pointer).unwrap();
        let (mut owner, recovered) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
        assert_eq!(recovered.unresolved_commits, settled.unresolved_commits);
        assert_eq!(recovered.retention_anchor, Some(anchor.clone()));

        let mut next = retained;
        next.generation = 4;
        next.current.id = 4;
        next.current.generation = 4;
        next.current.object_id = [6; 16];
        let mut changed = next.clone();
        changed.retention_anchor.as_mut().unwrap().artifact_digest = Digest::blake3(b"replacement");
        assert!(owner.publish(&changed, &Hooks::default()).is_err());
        let mut changed_generation = next.clone();
        changed_generation.retention_generation = Some(4);
        assert!(
            owner
                .publish(&changed_generation, &Hooks::default())
                .is_err()
        );
        let mut removed = next.clone();
        removed.retention_anchor = None;
        assert!(owner.publish(&removed, &Hooks::default()).is_err());
        assert_eq!(std::fs::read(&pointer).unwrap(), after);
        owner.publish(&next, &Hooks::default()).unwrap();

        let mut refreshed = next;
        refreshed.generation = 5;
        refreshed.current.id = 5;
        refreshed.current.generation = 5;
        refreshed.current.object_id = [7; 16];
        let refreshed_anchor = refreshed.retention_anchor.as_mut().unwrap();
        refreshed_anchor.artifact_path =
            "recovery-encrypted/PACK-00000000000000000002.cvpack.enc".into();
        refreshed_anchor.artifact_digest = Digest::blake3(b"replacement-object");
        refreshed.retention_generation = Some(7);
        owner.publish(&refreshed, &Hooks::default()).unwrap();
    }

    #[test]
    fn every_publication_fault_fences_writer_and_reopens_exactly_one_generation() {
        for point in FaultPoint::V4_MANIFEST {
            let (root, config, governor, memory, provider) = setup();
            let mut owner = initialize(&root, &config, &governor, &memory, &provider);
            owner.publish(&manifest(1), &Hooks::default()).unwrap();
            let hooks = Hooks::default();
            hooks.controller.arm(point, 1, FaultAction::Error).unwrap();
            assert_eq!(
                owner.publish(&manifest(2), &hooks).unwrap_err().code,
                "INJECTED_IO_ERROR"
            );
            assert!(owner.recovery_status().recovery_required);
            assert_eq!(
                owner
                    .publish(&manifest(2), &Hooks::default())
                    .unwrap_err()
                    .code,
                "RECOVERY_REQUIRED"
            );
            let (_, reopened) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
            let expected = if matches!(
                point,
                FaultPoint::V4HeadReplaced
                    | FaultPoint::V4HeadDirectorySynced
                    | FaultPoint::V4BeforeMemoryInstall
            ) {
                2
            } else {
                1
            };
            assert_eq!(reopened.generation, expected, "fault at {point:?}");
        }
    }

    #[test]
    fn wrong_key_and_ciphertext_tamper_fail_closed() {
        let (root, config, governor, memory, provider) = setup();
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        owner.publish(&manifest(1), &Hooks::default()).unwrap();
        let before = provider.decrypts.load(Ordering::SeqCst);
        assert!(
            EncryptedManifestFiles::reopen(
                &root.path().join("wal"),
                &config,
                &governor,
                &memory,
                &provider,
                TrustedManifestRoot {
                    key_id: "arn:aws:kms:local:key/wrong",
                    ..trusted_root()
                },
            )
            .is_err()
        );
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before);
        assert!(
            EncryptedManifestFiles::reopen(
                &root.path().join("wal"),
                &config,
                &governor,
                &memory,
                &provider,
                TrustedManifestRoot {
                    database_id: [9; 16],
                    ..trusted_root()
                },
            )
            .is_err()
        );
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before);
        let path = root.path().join("wal/MANIFEST-0.enc");
        let original = std::fs::read(&path).unwrap();
        let mut bytes = original.clone();
        bytes[68] ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        assert!(reopen(&root, &config, &governor, &memory, &provider).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before + 1);
        let mut bytes = original;
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&path, bytes).unwrap();
        assert!(reopen(&root, &config, &governor, &memory, &provider).is_err());
    }

    #[test]
    fn initialization_and_generation_preconditions_reject_without_mutation() {
        let (root, config, governor, memory, provider) = setup();
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        assert!(owner.publish(&manifest(2), &Hooks::default()).is_err());
        assert!(!owner.recovery_status().recovery_required);
        owner.publish(&manifest(1), &Hooks::default()).unwrap();
        assert!(
            EncryptedManifestFiles::initialize(
                &root.path().join("wal"),
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .is_err()
        );
        assert!(owner.publish(&manifest(1), &Hooks::default()).is_err());
        let (_, recovered) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
        assert_eq!(recovered.generation, 1);
        std::fs::write(root.path().join("wal/MANIFEST.json"), []).unwrap();
        assert!(reopen(&root, &config, &governor, &memory, &provider).is_err());
    }

    #[test]
    fn directory_budget_rejects_before_any_new_publication() {
        let (root, mut config, governor, memory, provider) = setup();
        config.max_directory_entries = 4;
        config.max_sealed_segments = 1;
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        owner.publish(&manifest(1), &Hooks::default()).unwrap();
        owner.publish(&manifest(2), &Hooks::default()).unwrap();
        std::fs::write(root.path().join("wal/junk"), []).unwrap();
        let pointer = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
        assert_eq!(
            owner
                .publish(&manifest(3), &Hooks::default())
                .unwrap_err()
                .code,
            "WAL_BACKPRESSURE"
        );
        assert!(!owner.recovery_status().recovery_required);
        assert_eq!(
            std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
            pointer
        );
    }

    #[test]
    fn trusted_historical_key_reopens_then_new_publication_uses_active_key() {
        let (root, config, governor, memory, provider) = setup();
        let mut owner = initialize(&root, &config, &governor, &memory, &provider);
        owner.publish(&manifest(1), &Hooks::default()).unwrap();
        drop(owner);
        let only_new_key = TrustedManifestRoot {
            key_id: ROTATED_KEY,
            ..trusted_root()
        };
        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        assert!(
            EncryptedManifestFiles::reopen(
                &root.path().join("wal"),
                &config,
                &governor,
                &memory,
                &provider,
                only_new_key,
            )
            .is_err()
        );
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

        let (mut rotated, previous) = EncryptedManifestFiles::reopen(
            &root.path().join("wal"),
            &config,
            &governor,
            &memory,
            &provider,
            rotated_root(),
        )
        .unwrap();
        assert_eq!(previous.generation, 1);
        rotated
            .publish(
                &manifest_with_current_key(2, ROTATED_KEY),
                &Hooks::default(),
            )
            .unwrap();
        assert_eq!(rotated.head.as_ref().unwrap().key_id, ROTATED_KEY);
        let pointer = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
        let identity = encrypted_manifest_head::head_identity(DATABASE, DOMAIN).unwrap();
        assert_eq!(
            Header::decode_for(header_slice(&pointer).unwrap(), identity)
                .unwrap()
                .key_id(),
            ROTATED_KEY
        );
        drop(rotated);

        let (_, latest) = EncryptedManifestFiles::reopen(
            &root.path().join("wal"),
            &config,
            &governor,
            &memory,
            &provider,
            only_new_key,
        )
        .unwrap();
        assert_eq!(latest.generation, 2);
        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        assert!(reopen(&root, &config, &governor, &memory, &provider).is_err());
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
    }

    #[test]
    fn historical_key_policy_rejects_duplicates_invalid_ids_and_unbounded_history() {
        let (root, config, governor, memory, provider) = setup();
        for history in [
            &[KEY][..],
            &[ROTATED_KEY, ROTATED_KEY][..],
            &["bad key"][..],
        ] {
            assert!(
                EncryptedManifestFiles::initialize(
                    &root.path().join("wal"),
                    &config,
                    &governor,
                    &memory,
                    &provider,
                    TrustedManifestRoot {
                        historical_key_ids: history,
                        ..trusted_root()
                    },
                )
                .is_err()
            );
        }
        let too_many = vec![ROTATED_KEY; MAX_HISTORICAL_KEY_IDS + 1];
        assert!(
            EncryptedManifestFiles::initialize(
                &root.path().join("wal"),
                &config,
                &governor,
                &memory,
                &provider,
                TrustedManifestRoot {
                    historical_key_ids: &too_many,
                    ..trusted_root()
                },
            )
            .is_err()
        );
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), 0);
    }

    #[cfg(unix)]
    const PROCESS_WORKER: &str = "encrypted_manifest_files::tests::process_publication_worker";

    /// This entrypoint only mutates a fixture when explicitly launched by the
    /// matrix parent. A normal crate test run leaves the namespace untouched.
    #[test]
    #[cfg(unix)]
    fn process_publication_worker() {
        let Some(root) = std::env::var_os("COGNIVIUM_WAL_V4_PROCESS_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let point_index: usize = std::env::var("COGNIVIUM_WAL_V4_PROCESS_POINT")
            .unwrap()
            .parse()
            .unwrap();
        let mode = std::env::var("COGNIVIUM_WAL_V4_PROCESS_MODE").unwrap();
        let point = FaultPoint::V4_MANIFEST[point_index];
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let provider = FakeProvider::default();
        let (mut owner, old) = EncryptedManifestFiles::reopen(
            &root.join("wal"),
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(old.generation, 1);
        let hooks = Hooks::default();
        match mode.as_str() {
            "panic" => hooks.controller.arm(point, 1, FaultAction::Panic).unwrap(),
            "exit" => hooks.controller.arm(point, 1, FaultAction::Exit).unwrap(),
            "pause" => hooks
                .controller
                .arm_pause(point, 1, root.join("v4-pause"), b"paused".to_vec())
                .unwrap(),
            _ => panic!("unknown v4 process fault mode"),
        }
        if mode == "panic" {
            let result =
                std::panic::catch_unwind(AssertUnwindSafe(|| owner.publish(&manifest(2), &hooks)));
            assert!(result.is_err());
            assert!(hooks.controller.was_triggered());
            assert!(owner.recovery_status().recovery_required);
            std::process::exit(87);
        }
        owner.publish(&manifest(2), &hooks).unwrap();
        panic!("v4 process fault did not trigger");
    }

    #[test]
    #[cfg(unix)]
    fn process_publication_fault_matrix() {
        for (point_index, point) in FaultPoint::V4_MANIFEST.iter().enumerate() {
            for mode in ["panic", "exit", "term", "kill"] {
                let (root, config, governor, memory, provider) = setup();
                let mut owner = initialize(&root, &config, &governor, &memory, &provider);
                owner.publish(&manifest(1), &Hooks::default()).unwrap();
                drop(owner);
                let old_slot = std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap();
                let canonical_root = root.path().canonicalize().unwrap();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .arg("--exact")
                    .arg(PROCESS_WORKER)
                    .arg("--test-threads=1")
                    .env("COGNIVIUM_WAL_V4_PROCESS_ROOT", &canonical_root)
                    .env("COGNIVIUM_WAL_V4_PROCESS_POINT", point_index.to_string())
                    .env(
                        "COGNIVIUM_WAL_V4_PROCESS_MODE",
                        if matches!(mode, "term" | "kill") {
                            "pause"
                        } else {
                            mode
                        },
                    );
                let mut child = ChildGuard::start(&mut command).unwrap();
                let status = match mode {
                    "term" | "kill" => {
                        wait_for_pause_marker(&mut child, &canonical_root.join("v4-pause"))
                            .unwrap();
                        let signal = if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        };
                        signal_and_wait(&mut child, signal).unwrap()
                    }
                    _ => child.wait().unwrap(),
                };
                match mode {
                    "panic" => assert_eq!(status.code(), Some(87), "{point:?}/{mode}"),
                    "exit" => assert_eq!(status.code(), Some(86), "{point:?}/{mode}"),
                    "term" => assert_eq!(status.signal(), Some(15), "{point:?}/{mode}"),
                    "kill" => assert_eq!(status.signal(), Some(9), "{point:?}/{mode}"),
                    _ => unreachable!(),
                }
                let (_, recovered) = reopen(&root, &config, &governor, &memory, &provider).unwrap();
                let expected = if matches!(
                    point,
                    FaultPoint::V4HeadReplaced
                        | FaultPoint::V4HeadDirectorySynced
                        | FaultPoint::V4BeforeMemoryInstall
                ) {
                    2
                } else {
                    1
                };
                assert_eq!(recovered.generation, expected, "{point:?}/{mode}");
                assert_eq!(
                    std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap(),
                    old_slot,
                    "{point:?}/{mode} modified the active old slot"
                );
                assert!(!root.path().join("wal/MANIFEST.json").exists());
            }
        }
    }
}
