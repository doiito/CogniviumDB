use std::fs::File;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cognivium_common::{
    Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget, StableError,
};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_replication_api::{PackageSource, ReplicationBatch, ReplicationPage};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::GovernedReader};
use zeroize::Zeroize;

use crate::error::{allocation, corrupt, limit};
use crate::framed_object::{
    FRAMED_OBJECT_MEMORY_HARD_BYTES, FramedObjectBinding, FramedObjectReader,
};
use crate::model::{PhysicalManifestBody, validate_allowed_key_policy};
use crate::store::{
    EncryptedPackageStore, LOCATOR_FILE, PAYLOAD_FILE, PHYSICAL_MANIFEST_FILE, PRIVATE_MEMBERS,
};
use crate::{EncryptedPackageReference, EncryptedReplicationConfig, io};

const RETAINED_MEMORY_MULTIPLIER: u64 = 3;
const METADATA_MEMORY_MULTIPLIER: u64 = 3;
const SOURCE_MEMORY_ENVELOPE_BYTES: u64 = 4096;
const MAX_ALLOWED_KEY_IDS: usize = 17;

type GovernedFileReader = GovernedReader<File>;

#[derive(Clone, Copy)]
enum ReferenceChainAuthority {
    SingleTerm,
    CatalogProven,
}

struct SourceMemoryAdmission {
    budget: SharedMemoryBudget,
    references: MemoryReservation,
}

pub struct EncryptedPackageSource {
    store: EncryptedPackageReadStore,
    references: Vec<EncryptedPackageReference>,
    digest_index: Vec<usize>,
    allowed_key_ids: Vec<String>,
    deadline: Deadline,
    available_after: Option<u64>,
    memory: SharedMemoryBudget,
    _references_memory: MemoryReservation,
    cache: Mutex<Option<CachedPackage>>,
}

#[derive(Clone)]
struct EncryptedPackageReadStore {
    packages: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: EncryptedReplicationConfig,
    provider: Arc<dyn KeyProvider>,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    memory: SharedMemoryBudget,
}

impl EncryptedPackageReadStore {
    fn from_store(store: &EncryptedPackageStore) -> Self {
        Self {
            packages: store.root().join(crate::store::PACKAGES_DIRECTORY),
            governor: store.governor.clone(),
            context: store.context,
            config: store.config,
            provider: store.provider.clone(),
            database_id: store.database_id,
            security_domain: store.security_domain,
            memory: store.memory.clone(),
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "read-only backup verification keeps every trusted capability explicit"
    )]
    fn for_backup(
        root: &Path,
        governor: DeviceIoGovernor,
        config: EncryptedReplicationConfig,
        provider: Arc<dyn KeyProvider>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        memory: SharedMemoryBudget,
    ) -> Self {
        Self {
            packages: root.join(crate::store::PACKAGES_DIRECTORY),
            governor,
            context: IoContext::maintenance(),
            config,
            provider,
            database_id,
            security_domain,
            memory,
        }
    }

    fn package_path(&self, reference: &EncryptedPackageReference) -> PathBuf {
        self.packages.join(reference.directory_name())
    }
}

impl std::fmt::Debug for EncryptedPackageSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedPackageSource")
            .field("references", &self.references.len())
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct CachedPackage {
    reference_index: usize,
    payload: FramedObjectReader<GovernedFileReader>,
    files: AuthenticatedPackageFileBindings,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AuthenticatedPackageFileBindings {
    pub(crate) locator_bytes: u64,
    pub(crate) locator_digest: [u8; 32],
    pub(crate) physical_manifest: FramedObjectBinding,
    pub(crate) payload: FramedObjectBinding,
}

impl EncryptedPackageSource {
    pub(crate) fn new(
        store: EncryptedPackageStore,
        references: Vec<EncryptedPackageReference>,
        allowed_key_ids: Vec<String>,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::new_with_authority(
            EncryptedPackageReadStore::from_store(&store),
            references,
            allowed_key_ids,
            deadline,
            ReferenceChainAuthority::SingleTerm,
            None,
        )
    }

    pub(crate) fn new_from_catalog<'a>(
        store: EncryptedPackageStore,
        references: impl Clone + ExactSizeIterator<Item = &'a EncryptedPackageReference>,
        allowed_key_ids: &[String],
        available_after: u64,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::new_from_borrowed(
            EncryptedPackageReadStore::from_store(&store),
            references,
            allowed_key_ids,
            deadline,
            ReferenceChainAuthority::CatalogProven,
            Some(available_after),
        )
    }

    pub(crate) fn new_from_reference(
        store: EncryptedPackageStore,
        reference: &EncryptedPackageReference,
        allowed_key_ids: &[String],
        deadline: Deadline,
    ) -> Result<Self> {
        Self::new_from_borrowed(
            EncryptedPackageReadStore::from_store(&store),
            std::iter::once(reference),
            allowed_key_ids,
            deadline,
            ReferenceChainAuthority::SingleTerm,
            None,
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "read-only backup verification keeps every trusted capability explicit"
    )]
    pub(crate) fn new_from_backup_reference(
        root: &Path,
        governor: DeviceIoGovernor,
        config: EncryptedReplicationConfig,
        provider: Arc<dyn KeyProvider>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        memory: SharedMemoryBudget,
        reference: &EncryptedPackageReference,
        allowed_key_ids: &[String],
        deadline: Deadline,
    ) -> Result<Self> {
        Self::new_from_borrowed(
            EncryptedPackageReadStore::for_backup(
                root,
                governor,
                config,
                provider,
                database_id,
                security_domain,
                memory,
            ),
            std::iter::once(reference),
            allowed_key_ids,
            deadline,
            ReferenceChainAuthority::SingleTerm,
            None,
        )
    }

    fn new_from_borrowed<'a>(
        store: EncryptedPackageReadStore,
        references: impl Clone + ExactSizeIterator<Item = &'a EncryptedPackageReference>,
        allowed_key_ids: &[String],
        deadline: Deadline,
        authority: ReferenceChainAuthority,
        available_after: Option<u64>,
    ) -> Result<Self> {
        deadline.check()?;
        let reference_count = references.len();
        if reference_count > store.config.max_reference_entries {
            return Err(limit(
                "encrypted replication reference inventory exceeds its entry limit",
            ));
        }
        let retained = cloned_retained_memory_charge(references.clone(), allowed_key_ids)?;
        let total = source_memory_upper_bound(retained, store.config)?;
        let memory = store.memory.reserve(total)?.into_prepaid_budget();
        let references_memory = memory.reserve(retained)?;

        let mut owned_references = Vec::new();
        owned_references
            .try_reserve_exact(reference_count)
            .map_err(|_| allocation("encrypted replication reference allocation failed"))?;
        if owned_references.capacity() > reference_count {
            return Err(allocation(
                "encrypted replication reference allocation exceeded its admission",
            ));
        }
        owned_references.extend(references.cloned());
        if owned_references.len() != reference_count {
            return Err(corrupt(
                "encrypted replication catalog iterator length is inconsistent",
            ));
        }
        let mut owned_allowed_key_ids = Vec::new();
        owned_allowed_key_ids
            .try_reserve_exact(allowed_key_ids.len())
            .map_err(|_| allocation("encrypted replication key policy allocation failed"))?;
        if owned_allowed_key_ids.capacity() > allowed_key_ids.len() {
            return Err(allocation(
                "encrypted replication key policy allocation exceeded its admission",
            ));
        }
        owned_allowed_key_ids.extend(allowed_key_ids.iter().cloned());
        if retained_memory_charge(&owned_references, &owned_allowed_key_ids)? > retained {
            return Err(allocation(
                "encrypted replication cloned inventory exceeded its admission",
            ));
        }
        Self::finish_new(
            store,
            owned_references,
            owned_allowed_key_ids,
            deadline,
            authority,
            available_after,
            SourceMemoryAdmission {
                budget: memory,
                references: references_memory,
            },
        )
    }

    fn new_with_authority(
        store: EncryptedPackageReadStore,
        references: Vec<EncryptedPackageReference>,
        allowed_key_ids: Vec<String>,
        deadline: Deadline,
        authority: ReferenceChainAuthority,
        available_after: Option<u64>,
    ) -> Result<Self> {
        deadline.check()?;
        if references.len() > store.config.max_reference_entries {
            return Err(limit(
                "encrypted replication reference inventory exceeds its entry limit",
            ));
        }
        let retained = retained_memory_charge(&references, &allowed_key_ids)?;
        let total = source_memory_upper_bound(retained, store.config)?;
        let memory = store.memory.reserve(total)?.into_prepaid_budget();
        let references_memory = memory.reserve(retained)?;

        Self::finish_new(
            store,
            references,
            allowed_key_ids,
            deadline,
            authority,
            available_after,
            SourceMemoryAdmission {
                budget: memory,
                references: references_memory,
            },
        )
    }

    fn finish_new(
        store: EncryptedPackageReadStore,
        mut references: Vec<EncryptedPackageReference>,
        allowed_key_ids: Vec<String>,
        deadline: Deadline,
        authority: ReferenceChainAuthority,
        available_after: Option<u64>,
        memory: SourceMemoryAdmission,
    ) -> Result<Self> {
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        fill_allowed_keys(&allowed_key_ids, &mut allowed)?;
        let allowed = &allowed[..allowed_key_ids.len()];
        validate_allowed_key_policy(allowed, store.config)?;
        for reference in &references {
            reference.validate(
                store.database_id,
                store.security_domain,
                allowed,
                store.config,
            )?;
        }
        references.sort_unstable_by(|left, right| {
            left.batch()
                .first_commit_seq
                .cmp(&right.batch().first_commit_seq)
        });
        validate_chain(&references, authority)?;
        let mut digest_index = Vec::new();
        digest_index
            .try_reserve_exact(references.len())
            .map_err(|_| allocation("encrypted replication digest index allocation failed"))?;
        if digest_index.capacity() > references.len() {
            return Err(allocation(
                "encrypted replication digest index exceeded its admission",
            ));
        }
        digest_index.extend(0..references.len());
        digest_index.sort_unstable_by(|left, right| {
            compare_digests(
                &references[*left].batch().package_digest,
                &references[*right].batch().package_digest,
            )
        });
        for pair in digest_index.windows(2) {
            if references[pair[0]].batch().package_digest
                == references[pair[1]].batch().package_digest
            {
                return Err(continuity_error());
            }
        }
        Ok(Self {
            store,
            references,
            digest_index,
            allowed_key_ids,
            deadline,
            available_after,
            memory: memory.budget,
            _references_memory: memory.references,
            cache: Mutex::new(None),
        })
    }

    fn open_package(&self, reference_index: usize) -> Result<CachedPackage> {
        self.deadline.check()?;
        let reference = self
            .references
            .get(reference_index)
            .ok_or_else(|| corrupt("encrypted replication reference index is invalid"))?;
        let directory = self.store.package_path(reference);
        io::require_exact_members(
            &directory,
            PRIVATE_MEMBERS,
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;

        let locator_charge = checked_usize(
            self.store
                .config
                .max_locator_bytes
                .checked_mul(2)
                .ok_or_else(|| limit("encrypted replication locator memory overflows"))?,
            "encrypted replication locator memory exceeds address space",
        )?;
        let _locator_memory = self.memory.reserve(locator_charge)?;
        let mut locator = io::read_bounded_regular(
            &directory.join(LOCATOR_FILE),
            self.store.config.max_locator_bytes,
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        let expected_locator = reference.canonical_bytes(self.store.config)?;
        if locator != expected_locator {
            locator.zeroize();
            return Err(corrupt(
                "encrypted replication locator differs from trusted reference",
            ));
        }
        let locator_bytes = u64::try_from(expected_locator.len())
            .map_err(|_| limit("encrypted replication locator exceeds address space"))?;
        let locator_digest = *blake3::hash(&expected_locator).as_bytes();
        locator.zeroize();
        drop(expected_locator);
        drop(_locator_memory);

        let manifest_charge = metadata_charge(self.store.config.max_physical_manifest_bytes)?;
        let _manifest_memory = self.memory.reserve(manifest_charge)?;
        let manifest_descriptor = reference.physical_manifest();
        let manifest_file = io::open_regular_read(
            &directory.join(PHYSICAL_MANIFEST_FILE),
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        let governed_manifest = GovernedReader::with_deadline(
            manifest_file,
            self.store.governor.clone(),
            self.store.context,
            self.deadline,
        );
        let mut manifest_reader = FramedObjectReader::open(
            governed_manifest,
            self.store.provider.as_ref(),
            manifest_descriptor.key_id(),
            manifest_descriptor.identity(),
            manifest_descriptor.binding(),
            self.store.config.max_physical_manifest_bytes,
            &self.memory,
        )?;
        let manifest_length = checked_usize(
            manifest_reader.len(),
            "encrypted replication manifest exceeds address space",
        )?;
        let mut manifest_bytes = Vec::new();
        manifest_bytes
            .try_reserve_exact(manifest_length)
            .map_err(|_| allocation("encrypted replication manifest allocation failed"))?;
        if manifest_bytes.capacity() > manifest_length {
            return Err(allocation(
                "encrypted replication manifest allocation exceeded its admission",
            ));
        }
        manifest_bytes.resize(manifest_length, 0);
        manifest_reader.read_exact_at(0, &mut manifest_bytes)?;
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        fill_allowed_keys(&self.allowed_key_ids, &mut allowed)?;
        let manifest = PhysicalManifestBody::decode_canonical(
            &manifest_bytes,
            self.store.database_id,
            self.store.security_domain,
            &allowed[..self.allowed_key_ids.len()],
            self.store.config,
        )?;
        if manifest.batch() != reference.batch() {
            manifest_bytes.zeroize();
            return Err(corrupt(
                "encrypted replication manifest differs from trusted reference",
            ));
        }
        let payload_descriptor = manifest.payload().clone();
        reference.require_payload_key(payload_descriptor.key_id())?;
        let payload_binding = payload_descriptor.binding();
        manifest_bytes.zeroize();
        drop(manifest);
        drop(manifest_reader);
        drop(_manifest_memory);

        let payload_file = io::open_regular_read(
            &directory.join(PAYLOAD_FILE),
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        let governed_payload = GovernedReader::with_deadline(
            payload_file,
            self.store.governor.clone(),
            self.store.context,
            self.deadline,
        );
        let payload = FramedObjectReader::open(
            governed_payload,
            self.store.provider.as_ref(),
            payload_descriptor.key_id(),
            payload_descriptor.identity(),
            payload_descriptor.binding(),
            self.store.config.max_payload_bytes,
            &self.memory,
        )?;
        if payload.len() != reference.batch().payload_bytes {
            return Err(corrupt(
                "encrypted replication payload length differs from trusted reference",
            ));
        }
        Ok(CachedPackage {
            reference_index,
            payload,
            files: AuthenticatedPackageFileBindings {
                locator_bytes,
                locator_digest,
                physical_manifest: manifest_descriptor.binding(),
                payload: payload_binding,
            },
        })
    }

    pub(crate) fn authenticate_reference_files(
        &self,
        reference_index: usize,
    ) -> Result<AuthenticatedPackageFileBindings> {
        let package = self.open_package(reference_index)?;
        Ok(package.files)
    }

    pub(crate) fn verify_reference(&self, reference_index: usize) -> Result<()> {
        drop(self.open_package(reference_index)?);
        Ok(())
    }

    fn read_page_inner(&self, package: &Digest, ordinal: u32, output: &mut [u8]) -> Result<usize> {
        self.deadline.check()?;
        let reference_index = self
            .digest_index
            .binary_search_by(|index| {
                compare_digests(&self.references[*index].batch().package_digest, package)
            })
            .map(|position| self.digest_index[position])
            .map_err(|_| package_missing())?;
        let page = self.references[reference_index]
            .batch()
            .pages
            .get(ordinal as usize)
            .filter(|page| page.ordinal == ordinal)
            .ok_or_else(page_missing)?;
        let length = page.encoded_bytes as usize;
        if output.len() < length {
            return Err(buffer_limit());
        }
        let mut cache = self.cache.lock().map_err(|_| recovery_required())?;
        if cache
            .as_ref()
            .is_none_or(|cached| cached.reference_index != reference_index)
        {
            *cache = None;
            *cache = Some(self.open_package(reference_index)?);
        }
        let cached = cache
            .as_mut()
            .ok_or_else(|| corrupt("encrypted replication package cache is unavailable"))?;
        cached
            .payload
            .read_exact_at(page.encoded_offset, &mut output[..length])?;
        Ok(length)
    }
}

impl PackageSource for EncryptedPackageSource {
    fn next_batch(&self, after_commit_seq: u64) -> Result<Option<ReplicationBatch>> {
        self.deadline.check()?;
        if self
            .available_after
            .is_some_and(|available_after| after_commit_seq < available_after)
        {
            return Err(reseed_required());
        }
        let expected = after_commit_seq
            .checked_add(1)
            .ok_or_else(continuity_error)?;
        match self
            .references
            .binary_search_by_key(&expected, |reference| reference.batch().first_commit_seq)
        {
            Ok(index) => Ok(Some(self.references[index].batch().clone())),
            Err(index) if index < self.references.len() => Err(continuity_error()),
            Err(_) => Ok(None),
        }
    }

    fn read_page(&self, package: &Digest, ordinal: u32, output: &mut [u8]) -> Result<usize> {
        let result = self.read_page_inner(package, ordinal, output);
        if result.is_err() {
            output.fill(0);
        }
        result
    }
}

fn fill_allowed_keys<'a>(keys: &'a [String], output: &mut [&'a str; 17]) -> Result<()> {
    if keys.len() > output.len() {
        return Err(corrupt(
            "encrypted replication allowed key policy is invalid",
        ));
    }
    for (slot, key) in output.iter_mut().zip(keys) {
        *slot = key;
    }
    Ok(())
}

fn validate_chain(
    references: &[EncryptedPackageReference],
    authority: ReferenceChainAuthority,
) -> Result<()> {
    for pair in references.windows(2) {
        let previous = pair[0].batch();
        let next = pair[1].batch();
        let expected = previous
            .last_commit_seq
            .checked_add(1)
            .ok_or_else(continuity_error)?;
        if next.first_commit_seq != expected
            || next.lineage_id != previous.lineage_id
            || next.seed_digest != previous.seed_digest
            || next.previous_package_digest != previous.package_digest
            || match authority {
                ReferenceChainAuthority::SingleTerm => {
                    next.source_id != previous.source_id || next.term != previous.term
                }
                ReferenceChainAuthority::CatalogProven => {
                    next.term < previous.term
                        || (next.term == previous.term && next.source_id != previous.source_id)
                }
            }
        {
            return Err(continuity_error());
        }
    }
    Ok(())
}

pub(crate) fn retained_memory_charge(
    references: &Vec<EncryptedPackageReference>,
    allowed_key_ids: &Vec<String>,
) -> Result<usize> {
    let mut bytes = (references.capacity() as u64)
        .checked_mul((size_of::<EncryptedPackageReference>() + size_of::<usize>()) as u64)
        .and_then(|value| {
            value.checked_add(
                (allowed_key_ids.capacity() as u64).checked_mul(size_of::<String>() as u64)?,
            )
        })
        .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    for key in allowed_key_ids {
        bytes = bytes
            .checked_add(key.capacity() as u64)
            .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    }
    for reference in references {
        let batch = reference.batch();
        bytes = bytes
            .checked_add(
                (batch.pages.capacity() as u64)
                    .checked_mul(size_of::<ReplicationPage>() as u64)
                    .ok_or_else(|| limit("encrypted replication retained memory overflows"))?,
            )
            .and_then(|value| value.checked_add(batch.lineage_id.as_str().len() as u64))
            .and_then(|value| value.checked_add(batch.source_id.as_str().len() as u64))
            .and_then(|value| value.checked_add(digest_heap_bytes(&batch.seed_digest)))
            .and_then(|value| value.checked_add(digest_heap_bytes(&batch.previous_package_digest)))
            .and_then(|value| value.checked_add(digest_heap_bytes(&batch.payload_digest)))
            .and_then(|value| value.checked_add(digest_heap_bytes(&batch.package_digest)))
            .and_then(|value| value.checked_add(digest_heap_bytes(reference.reference_digest())))
            .and_then(|value| {
                value.checked_add(reference.physical_manifest().key_id().len() as u64)
            })
            .and_then(|value| value.checked_add(reference.payload_key_id().len() as u64))
            .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    }
    let charged = bytes
        .checked_mul(RETAINED_MEMORY_MULTIPLIER)
        .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    checked_usize(
        charged,
        "encrypted replication retained memory exceeds address space",
    )
}

fn cloned_retained_memory_charge<'a>(
    references: impl ExactSizeIterator<Item = &'a EncryptedPackageReference>,
    allowed_key_ids: &[String],
) -> Result<usize> {
    let mut bytes = (references.len() as u64)
        .checked_mul((size_of::<EncryptedPackageReference>() + size_of::<usize>()) as u64)
        .and_then(|value| {
            value.checked_add(
                (allowed_key_ids.len() as u64).checked_mul(size_of::<String>() as u64)?,
            )
        })
        .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    for key in allowed_key_ids {
        bytes = bytes
            .checked_add(key.len() as u64)
            .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    }
    for reference in references {
        let batch = reference.batch();
        bytes = bytes
            .checked_add(
                (batch.pages.len() as u64)
                    .checked_mul(size_of::<ReplicationPage>() as u64)
                    .ok_or_else(|| limit("encrypted replication retained memory overflows"))?,
            )
            .and_then(|value| value.checked_add(batch.lineage_id.as_str().len() as u64))
            .and_then(|value| value.checked_add(batch.source_id.as_str().len() as u64))
            .and_then(|value| value.checked_add(digest_len_bytes(&batch.seed_digest)))
            .and_then(|value| value.checked_add(digest_len_bytes(&batch.previous_package_digest)))
            .and_then(|value| value.checked_add(digest_len_bytes(&batch.payload_digest)))
            .and_then(|value| value.checked_add(digest_len_bytes(&batch.package_digest)))
            .and_then(|value| value.checked_add(digest_len_bytes(reference.reference_digest())))
            .and_then(|value| {
                value.checked_add(reference.physical_manifest().key_id().len() as u64)
            })
            .and_then(|value| value.checked_add(reference.payload_key_id().len() as u64))
            .ok_or_else(|| limit("encrypted replication retained memory overflows"))?;
    }
    checked_usize(
        bytes
            .checked_mul(RETAINED_MEMORY_MULTIPLIER)
            .ok_or_else(|| limit("encrypted replication retained memory overflows"))?,
        "encrypted replication retained memory exceeds address space",
    )
}

pub(crate) fn source_memory_upper_bound(
    retained: usize,
    config: EncryptedReplicationConfig,
) -> Result<usize> {
    let locator = config
        .max_locator_bytes
        .checked_mul(2)
        .ok_or_else(|| limit("encrypted replication locator memory overflows"))?;
    let manifest = (metadata_charge(config.max_physical_manifest_bytes)? as u64)
        .checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES as u64)
        .ok_or_else(|| limit("encrypted replication manifest memory overflows"))?;
    let working = locator.max(manifest);
    let total = (retained as u64)
        .checked_add(working)
        .and_then(|value| value.checked_add(SOURCE_MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication source memory overflows"))?;
    checked_usize(
        total,
        "encrypted replication source memory exceeds address space",
    )
}

fn metadata_charge(maximum: u64) -> Result<usize> {
    let bytes = maximum
        .checked_mul(METADATA_MEMORY_MULTIPLIER)
        .ok_or_else(|| limit("encrypted replication metadata memory overflows"))?;
    checked_usize(
        bytes,
        "encrypted replication metadata memory exceeds address space",
    )
}

fn digest_heap_bytes(digest: &Digest) -> u64 {
    digest.algorithm.capacity() as u64 + digest.value.capacity() as u64
}

fn digest_len_bytes(digest: &Digest) -> u64 {
    digest.algorithm.len() as u64 + digest.value.len() as u64
}

fn compare_digests(left: &Digest, right: &Digest) -> std::cmp::Ordering {
    left.algorithm
        .cmp(&right.algorithm)
        .then_with(|| left.value.cmp(&right.value))
}

fn checked_usize(value: u64, message: &'static str) -> Result<usize> {
    usize::try_from(value).map_err(|_| limit(message))
}

fn continuity_error() -> StableError {
    StableError::new(
        "REPLICA_CONTINUITY",
        "encrypted replication reference inventory has a commit gap",
    )
}

fn package_missing() -> StableError {
    StableError::new(
        "REPLICATION_PACKAGE_MISSING",
        "encrypted replication package is absent from the trusted inventory",
    )
}

fn reseed_required() -> StableError {
    StableError::new(
        "REPLICA_RESEED_REQUIRED",
        "encrypted replication history is below the available backup floor",
    )
}

fn page_missing() -> StableError {
    StableError::new(
        "REPLICATION_PAGE_MISSING",
        "encrypted replication page is absent",
    )
}

fn buffer_limit() -> StableError {
    StableError::new(
        "REPLICATION_BUFFER_LIMIT",
        "encrypted replication page output buffer is too small",
    )
}

fn recovery_required() -> StableError {
    StableError::new(
        "RECOVERY_REQUIRED",
        "encrypted replication package cache requires recovery",
    )
}
