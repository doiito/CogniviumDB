//! Bounded semantic decoding of complete authenticated encrypted history.
//! The caller discards all visitor state unless the complete scan succeeds.

use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget, stream_io::DigestWriter};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_storage_api::{CommitReceipt, StorageEngine};
use cognivium_storage_local::LocalStorage;
use cognivium_types::CommitSeq;

use super::{
    encrypted_history::EncryptedRecordSource,
    encrypted_unresolved::{self, UnresolvedReplayEvidence},
};
use crate::engine::authority::AuthorityRepository;
use crate::{
    engine::{
        DatabaseConfig, Error, Result, State, apply_durable_record_with_replay_memory, authority,
        memory_consolidation_memory::MemoryConsolidationMemory,
        memory_ttl, object_labels, persistence,
        recovery::{RecoveryConfig, RecoveryProof, RecoveryProofMemory},
        security_record_memory, storage_error,
    },
    model::DurableRecord,
};

mod storage_prefix;
pub(super) use storage_prefix::StoragePrefixProof;

pub(super) fn visit_decoded_records(
    source: &impl EncryptedRecordSource,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<u64> {
    source.visit_decoded(visitor)
}

/// Builds private business state from the exact authenticated history.
/// Storage and other persistent owners still require independent proof before
/// this state may be installed into a live Database. Persisted unresolved WAL
/// ranges also require a separate idempotency settlement.
pub(super) fn restore_state(
    source: &impl EncryptedRecordSource,
    config: &DatabaseConfig,
    catalog_memory: &SharedMemoryBudget,
    replay_memory: &MemoryConsolidationMemory,
) -> Result<State> {
    let mut state = State::for_retention_recovery(
        catalog_memory,
        config.retention_catalog_limits,
        config.history_directory_limit(),
        config.hook_trust_roots.clone(),
        config.hook_trust_snapshot.clone(),
    )?;
    let recovered_head = visit_decoded_records(source, |record| {
        let _record_owner = security_record_memory::reserve(&record, catalog_memory)?;
        apply_durable_record_with_replay_memory(&mut state, record, Some(replay_memory))
    })?;
    if state.commit_seq != recovered_head {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted WAL semantic state head differs from authenticated head".into(),
        });
    }
    state.finish_retention_recovery(config.retention_catalog_limits)?;
    memory_ttl::verify_expiration_projection(&state)?;
    Ok(state)
}

/// Authenticates durable-record rows and epoch-2 projection coverage in the
/// persisted Storage prefix against the complete encrypted history. This does
/// not verify every projection row and cannot unlock Database::open alone.
pub(super) fn verify_storage_prefix(
    source: &impl EncryptedRecordSource,
    storage: &LocalStorage,
    config: &RecoveryConfig,
    page_codecs: PageCodecRuntime,
    proof_memory: RecoveryProofMemory,
) -> Result<u64> {
    let storage_head = storage.head().map_err(storage_error)?.0;
    let mut proof = StoragePrefixProof::new(
        storage_head,
        source.head(),
        config,
        page_codecs,
        proof_memory,
    )?;
    let wal_head = visit_decoded_records(source, |record| proof.append(&record))?;
    if wal_head != source.head() || storage_head > wal_head {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted Storage head exceeds authenticated WAL coverage".into(),
        });
    }
    let snapshot = storage
        .snapshot(CommitSeq(storage_head))
        .map_err(storage_error)?;
    proof.finish(snapshot.as_ref(), wal_head)
}

/// Takes ownership of a pending encrypted Storage instance so any failed
/// verification or replay drops its provisional in-memory Delta. A successful
/// result is still recovery-pending; only a higher-level joint owner may open
/// the write gate after all other persisted state has been verified.
pub(super) struct ReviewDirectoryReplay {
    pub shape: authority::ReviewDirectoryEventShape,
    pub source: authority::AuthorityProjectionSourceDigest,
    pub deadline: Deadline,
}

pub(super) struct ReplayedStorageSuffix {
    pub storage: LocalStorage,
    pub state: State,
    pub unresolved: Option<UnresolvedReplayEvidence>,
    pub directory: Option<ReviewDirectoryReplay>,
}

pub(super) fn replay_storage_suffix(
    source: &impl EncryptedRecordSource,
    storage: LocalStorage,
    config: &DatabaseConfig,
    page_codecs: PageCodecRuntime,
    proof_memory: RecoveryProofMemory,
    catalog_memory: &SharedMemoryBudget,
    replay_memory: &MemoryConsolidationMemory,
) -> Result<ReplayedStorageSuffix> {
    replay_storage_suffix_with_mode(
        source,
        storage,
        config,
        ReplayResources {
            page_codecs,
            proof_memory,
            catalog_memory,
            replay_memory,
        },
        ReplayMode::Writable,
    )
}

/// The same semantic replay against a verified encrypted read-only Storage
/// view. Its suffix changes only the owner's bounded in-memory Delta.
pub(super) fn replay_storage_suffix_read_only(
    source: &impl EncryptedRecordSource,
    storage: LocalStorage,
    config: &DatabaseConfig,
    page_codecs: PageCodecRuntime,
    proof_memory: RecoveryProofMemory,
    catalog_memory: &SharedMemoryBudget,
    replay_memory: &MemoryConsolidationMemory,
) -> Result<(LocalStorage, State, Option<UnresolvedReplayEvidence>)> {
    let replayed = replay_storage_suffix_with_mode(
        source,
        storage,
        config,
        ReplayResources {
            page_codecs,
            proof_memory,
            catalog_memory,
            replay_memory,
        },
        ReplayMode::ReadOnly,
    )?;
    Ok((replayed.storage, replayed.state, replayed.unresolved))
}

#[derive(Clone, Copy)]
enum ReplayMode {
    Writable,
    ReadOnly,
}

struct ReplayResources<'a> {
    page_codecs: PageCodecRuntime,
    proof_memory: RecoveryProofMemory,
    catalog_memory: &'a SharedMemoryBudget,
    replay_memory: &'a MemoryConsolidationMemory,
}

fn replay_storage_suffix_with_mode(
    source: &impl EncryptedRecordSource,
    storage: LocalStorage,
    config: &DatabaseConfig,
    replay: ReplayResources<'_>,
    mode: ReplayMode,
) -> Result<ReplayedStorageSuffix> {
    match mode {
        ReplayMode::Writable => storage.require_encrypted_writable_replay_pending(),
        ReplayMode::ReadOnly => storage.require_encrypted_read_only_replay(),
    }
    .map_err(storage_error)?;
    let directory_deadline = Deadline::after(Duration::from_millis(
        config.projection_migration.startup_deadline_millis,
    ));
    let ReplayResources {
        page_codecs,
        proof_memory,
        catalog_memory,
        replay_memory,
    } = replay;
    let prefix_head = verify_storage_prefix(
        source,
        &storage,
        &config.recovery,
        page_codecs,
        proof_memory,
    )?;
    let mut review_events = if matches!(mode, ReplayMode::Writable)
        && authority::review_directory_needs_backfill(&storage, prefix_head, directory_deadline)?
    {
        Some(authority::ReviewDirectoryEventShape::default())
    } else {
        None
    };
    let mut state = State::for_retention_recovery(
        catalog_memory,
        config.retention_catalog_limits,
        config.history_directory_limit(),
        config.hook_trust_roots.clone(),
        config.hook_trust_snapshot.clone(),
    )?;
    let mut projection_source = authority::AuthorityProjectionSourceDigest::empty();
    let wal_head = visit_decoded_records(source, |record| {
        if let Some(events) = &mut review_events {
            crate::engine::verification::check_deadline(Some(directory_deadline))?;
            events.observe(&record)?;
        }
        let seq = record.commit_seq();
        let mut canonical = DigestWriter::default();
        serde_json::to_writer(&mut canonical, &record)?;
        let (digest, _) = canonical.finish();
        object_labels::validate_target_history(
            &storage,
            &record,
            projection_source.digest(),
            Deadline::after(Duration::from_secs(30)),
        )?;
        projection_source.append_digest(seq, digest)?;
        let _record_owner = security_record_memory::reserve(&record, catalog_memory)?;
        let previous = match &record {
            DurableRecord::Integration(item) if item.operation.is_security_transaction() => {
                state.object_policies.security_state(&item.tenant_id)?
            }
            _ => None,
        };
        apply_durable_record_with_replay_memory(&mut state, record.clone(), Some(replay_memory))?;
        if seq > prefix_head {
            let history_link = match &record {
                DurableRecord::Integration(item) if item.operation.is_security_transaction() => {
                    Some(
                        state
                            .object_policies
                            .history_link(&item.tenant_id, previous, digest)?,
                    )
                }
                _ => None,
            };
            let head = storage.head().map_err(storage_error)?.0;
            let authority = storage.capture_authority(head, head)?;
            let mut batch = persistence::owned_storage_record_batch(
                &record,
                true,
                authority.as_ref(),
                catalog_memory,
            )?;
            let _history_owner = history_link
                .as_ref()
                .map(|_| catalog_memory.reserve(4096).map_err(storage_error))
                .transpose()?;
            if let Some(link) = history_link {
                authority::append_security_history(batch.batch_mut()?, link, None)?;
            }
            let receipt = CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            };
            match mode {
                ReplayMode::Writable => {
                    storage.replay_encrypted_writable_verified(batch.batch()?, receipt)
                }
                ReplayMode::ReadOnly => storage.replay_read_only_verified(batch.batch()?, receipt),
            }
            .map_err(storage_error)?;
        }
        Ok(())
    })?;
    if wal_head != source.head()
        || state.commit_seq != wal_head
        || projection_source.head() != wal_head
        || storage.head().map_err(storage_error)? != CommitSeq(wal_head)
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted WAL, State, projection and replayed Storage heads disagree".into(),
        });
    }
    state.finish_retention_recovery(config.retention_catalog_limits)?;
    memory_ttl::verify_expiration_projection(&state)?;
    authority::validate_coverage(&storage, wal_head, projection_source.digest())?;
    let unresolved = encrypted_unresolved::verify(source, &storage, &state)?;
    Ok(ReplayedStorageSuffix {
        storage,
        state,
        unresolved,
        directory: review_events.map(|shape| ReviewDirectoryReplay {
            shape,
            source: projection_source,
            deadline: directory_deadline,
        }),
    })
}
