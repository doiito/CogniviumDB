//! Recovery coordination; proof memory is parent-governed, while business State
//! and decoded business objects remain a separate ownership domain.
use super::*;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{
    RecoveryPackCapacityCounters, RecoveryPackNamespaceCounters, RecoveryPackResources,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_storage_api::PointBatchOptions;

mod identity_prefix;
mod proof;
mod proof_memory;
pub(super) use proof::RecoveryProof;
use proof::decode_pack_record;
pub use proof::{RecoveryConfig, RecoveryStats};
pub(super) use proof_memory::RecoveryProofMemory;
pub use proof_memory::RecoveryProofMemorySnapshot;

#[cfg(all(test, not(feature = "fault-injection")))]
mod hash_performance;
#[cfg(all(test, not(feature = "fault-injection")))]
mod performance;
#[cfg(test)]
mod tests;

fn check_inspection(
    actual: &cognivium_wal::WalStreamInspection,
    expected: &wal::WalSnapshot,
) -> Result<()> {
    if actual.recovered_head != expected.head
        || actual.valid_current_bytes != expected.current_bytes
        || actual.observed_current_bytes != actual.valid_current_bytes
        || actual.manifest.current_segment_id != expected.current_segment_id
        || actual.manifest.current_frame_version != expected.current_frame_version
        || actual.manifest.sealed.len() != expected.sealed_segments
        || actual.manifest.retention_anchor != expected.retention_anchor
    {
        return Err(corrupt_message(
            "WAL changed since validated open or contains an incomplete live tail",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) struct HistoryResources<'a> {
    pub(super) device_io: &'a DeviceIoGovernor,
    pub(super) recovery_memory: &'a cognivium_wal::WalRecoveryMemory,
    pub(super) context: IoContext,
    pub(super) page_codecs: &'a PageCodecRuntime,
    pub(super) namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
}

pub(super) fn visit_validated_records(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
    resources: HistoryResources<'_>,
    mut visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<()> {
    let HistoryResources {
        device_io,
        recovery_memory,
        context,
        page_codecs,
        namespace_counters,
    } = resources;
    let mut next_seq = 1_u64;
    if let Some(anchor) = &expected.retention_anchor {
        let descriptor = recovery_pack::descriptor_from_anchor(anchor)?;
        let mut resources = RecoveryPackResources::new(device_io, context, page_codecs);
        if let Some(counters) = namespace_counters {
            resources = resources.with_namespace_counters(counters);
        }
        recovery_pack::visit(
            &config.data_dir,
            &config.recovery.pack,
            &descriptor,
            resources,
            |physical_seq, payload| {
                if physical_seq != next_seq {
                    return Err(corrupt_message("recovery history contains a sequence gap"));
                }
                let record = decode_pack_record(physical_seq, payload, |bytes| {
                    recovery_memory.reserve_adapter_decode(bytes)
                })?;
                visitor(record)?;
                next_seq = next_seq
                    .checked_add(1)
                    .ok_or_else(|| corrupt_message("recovery sequence exhausted"))?;
                Ok(())
            },
        )?;
    }
    let inspection = wal::visit_records_with_resources_and_context(
        &config.data_dir,
        &config.wal,
        device_io,
        // The expected snapshot belongs to the writer, but this read-only helper
        // has no writer capability. Its caller supplies the same process child.
        recovery_memory,
        context,
        |record| {
            if record.commit_seq() != next_seq {
                return Err(corrupt_message("recovery history contains a sequence gap"));
            }
            visitor(record)?;
            next_seq = next_seq
                .checked_add(1)
                .ok_or_else(|| corrupt_message("recovery sequence exhausted"))?;
            Ok(())
        },
    )?;
    check_inspection(&inspection, expected)?;
    if next_seq.checked_sub(1) != Some(expected.head) {
        return Err(corrupt_message(
            "recovery history does not reach the validated WAL head",
        ));
    }
    Ok(())
}

pub(super) struct CheckpointPackResources<'a> {
    pub(super) device_io: &'a DeviceIoGovernor,
    pub(super) recovery_memory: &'a cognivium_wal::WalRecoveryMemory,
    pub(super) proof_memory: &'a RecoveryProofMemory,
    pub(super) page_codecs: &'a PageCodecRuntime,
    pub(super) capacity_counters: &'a RecoveryPackCapacityCounters,
    pub(super) namespace_counters: &'a Arc<RecoveryPackNamespaceCounters>,
}

pub(super) fn publish_checkpoint_pack(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
    storage: &LocalStorage,
    resources: CheckpointPackResources<'_>,
) -> Result<cognivium_recovery_pack_local::PublishedPack> {
    let CheckpointPackResources {
        device_io,
        recovery_memory,
        proof_memory,
        page_codecs,
        capacity_counters,
        namespace_counters,
    } = resources;
    if expected.head == 0 {
        return Err(Error::InvalidInput(
            "an empty database does not require a recovery pack".into(),
        ));
    }
    let published = recovery_pack::publish(
        &config.data_dir,
        &config.recovery.pack,
        expected.head,
        RecoveryPackResources::new(device_io, IoContext::maintenance(), page_codecs)
            .with_capacity_counters(capacity_counters)
            .with_namespace_counters(namespace_counters.as_ref()),
        #[cfg(feature = "fault-injection")]
        config.recovery_pack_faults.clone(),
        |sink| {
            visit_validated_records(
                config,
                expected,
                HistoryResources {
                    device_io,
                    recovery_memory,
                    context: IoContext::maintenance(),
                    page_codecs,
                    namespace_counters: Some(namespace_counters.as_ref()),
                },
                |record| {
                    let seq = record.commit_seq();
                    let payload = serde_json::to_vec(&record)?;
                    sink(seq, &payload)
                },
            )
        },
    )?;
    let anchor = recovery_pack::anchor_from_descriptor(&published.descriptor)?;
    let mut proof = RecoveryProof::new_with_resources(
        &config.recovery,
        page_codecs.clone(),
        proof_memory.clone(),
    )?
    .with_namespace_counters(namespace_counters.clone());
    let projection_source = proof.attach_anchor(
        &config.data_dir,
        &config.recovery,
        Some(&anchor),
        device_io,
        IoContext::maintenance(),
    )?;
    let snapshot = storage
        .snapshot(CommitSeq(expected.head))
        .map_err(storage_error)?;
    proof.checkpoint(snapshot.as_ref(), expected.head)?;
    authority::VerifiedReviewDirectoryPrefix::load(
        snapshot.as_ref(),
        projection_source,
        PointBatchOptions::default(),
    )?;
    proof.complete_verification();
    Ok(published)
}

pub(super) struct VerifyResources<'a> {
    pub(super) storage: &'a LocalStorage,
    pub(super) catalog_memory: &'a cognivium_common::SharedMemoryBudget,
    pub(super) device_io: &'a DeviceIoGovernor,
    pub(super) recovery_memory: &'a cognivium_wal::WalRecoveryMemory,
    pub(super) page_codecs: &'a PageCodecRuntime,
    pub(super) namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
    pub(super) consolidation_replay_memory:
        &'a memory_consolidation_memory::MemoryConsolidationMemory,
}

pub(super) fn verify_stream(
    config: &DatabaseConfig,
    expected: &wal::WalSnapshot,
    resources: VerifyResources<'_>,
    deadline: Option<Deadline>,
) -> Result<VerificationReport> {
    let VerifyResources {
        storage,
        device_io,
        recovery_memory,
        page_codecs,
        namespace_counters,
        consolidation_replay_memory,
        catalog_memory,
    } = resources;
    verification::check_deadline(deadline)?;
    let mut state = State::for_retention_recovery(
        catalog_memory,
        config.retention_catalog_limits,
        config.history_directory_limit(),
        config.hook_trust_roots.clone(),
        config.hook_trust_snapshot.clone(),
    )?;
    let mut projection_source = authority::AuthorityProjectionSourceDigest::empty();
    let history = visit_validated_records(
        config,
        expected,
        HistoryResources {
            device_io,
            recovery_memory,
            context: IoContext::maintenance(),
            page_codecs,
            namespace_counters,
        },
        |record| {
            verification::check_deadline(deadline)?;
            object_labels::validate_target_history(
                storage,
                &record,
                projection_source.digest(),
                deadline.unwrap_or_else(|| Deadline::after(Duration::from_secs(30))),
            )?;
            projection_source.append_record(&record)?;
            validate_semantic_record(&record)?;
            apply_durable_record_with_replay_memory(
                &mut state,
                record,
                Some(consolidation_replay_memory),
            )?;
            verification::check_deadline(deadline)
        },
    );
    verification::check_deadline(deadline)?;
    history?;
    let snapshot = storage
        .snapshot(CommitSeq(expected.head))
        .map_err(storage_error)?;
    authority::VerifiedReviewDirectoryPrefix::load(
        snapshot.as_ref(),
        projection_source,
        PointBatchOptions {
            deadline,
            observer: None,
        },
    )?;
    state.finish_retention_recovery(config.retention_catalog_limits)?;
    let security_labels_checked =
        object_labels::verify_roots(storage, &state, catalog_memory, deadline)?;
    Ok(VerificationReport {
        valid: true,
        transaction_count: usize::try_from(state.commit_seq)
            .map_err(|_| corrupt_message("transaction count exceeds address space"))?,
        commit_seq: state.commit_seq,
        claims: state.knowledge.claims.len(),
        evidence: state.knowledge.evidence.len(),
        security_labels_checked,
        index_scrubs: Vec::new(),
        index_checked_files: 0,
        index_checked_entries: 0,
        index_checked_pages: 0,
        index_checked_bytes: 0,
    })
}

fn validate_semantic_record(record: &DurableRecord) -> Result<()> {
    if let DurableRecord::Knowledge(knowledge) = record
        && let Some(claim) = &knowledge.claim
    {
        let item = knowledge.evidence.as_ref().ok_or_else(|| {
            corrupt_message(format!("claim {} has no evidence transaction", claim.id))
        })?;
        if !claim.evidence_ids.contains(&item.id) || claim.tenant_id != item.tenant_id {
            return Err(corrupt_message(format!(
                "claim {} evidence linkage invalid",
                claim.id
            )));
        }
    }
    Ok(())
}
