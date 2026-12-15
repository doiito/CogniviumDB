use super::*;
use cognivium_external_sort::{
    ExternalSortAdmissionPlan, ExternalSorter, SortPlan, SortRecord, SourceShape,
};

#[derive(Debug, Clone, Serialize)]
pub struct SecurityHistoryBackfillReport {
    pub source_head: u64,
    pub source_digest: Digest,
    pub scanned_records: u64,
    pub security_links: u64,
    pub sort_plan: ProjectionSortPlanStats,
    pub sort_io: cognivium_external_sort::ExternalSortIoStats,
    pub elapsed_micros: u64,
}
pub(in crate::engine) fn ensure_security_history(
    storage: &LocalStorage,
    catalog: &object_policy::PolicyCatalog,
    runtime: &ProjectionMigrationRuntime,
    memory: &SharedMemoryBudget,
    expected_source: [u8; 32],
    source_io_bytes: u64,
    deadline: Deadline,
) -> Result<Option<SecurityHistoryBackfillReport>> {
    let head = storage.head().map_err(storage_error)?.0;
    let candidates = usize::try_from(head)
        .ok()
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| corrupt_message("security history work plan overflows"))?;
    let mut work = ResourceBudget::new(candidates, source_io_bytes, deadline);
    rebuild(
        storage,
        catalog,
        runtime,
        memory,
        expected_source,
        &mut work,
        false,
    )
}
pub(in crate::engine) fn rebuild(
    storage: &LocalStorage,
    catalog: &object_policy::PolicyCatalog,
    runtime: &ProjectionMigrationRuntime,
    memory: &SharedMemoryBudget,
    expected_source: [u8; 32],
    work: &mut ResourceBudget,
    force: bool,
) -> Result<Option<SecurityHistoryBackfillReport>> {
    let start = Instant::now();
    work.tighten_deadline(runtime.deadline());
    let deadline = work.deadline();
    deadline.check().map_err(read::authority_read_error)?;
    let (required, links) = catalog.history_shape()?;
    if links == 0 || required == 0 && !force {
        return Ok(None);
    }
    let _owner = memory
        .reserve(crate::security_wire::HEADER_OWNER_BYTES)
        .map_err(storage_error)?;
    let head = storage.head().map_err(storage_error)?.0;
    let snapshot = LocalAuthoritySnapshot::capture(storage, head, head)?;
    work.consume_candidates(2)
        .map_err(read::authority_read_error)?;
    work.consume_io(2 * COVERAGE_BYTES as u64)
        .map_err(read::authority_read_error)?;
    if !force && codec::covered(snapshot.objects.as_ref(), head, deadline)? >= required {
        return Ok(None);
    }
    if snapshot.projection_source()?.digest() != expected_source {
        return Err(corrupt_message(
            "security history source differs from validated native recovery",
        ));
    }
    let shape = shape(links)?;
    let plan = SortPlan::build(shape, runtime.config().sort_policy).map_err(history_error)?;
    let admission = ExternalSortAdmissionPlan::build(plan, Some(runtime.page_codecs()))
        .map_err(history_error)?;
    work.check_deadline().map_err(read::authority_read_error)?;
    let mut sorter = ExternalSorter::create_with_runtime(
        runtime.scratch(),
        admission,
        runtime.page_codecs(),
        runtime.memory(),
        runtime.config().scratch_emergency_reserve_bytes,
    )
    .map_err(history_error)?
    .with_deadline(deadline)
    .map_err(history_error)?;
    let telemetry = sorter.io_telemetry();
    let mut replay = object_policy::PolicyCatalog::with_parent(memory);
    let mut source = ProjectionSourceDigest::empty();
    let mut emitted = 0_u64;
    for seq in 1..=head {
        work.consume_candidates(1)
            .map_err(read::authority_read_error)?;
        let maximum = usize::try_from(work.remaining_io_bytes().min(64 * 1024 * 1024))
            .map_err(storage_error_from_shape)?;
        if maximum == 0 {
            return Err(Error::Backpressure {
                code: "OBJECT_SECURITY_HISTORY_IO".into(),
                message: "history input allowance exhausted".into(),
            });
        }
        let owner = memory
            .reserve(crate::security_wire::HEADER_OWNER_BYTES)
            .map_err(storage_error)?;
        let mut owner = Some(owner);
        snapshot.visit_record_bytes(CommitSeq(seq), maximum, deadline, &mut |bytes| {
            let owner = owner
                .take()
                .ok_or_else(|| corrupt_message("duplicate history source point"))?;
            work.consume_io(bytes.len() as u64)
                .map_err(read::authority_read_error)?;
            let fingerprint = *blake3::hash(bytes).as_bytes();
            source.append_digest(seq, fingerprint)?;
            crate::security_wire::visit_security_history_if_present(bytes, owner, |record| {
                if record.commit_seq != seq || !record.supported_format_pair() {
                    return Err(corrupt_message("history source logical stamp differs"));
                }
                let before = replay.security_state(&record.tenant_id)?;
                let admission = replay.prepare_security(record)?;
                let link = admission.history_link(&record.tenant_id)?;
                if link.record_fingerprint != fingerprint {
                    return Err(corrupt_message("history source is not canonical"));
                }
                replay.apply_security(admission, record)?;
                let checked = replay.history_link(&record.tenant_id, before, fingerprint)?;
                if link != checked {
                    return Err(corrupt_message("history prepared and applied state differ"));
                }
                let row = codec::mutation(link);
                sorter
                    .push(
                        SortRecord::new(row.resource_id.as_str().as_bytes().to_vec(), row.payload)
                            .map_err(history_error)?,
                    )
                    .map_err(history_error)?;
                emitted = emitted
                    .checked_add(1)
                    .ok_or_else(|| corrupt_message("history record count overflows"))?;
                Ok(())
            })?;
            Ok(())
        })?;
        if owner.is_some() {
            return Err(corrupt_message("history source point is missing"));
        }
    }
    if source.head() != head || source.digest() != expected_source || emitted != links {
        return Err(corrupt_message(
            "security history coverage or shape differs",
        ));
    }
    catalog.verify_same_history(&replay)?;
    deadline.check().map_err(read::authority_read_error)?;
    let coverage = codec::coverage_mutation(head, expected_source)?;
    sorter
        .push(
            SortRecord::new(
                coverage.resource_id.as_str().as_bytes().to_vec(),
                coverage.payload,
            )
            .map_err(history_error)?,
        )
        .map_err(history_error)?;
    let output = sorter.finish().map_err(history_error)?;
    let history = output
        .into_iter(deadline)
        .map_err(history_error)?
        .map(|r| r.and_then(codec::sorted_mutation));
    storage
        .augment_history_with_deadline(CommitSeq(head), history, deadline)
        .map_err(history_error)?;
    Ok(Some(SecurityHistoryBackfillReport {
        source_head: head,
        source_digest: Digest::from_blake3_bytes(expected_source),
        scanned_records: head,
        security_links: links,
        sort_plan: ProjectionSortPlanStats::from_admission(admission)?,
        sort_io: telemetry.snapshot().map_err(history_error)?,
        elapsed_micros: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
    }))
}
fn storage_error_from_shape(_: std::num::TryFromIntError) -> Error {
    corrupt_message("history input shape exceeds address space")
}
pub(super) fn shape(links: u64) -> Result<SourceShape> {
    let key_bytes = codec::key([0; 32], 1).as_str().len() as u64;
    Ok(SourceShape {
        records: links
            .checked_add(1)
            .ok_or_else(|| corrupt_message("history shape count overflows"))?,
        key_bytes: links
            .checked_mul(key_bytes)
            .and_then(|n| n.checked_add(codec::coverage_key().as_str().len() as u64))
            .ok_or_else(|| corrupt_message("history key shape overflows"))?,
        value_bytes: links
            .checked_mul(LINK_BYTES as u64)
            .and_then(|n| n.checked_add(COVERAGE_BYTES as u64))
            .ok_or_else(|| corrupt_message("history value shape overflows"))?,
        maximum_key_bytes: key_bytes as u32,
        maximum_value_bytes: LINK_BYTES as u32,
    })
}

fn history_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable
        || matches!(
            error.code.as_str(),
            "EXTERNAL_SORT_LIMIT" | "MEMORY_BUDGET_EXCEEDED" | "BUDGET_EXCEEDED"
        )
    {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        storage_error(error)
    }
}
