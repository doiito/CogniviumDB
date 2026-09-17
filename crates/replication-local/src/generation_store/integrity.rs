use std::path::{Path, PathBuf};

use cognivium_common::{
    Deadline, MemoryReservation, Result, StableError, stream_io::DeadlineReader,
};
use cognivium_integrity_tree::{TreeEnvelope, TreeIndex, TreePageCacheConfig};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, metadata_operation},
};

use crate::{GenerationFile, GenerationIntegrityRuntime, corrupt, integrity_sidecar_path, io};

pub(super) fn relative_sidecar_path(ordinal: usize) -> Result<String> {
    let ordinal = u64::try_from(ordinal).map_err(|_| {
        StableError::new(
            "REPLICA_GENERATION_LIMIT",
            "generation file ordinal exceeds u64",
        )
    })?;
    Ok(integrity_sidecar_path(ordinal))
}

pub(super) fn absolute_sidecar_path(root: &Path, ordinal: usize) -> Result<PathBuf> {
    Ok(root.join(relative_sidecar_path(ordinal)?))
}

pub(super) fn verify_full_payload(
    root: &Path,
    ordinal: usize,
    file: &GenerationFile,
    runtime: Option<&GenerationIntegrityRuntime>,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let envelope = file
        .merkle
        .as_ref()
        .ok_or_else(|| corrupt("generation Merkle verifier received a flat member"))?;
    let opened = open_tree(root, ordinal, envelope, runtime, governor, context)?;

    let payload = io::open_regular(&root.join(&file.relative_path), governor, context)?;
    let mut payload_reader = GovernedReader::new(payload, governor.clone(), context);
    let proof = opened
        .index
        .full_scrub(&mut payload_reader)
        .map_err(map_integrity_error)?;
    if proof.payload_bytes != file.bytes
        || proof.file_digest != file.digest
        || proof.root_digest != envelope.descriptor.root_digest
        || proof.leaf_count != envelope.descriptor.leaf_count
    {
        return Err(corrupt(format!(
            "generation Merkle payload proof differs: {}",
            file.relative_path
        )));
    }
    Ok(())
}

/// Reopens and proves a sidecar while the caller holds the build-wide parent
/// memory reservation. This is deliberately private to the generation builder;
/// every other entry point must obtain its own admission token through the
/// regular full-payload verifier.
pub(super) fn verify_tree_only_admitted(
    root: &Path,
    ordinal: usize,
    envelope: &TreeEnvelope,
    runtime: &GenerationIntegrityRuntime,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let plan = runtime.plan(envelope).map_err(map_integrity_error)?;
    drop(plan);
    let _opened = open_tree_admitted(root, ordinal, envelope, runtime, governor, context)?;
    Ok(())
}

pub(super) struct OpenedTree {
    // Drop the index before releasing the accounting token.
    pub(super) index: TreeIndex,
    _reservation: Option<MemoryReservation>,
}

pub(super) fn open_tree(
    root: &Path,
    ordinal: usize,
    envelope: &TreeEnvelope,
    runtime: Option<&GenerationIntegrityRuntime>,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<OpenedTree> {
    open_tree_bounded(root, ordinal, envelope, runtime, governor, context, None)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn open_tree_paged_with_deadline(
    root: &Path,
    ordinal: usize,
    envelope: &TreeEnvelope,
    runtime: Option<&GenerationIntegrityRuntime>,
    governor: &DeviceIoGovernor,
    context: IoContext,
    page_cache: TreePageCacheConfig,
    deadline: Deadline,
) -> Result<OpenedTree> {
    deadline.check()?;
    let runtime = runtime.ok_or_else(|| {
        StableError::new(
            "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
            "generation contains Merkle members but no governed integrity runtime was supplied",
        )
    })?;
    let (plan, reservation) = runtime
        .reserve_paged(envelope, page_cache)
        .map_err(map_integrity_error)?;
    drop(plan);
    let sidecar_path = absolute_sidecar_path(root, ordinal)?;
    let sidecar = io::open_regular(&sidecar_path, governor, context)?;
    let sidecar_length = metadata_operation(governor, context, || sidecar.metadata())
        .map_err(map_governed)?
        .len();
    if sidecar_length != envelope.sidecar_bytes {
        return Err(corrupt(format!(
            "generation integrity sidecar length differs: {}",
            relative_sidecar_path(ordinal)?
        )));
    }
    deadline.check()?;
    let sidecar_reader = GovernedReader::new(sidecar, governor.clone(), context);
    let index = TreeIndex::open_paged_with_deadline(
        sidecar_reader,
        envelope.clone(),
        runtime.registry(),
        runtime.limits(),
        page_cache,
        deadline,
    )
    .map_err(map_integrity_error)?;
    deadline.check()?;
    Ok(OpenedTree {
        index,
        _reservation: Some(reservation),
    })
}

#[allow(clippy::too_many_arguments)]
fn open_tree_bounded(
    root: &Path,
    ordinal: usize,
    envelope: &TreeEnvelope,
    runtime: Option<&GenerationIntegrityRuntime>,
    governor: &DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
) -> Result<OpenedTree> {
    check_deadline(deadline)?;
    let runtime = runtime.ok_or_else(|| {
        StableError::new(
            "REPLICA_INTEGRITY_RUNTIME_REQUIRED",
            "generation contains Merkle members but no governed integrity runtime was supplied",
        )
    })?;
    // Plan and reserve before opening either sidecar or payload. The
    // non-cloneable reservation remains live through all resident index and
    // leaf-buffer allocations.
    let (plan, reservation) = runtime.reserve(envelope).map_err(map_integrity_error)?;
    // TreeIndex owns the execution plan it rebuilds from the authenticated
    // descriptor. Release this admission-only copy before allocating the
    // resident index so two plan allocations do not overlap.
    drop(plan);

    open_tree_with_reservation(
        root,
        ordinal,
        envelope,
        runtime,
        governor,
        context,
        Some(reservation),
        deadline,
    )
}

fn open_tree_admitted(
    root: &Path,
    ordinal: usize,
    envelope: &TreeEnvelope,
    runtime: &GenerationIntegrityRuntime,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<OpenedTree> {
    open_tree_with_reservation(
        root, ordinal, envelope, runtime, governor, context, None, None,
    )
}

#[allow(clippy::too_many_arguments)]
fn open_tree_with_reservation(
    root: &Path,
    ordinal: usize,
    envelope: &TreeEnvelope,
    runtime: &GenerationIntegrityRuntime,
    governor: &DeviceIoGovernor,
    context: IoContext,
    reservation: Option<MemoryReservation>,
    deadline: Option<Deadline>,
) -> Result<OpenedTree> {
    check_deadline(deadline)?;
    let sidecar_path = absolute_sidecar_path(root, ordinal)?;
    let sidecar = io::open_regular(&sidecar_path, governor, context)?;
    let sidecar_length = metadata_operation(governor, context, || sidecar.metadata())
        .map_err(map_governed)?
        .len();
    if sidecar_length != envelope.sidecar_bytes {
        return Err(corrupt(format!(
            "generation integrity sidecar length differs: {}",
            relative_sidecar_path(ordinal)?
        )));
    }
    check_deadline(deadline)?;
    let mut sidecar_reader = GovernedReader::new(sidecar, governor.clone(), context);
    let index = if let Some(deadline) = deadline {
        let mut sidecar_reader = DeadlineReader::new(sidecar_reader, deadline);
        TreeIndex::open(
            &mut sidecar_reader,
            envelope.clone(),
            runtime.registry(),
            runtime.limits(),
        )
        .map_err(map_integrity_error)?
    } else {
        TreeIndex::open(
            &mut sidecar_reader,
            envelope.clone(),
            runtime.registry(),
            runtime.limits(),
        )
        .map_err(map_integrity_error)?
    };
    check_deadline(deadline)?;
    Ok(OpenedTree {
        index,
        _reservation: reservation,
    })
}

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    if let Some(deadline) = deadline {
        deadline.check()?;
    }
    Ok(())
}

fn map_integrity_error(value: StableError) -> StableError {
    match value.code.as_str() {
        "MEMORY_BUDGET_EXCEEDED" | "MEMORY_SIZE_OVERFLOW" | "DEADLINE_EXCEEDED" => value,
        "INTEGRITY_TREE_IO" => StableError::new("REPLICATION_IO", value.message),
        "INTEGRITY_TREE_LIMIT" => StableError::new("REPLICA_GENERATION_LIMIT", value.message),
        "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE" => value,
        "REPLICATION_PACKAGE_CORRUPT" => value,
        _ => corrupt(format!("generation integrity verification failed: {value}")),
    }
}

fn map_governed(value: StableError) -> StableError {
    if value.code.starts_with("DEVICE_IO_") {
        StableError::new("REPLICATION_IO", value.to_string())
    } else {
        value
    }
}
