use crate::{
    BACKUP_FORMAT_V1, BACKUP_FORMAT_V2, BackupFile, BackupIo, BackupManifest, BackupPlan, MANIFEST,
    TEMPORARY,
    capacity::BackupCapacityPlan,
    corrupt,
    faults::{FaultPoint as P, Hooks},
    governed_io_error, io_error, limit, paths,
    pinned_inputs::PinnedSources,
};
use cognivium_common::{
    Result, StableError,
    stream_io::{blake3_copy_exact, blake3_read_exact},
};
use cognivium_resource_governor::{
    IoContext, filesystem_capacity,
    stream_io::{GovernedReader, GovernedWriter, metadata_operation, metadata_result_operation},
};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufWriter, Seek, SeekFrom, Write},
    path::Path,
};

/// `validate` must prove the embedder's snapshot semantics before publishing the marker.
pub fn publish(
    plan: BackupPlan,
    output: &Path,
    commit_seq: u64,
    created_at: i64,
    validate: impl FnOnce(&Path) -> Result<()>,
) -> Result<BackupManifest> {
    let governor = crate::default_governor()?;
    let io = BackupIo::shared(governor, IoContext::bulk());
    publish_with_io(plan, output, commit_seq, created_at, &io, validate)
}

pub fn publish_with_io(
    plan: BackupPlan,
    output: &Path,
    commit_seq: u64,
    created_at: i64,
    io: &BackupIo,
    validate: impl FnOnce(&Path) -> Result<()>,
) -> Result<BackupManifest> {
    publish_inner(
        plan,
        output,
        commit_seq,
        created_at,
        validate,
        Hooks::default(),
        io,
    )
}
#[cfg(any(test, feature = "fault-injection"))]
pub fn publish_with_faults(
    plan: BackupPlan,
    output: &Path,
    commit_seq: u64,
    created_at: i64,
    validate: impl FnOnce(&Path) -> Result<()>,
    controller: crate::FaultController,
) -> Result<BackupManifest> {
    let governor = crate::default_governor()?;
    let io = BackupIo::shared(governor, IoContext::bulk());
    publish_with_faults_and_io(
        plan, output, commit_seq, created_at, &io, validate, controller,
    )
}

#[cfg(any(test, feature = "fault-injection"))]
pub fn publish_with_faults_and_io(
    plan: BackupPlan,
    output: &Path,
    commit_seq: u64,
    created_at: i64,
    io: &BackupIo,
    validate: impl FnOnce(&Path) -> Result<()>,
    controller: crate::FaultController,
) -> Result<BackupManifest> {
    publish_inner(
        plan,
        output,
        commit_seq,
        created_at,
        validate,
        Hooks { controller },
        io,
    )
}

fn publish_inner(
    plan: BackupPlan,
    output: &Path,
    commit_seq: u64,
    created_at: i64,
    validate: impl FnOnce(&Path) -> Result<()>,
    hooks: Hooks,
    io: &BackupIo,
) -> Result<BackupManifest> {
    let source_io = io.source();
    let destination_io = io.destination();
    let context = io.context();
    plan.limits.validate()?;
    if plan.sources.is_empty() {
        return Err(corrupt("empty backup plan"));
    }
    // The sources map is consumed below; owners must survive until copying,
    // readback, semantic validation and final durable publication all finish.
    let _source_owners = plan.source_owners;
    let mut pinned_inputs = plan.pinned_sources;
    let source_bindings = plan.source_io_bindings;
    if let Some(inputs) = &mut pinned_inputs {
        inputs.sort();
    }
    let parent = paths::parent(output)?;
    paths::directory_chain(parent)?;
    match fs::symlink_metadata(output) {
        Ok(_) => {
            return Err(StableError::new(
                "BACKUP_EXISTS",
                "backup output already exists; use a new destination",
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error(error)),
    }
    let directories = paths::directories(plan.sources.keys(), &plan.limits)?;
    // Preflight exact encoded size with fixed-width placeholder digests, before creating output.
    let provisional = BackupManifest {
        format_version: if plan.hook_trust_snapshot_digest.is_some() {
            BACKUP_FORMAT_V2
        } else {
            BACKUP_FORMAT_V1
        },
        commit_seq,
        created_at,
        hook_trust_snapshot_digest: plan.hook_trust_snapshot_digest.clone(),
        encrypted_replication: plan.encrypted_replication.clone(),
        files: plan
            .sources
            .iter()
            .map(|(name, source)| {
                (
                    name.clone(),
                    BackupFile {
                        bytes: source.bytes,
                        blake3: "0".repeat(64),
                    },
                )
            })
            .collect(),
    };
    provisional.validate(&plan.limits)?;
    let mut budget = BoundedWriter {
        inner: io::sink(),
        remaining: plan.limits.max_manifest_bytes,
    };
    serde_json::to_writer_pretty(&mut budget, &provisional).map_err(|e| limit(e.to_string()))?;
    let exact_manifest_bytes = plan.limits.max_manifest_bytes - budget.remaining;
    drop(provisional);
    for (name, source) in &plan.sources {
        let member_io =
            crate::source_io::SourceIoBindings::select(source_bindings.as_ref(), name, source_io)?;
        PinnedSources::verify_length(pinned_inputs.as_ref(), name, source, &member_io, context)?;
    }
    let filesystem =
        metadata_result_operation(destination_io, context, || filesystem_capacity(parent))?;
    let capacity_plan = BackupCapacityPlan::new(
        plan.sources.values().map(|source| source.bytes),
        directories.len(),
        exact_manifest_bytes,
        filesystem.allocation_unit_bytes,
    )?;
    let _capacity = destination_io.reserve_capacity(
        filesystem.available_bytes,
        capacity_plan.requested_bytes,
        io.capacity_emergency_reserve_bytes(),
    )?;
    metadata_result_operation(destination_io, context, || {
        paths::create_directory(output).map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                StableError::new(
                    "BACKUP_EXISTS",
                    "backup output already exists; use a new destination",
                )
            } else {
                io_error(error)
            }
        })
    })?;
    hooks.hit(P::RootCreated)?;
    for directory in &directories {
        metadata_operation(destination_io, context, || {
            paths::create_directory(&output.join(directory))
        })
        .map_err(governed_io_error)?;
        hooks.hit(P::DirectoryCreated)?;
    }
    let mut files = BTreeMap::new();
    for (name, source) in plan.sources {
        let member_io =
            crate::source_io::SourceIoBindings::select(source_bindings.as_ref(), &name, source_io)?;
        let mut input =
            PinnedSources::open(pinned_inputs.as_ref(), &name, &source, &member_io, context)?;
        let mut target = paths::create_file(&output.join(&name)).map_err(io_error)?;
        hooks.hit(P::FileCreated)?;
        let copied = {
            let mut input = GovernedReader::new(&mut input, member_io, context);
            let mut output = GovernedWriter::new(&mut target, destination_io.clone(), context);
            blake3_copy_exact(&mut input, &mut output, source.bytes).map_err(io_error)?
        };
        if source
            .expected_digest
            .as_ref()
            .is_some_and(|expected| expected != &copied.digest)
        {
            return Err(corrupt("backup source digest mismatch"));
        }
        hooks.hit(P::FileCopied)?;
        metadata_operation(destination_io, context, || target.sync_all())
            .map_err(governed_io_error)?;
        hooks.hit(P::FileSynced)?;
        target.seek(SeekFrom::Start(0)).map_err(io_error)?;
        let readback = {
            let mut reader = GovernedReader::new(&mut target, destination_io.clone(), context);
            blake3_read_exact(&mut reader, copied.bytes).map_err(io_error)?
        };
        if readback != copied.digest {
            return Err(corrupt("backup target readback digest mismatch"));
        }
        hooks.hit(P::FileVerified)?;
        files.insert(
            name,
            BackupFile {
                bytes: copied.bytes,
                blake3: copied.digest.value,
            },
        );
    }
    validate(output)?;
    hooks.hit(P::Validated)?;
    // Reverse lexical order puts every descendant before its ancestor.
    for directory in directories.iter().rev() {
        paths::sync(&output.join(directory), destination_io, context)?;
        hooks.hit(P::DirectorySynced)?;
    }
    paths::sync(output, destination_io, context)?;
    hooks.hit(P::RootPrepared)?;
    paths::sync(parent, destination_io, context)?;
    hooks.hit(P::ParentPrepared)?;
    let manifest = BackupManifest {
        format_version: if plan.hook_trust_snapshot_digest.is_some() {
            BACKUP_FORMAT_V2
        } else {
            BACKUP_FORMAT_V1
        },
        commit_seq,
        created_at,
        hook_trust_snapshot_digest: plan.hook_trust_snapshot_digest,
        encrypted_replication: plan.encrypted_replication,
        files,
    };
    let mut file = paths::create_file(&output.join(TEMPORARY)).map_err(io_error)?;
    hooks.hit(P::ManifestCreated)?;
    let governed = GovernedWriter::new(&mut file, destination_io.clone(), context);
    let mut buffered = BufWriter::with_capacity(64 * 1024, governed);
    serde_json::to_writer_pretty(
        &mut BoundedWriter {
            inner: &mut buffered,
            remaining: plan.limits.max_manifest_bytes,
        },
        &manifest,
    )
    .map_err(|e| StableError::new("BACKUP_MANIFEST_WRITE", e.to_string()))?;
    buffered.flush().map_err(io_error)?;
    drop(buffered);
    hooks.hit(P::ManifestWritten)?;
    metadata_operation(destination_io, context, || file.sync_all()).map_err(governed_io_error)?;
    hooks.hit(P::ManifestSynced)?;
    metadata_operation(destination_io, context, || {
        fs::rename(output.join(TEMPORARY), output.join(MANIFEST))
    })
    .map_err(governed_io_error)?;
    hooks.hit(P::ManifestRenamed)?;
    paths::sync(output, destination_io, context)?;
    hooks.hit(P::RootSynced)?;
    paths::sync(parent, destination_io, context)?;
    hooks.hit(P::ParentSynced)?;
    Ok(manifest)
}

struct BoundedWriter<W> {
    inner: W,
    remaining: usize,
}
impl<W: Write> Write for BoundedWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("backup manifest byte limit"));
        }
        let count = self.inner.write(bytes)?;
        self.remaining -= count;
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
