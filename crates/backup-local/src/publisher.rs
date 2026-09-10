use crate::{
    BackupFile, BackupManifest, BackupPlan, MANIFEST, TEMPORARY, corrupt,
    faults::{FaultPoint as P, Hooks},
    io_error, limit, paths,
};
use cognivium_common::{
    Result, StableError,
    stream_io::{blake3_copy_exact, blake3_read_exact},
};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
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
    publish_inner(
        plan,
        output,
        commit_seq,
        created_at,
        validate,
        Hooks::default(),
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
    publish_inner(
        plan,
        output,
        commit_seq,
        created_at,
        validate,
        Hooks { controller },
    )
}

fn publish_inner(
    plan: BackupPlan,
    output: &Path,
    commit_seq: u64,
    created_at: i64,
    validate: impl FnOnce(&Path) -> Result<()>,
    hooks: Hooks,
) -> Result<BackupManifest> {
    plan.limits.validate()?;
    if plan.sources.is_empty() {
        return Err(corrupt("empty backup plan"));
    }
    let parent = paths::parent(output)?;
    paths::directory_chain(parent)?;
    let directories = paths::directories(plan.sources.keys(), &plan.limits)?;
    // Preflight exact encoded size with fixed-width placeholder digests, before creating output.
    let provisional = BackupManifest {
        format_version: 1,
        commit_seq,
        created_at,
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
    drop(provisional);
    for source in plan.sources.values() {
        if paths::regular(&source.source)?
            .metadata()
            .map_err(io_error)?
            .len()
            != source.bytes
        {
            return Err(corrupt("backup source changed length before copying"));
        }
    }
    fs::create_dir(output).map_err(|e| {
        if e.kind() == io::ErrorKind::AlreadyExists {
            StableError::new(
                "BACKUP_EXISTS",
                "backup output already exists; use a new destination",
            )
        } else {
            io_error(e)
        }
    })?;
    hooks.hit(P::RootCreated)?;
    for directory in &directories {
        fs::create_dir(output.join(directory)).map_err(io_error)?;
        hooks.hit(P::DirectoryCreated)?;
    }
    let mut files = BTreeMap::new();
    for (name, source) in plan.sources {
        let mut input = paths::regular(&source.source)?;
        if input.metadata().map_err(io_error)?.len() != source.bytes {
            return Err(corrupt("backup source length changed"));
        }
        let mut target = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(output.join(&name))
            .map_err(io_error)?;
        hooks.hit(P::FileCreated)?;
        let copied = blake3_copy_exact(&mut input, &mut target, source.bytes).map_err(io_error)?;
        if source
            .expected_digest
            .as_ref()
            .is_some_and(|expected| expected != &copied.digest)
        {
            return Err(corrupt("backup source digest mismatch"));
        }
        hooks.hit(P::FileCopied)?;
        target.sync_all().map_err(io_error)?;
        hooks.hit(P::FileSynced)?;
        target.seek(SeekFrom::Start(0)).map_err(io_error)?;
        if blake3_read_exact(&mut target, copied.bytes).map_err(io_error)? != copied.digest {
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
        paths::sync(&output.join(directory))?;
        hooks.hit(P::DirectorySynced)?;
    }
    paths::sync(output)?;
    hooks.hit(P::RootPrepared)?;
    paths::sync(parent)?;
    hooks.hit(P::ParentPrepared)?;
    let manifest = BackupManifest {
        format_version: 1,
        commit_seq,
        created_at,
        files,
    };
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output.join(TEMPORARY))
        .map_err(io_error)?;
    hooks.hit(P::ManifestCreated)?;
    let mut buffered = BufWriter::with_capacity(64 * 1024, &mut file);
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
    file.sync_all().map_err(io_error)?;
    hooks.hit(P::ManifestSynced)?;
    fs::rename(output.join(TEMPORARY), output.join(MANIFEST)).map_err(io_error)?;
    hooks.hit(P::ManifestRenamed)?;
    paths::sync(output)?;
    hooks.hit(P::RootSynced)?;
    paths::sync(parent)?;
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
