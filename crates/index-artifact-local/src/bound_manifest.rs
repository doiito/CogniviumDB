//! One identity parser shared by export and exclusively held reclamation.
use cognivium_common::ResourceBudget;

use crate::{memory::ArtifactLoadReservation, *};

pub(crate) struct BoundManifest {
    pub(crate) manifest: ArtifactManifest,
    pub(crate) encoded_bytes: usize,
    pub(crate) encoded_digest: Digest,
    pub(crate) _memory: ArtifactLoadReservation,
}

#[derive(Clone, Copy)]
pub(crate) enum ManifestBinding<'a> {
    Digest(&'a Digest),
    Seed(&'a ArtifactManifestSeed),
}

impl ManifestBinding<'_> {
    pub(crate) fn validate(self) -> Result<()> {
        match self {
            Self::Digest(digest) => validate_digest(digest),
            Self::Seed(seed) => {
                validate_key(&seed.key)?;
                validate_digest(&seed.descriptor_digest)?;
                validate_digest(&seed.config_digest)?;
                if seed.format.major == 0
                    || seed.watermark.schema_generation.0 == 0
                    || seed.watermark.policy_generation.0 == 0
                    || seed.watermark.delta_seq < seed.watermark.base_seq
                {
                    return Err(error(
                        "INVALID_ARTIFACT_SEED",
                        "publication seed is invalid",
                    ));
                }
                Ok(())
            }
        }
    }
}

pub(crate) fn load(
    store: &LocalArtifactStore,
    directory: &Path,
    key: &ArtifactKey,
    expected: &Digest,
    budget: Option<&mut ResourceBudget>,
) -> Result<BoundManifest> {
    let operation = io::OperationIo {
        governor: &store.device_io,
        context: store.io_context(),
        deadline: budget.as_ref().map(|budget| budget.deadline()),
    };
    load_with_operation(store, directory, key, expected, budget, operation)
}

pub(crate) fn load_with_operation(
    store: &LocalArtifactStore,
    directory: &Path,
    key: &ArtifactKey,
    expected: &Digest,
    budget: Option<&mut ResourceBudget>,
    operation: io::OperationIo<'_>,
) -> Result<BoundManifest> {
    load_with_binding(
        store,
        directory,
        key,
        ManifestBinding::Digest(expected),
        budget,
        operation,
    )
}

pub(crate) fn load_with_binding(
    store: &LocalArtifactStore,
    directory: &Path,
    key: &ArtifactKey,
    binding: ManifestBinding<'_>,
    mut budget: Option<&mut ResourceBudget>,
    operation: io::OperationIo<'_>,
) -> Result<BoundManifest> {
    binding.validate()?;
    let deadline = operation.deadline;
    let context = operation.context;
    let path = directory.join(MANIFEST_FILE);
    let observed = io::metadata_with_deadline(operation.governor, context, deadline, || {
        fs::symlink_metadata(&path)
    })?;
    if observed.file_type().is_symlink()
        || !observed.is_file()
        || observed.len() > MAX_MANIFEST_BYTES as u64
    {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact manifest type or length exceeds limit",
        ));
    }
    let encoded_bytes = usize::try_from(observed.len())
        .map_err(|_| error("ARTIFACT_LIMIT", "artifact manifest exceeds address space"))?;
    let memory = store
        .load_memory
        .reserve_manifest(memory::manifest_working_charge(encoded_bytes)?)?;
    if let Some(budget) = budget.as_mut() {
        budget.consume_io(
            observed
                .len()
                .checked_add(1)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "manifest probe length overflows"))?,
        )?;
    }
    let bytes = io::read_manifest_accounted(
        &path,
        &observed,
        operation.governor,
        context,
        &memory,
        deadline,
    )?;
    let manifest: ArtifactManifest = serde_json::from_slice(&bytes)
        .map_err(|value| error("ARTIFACT_CORRUPT", value.to_string()))?;
    if manifest.body.files.is_empty() || manifest.body.files.len() > MAX_ARTIFACT_FILES {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact file count is outside the allowed range",
        ));
    }
    for digest in [
        &manifest.manifest_digest,
        &manifest.body.seed.descriptor_digest,
        &manifest.body.seed.config_digest,
    ] {
        validate_digest(digest).map_err(|value| error("ARTIFACT_CORRUPT", value.message))?;
    }
    if manifest.body.total_bytes > store.max_generation_bytes {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact generation exceeds limit",
        ));
    }
    let body_bytes = serde_json::to_vec(&manifest.body).map_err(json_error)?;
    if Digest::blake3(&body_bytes) != manifest.manifest_digest || &manifest.body.seed.key != key {
        return Err(error(
            "ARTIFACT_CORRUPT",
            "artifact manifest identity or digest mismatch",
        ));
    }
    match binding {
        ManifestBinding::Digest(expected) if expected != &manifest.manifest_digest => {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact manifest digest mismatch",
            ));
        }
        ManifestBinding::Seed(expected) if expected != &manifest.body.seed => {
            return Err(error(
                "ARTIFACT_PUBLICATION_CONFLICT",
                "existing publication differs from the complete frozen seed",
            ));
        }
        _ => {}
    }
    let mut total = 0_u64;
    for (name, file) in &manifest.body.files {
        validate_filename(name)?;
        validate_digest(&file.digest)?;
        if file.bytes > store.max_file_bytes {
            return Err(error("ARTIFACT_CORRUPT", "artifact file exceeds limit"));
        }
        total = total
            .checked_add(file.bytes)
            .ok_or_else(|| error("ARTIFACT_CORRUPT", "artifact size overflow"))?;
    }
    if total != manifest.body.total_bytes {
        return Err(error("ARTIFACT_CORRUPT", "artifact total size mismatch"));
    }
    if let Some(budget) = budget {
        budget.check_deadline()?;
    }
    Ok(BoundManifest {
        manifest,
        encoded_bytes,
        encoded_digest: Digest::blake3(&bytes),
        _memory: memory,
    })
}
