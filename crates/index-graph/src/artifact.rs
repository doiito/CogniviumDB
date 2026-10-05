use std::collections::BTreeSet;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::{ArtifactSnapshot, IndexIntegrityDepth, IndexScrubReport};

use crate::{EDGE_FILE, META_FILE, TOPOLOGY_FILE};

const REQUIRED_FILES: [&str; 3] = [META_FILE, EDGE_FILE, TOPOLOGY_FILE];

pub(crate) fn validate(snapshot: &ArtifactSnapshot) -> Result<u64> {
    let total = validate_shape(snapshot)?;
    for name in REQUIRED_FILES {
        validate_file(snapshot, name)?;
    }
    Ok(total)
}

pub(crate) fn scrub(
    snapshot: &ArtifactSnapshot,
    entries: u64,
    budget: &mut ResourceBudget,
) -> Result<IndexScrubReport> {
    let total = validate_shape(snapshot)?;
    budget.ensure_io(total)?;
    for name in REQUIRED_FILES {
        let bytes = snapshot
            .files
            .get(name)
            .ok_or_else(|| corrupt("graph artifact scrub file is missing"))?;
        budget.consume_io(
            u64::try_from(bytes.len())
                .map_err(|_| corrupt("graph artifact scrub length exceeds u64"))?,
        )?;
        validate_file(snapshot, name)?;
    }
    Ok(IndexScrubReport {
        depth: IndexIntegrityDepth::FullArtifact,
        checked_files: u32::try_from(REQUIRED_FILES.len())
            .map_err(|_| corrupt("graph artifact file count exceeds u32"))?,
        checked_entries: entries,
        checked_pages: 0,
        checked_bytes: total,
    })
}

fn validate_shape(snapshot: &ArtifactSnapshot) -> Result<u64> {
    let body = serde_json::to_vec(&snapshot.manifest.body).map_err(|error| {
        corrupt(format!(
            "graph artifact Manifest cannot be encoded: {error}"
        ))
    })?;
    if Digest::blake3(&body) != snapshot.manifest.manifest_digest {
        return Err(corrupt("graph artifact Manifest digest is invalid"));
    }
    let required = REQUIRED_FILES
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    if snapshot.files.keys().cloned().collect::<BTreeSet<_>>() != required
        || snapshot
            .manifest
            .body
            .files
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>()
            != required
    {
        return Err(corrupt("graph artifact file set is invalid"));
    }
    let total = REQUIRED_FILES.into_iter().try_fold(0_u64, |total, name| {
        let bytes = snapshot
            .files
            .get(name)
            .ok_or_else(|| corrupt("graph artifact file is missing"))?;
        let length = u64::try_from(bytes.len())
            .map_err(|_| corrupt("graph artifact file length exceeds u64"))?;
        let declared = snapshot
            .manifest
            .body
            .files
            .get(name)
            .ok_or_else(|| corrupt("graph artifact Manifest file is missing"))?;
        if declared.bytes != length {
            return Err(corrupt(
                "graph artifact file length differs from its Manifest",
            ));
        }
        total
            .checked_add(length)
            .ok_or_else(|| corrupt("graph artifact total byte count overflows"))
    })?;
    if total != snapshot.manifest.body.total_bytes {
        return Err(corrupt(
            "graph artifact total bytes differ from the Manifest",
        ));
    }
    Ok(total)
}

fn validate_file(snapshot: &ArtifactSnapshot, name: &str) -> Result<()> {
    let bytes = snapshot
        .files
        .get(name)
        .ok_or_else(|| corrupt("graph artifact file is missing"))?;
    let declared = snapshot
        .manifest
        .body
        .files
        .get(name)
        .ok_or_else(|| corrupt("graph artifact Manifest file is missing"))?;
    if Digest::blake3(bytes) != declared.digest {
        return Err(corrupt("graph artifact file digest is invalid"));
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_INDEX_CORRUPT", message)
}
