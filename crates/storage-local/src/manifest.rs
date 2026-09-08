use std::fs;
use std::path::{Path, PathBuf};

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow, RowOperation, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};

const LEGACY_MAGIC: &str = "COGNIVIUM-BASE-1";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Manifest {
    pub format_version: u16,
    pub generation: u64,
    pub commit_seq: CommitSeq,
    pub segment: String,
    pub bytes: u64,
    pub digest: Digest,
    pub crc32: u32,
    #[serde(default)]
    pub row_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LegacyVersion {
    commit_seq: CommitSeq,
    type_url: String,
    schema_version: u32,
    operation: cognivium_storage_api::MutationOperation,
    payload: Vec<u8>,
}

#[derive(Debug, Serialize, Deserialize)]
struct LegacySegment {
    magic: String,
    commit_seq: CommitSeq,
    versions: std::collections::BTreeMap<ResourceId, Vec<LegacyVersion>>,
}

pub(crate) struct OpenedManifest {
    pub manifest: Manifest,
    pub reader: SegmentReader,
}

pub(crate) fn open(directory: &Path, limits: &ColumnarLimits) -> Result<Option<OpenedManifest>> {
    let manifest_path = directory.join("MANIFEST.json");
    if !manifest_path.exists() {
        return Ok(None);
    }
    require_regular_file(&manifest_path)?;
    let manifest: Manifest =
        serde_json::from_slice(&fs::read(&manifest_path).map_err(io_error)?).map_err(json_error)?;
    if !matches!(manifest.format_version, 1 | 2) {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "unsupported storage manifest",
        ));
    }
    validate_name(&manifest.segment)?;
    let path = directory.join(&manifest.segment);
    require_regular_file(&path)?;
    let metadata = fs::metadata(&path).map_err(io_error)?;
    if metadata.len() != manifest.bytes
        || metadata.len() > u64::try_from(limits.max_segment_bytes).unwrap_or(u64::MAX)
    {
        return Err(corrupt("checkpoint size is invalid"));
    }
    let bytes = fs::read(path).map_err(io_error)?;
    if Digest::blake3(&bytes) != manifest.digest || crc32fast::hash(&bytes) != manifest.crc32 {
        return Err(corrupt("checkpoint checksum mismatch"));
    }
    let reader = if manifest.format_version == 1 {
        open_legacy(&bytes, &manifest, limits)?
    } else {
        let reader = SegmentReader::open(bytes, limits.clone())?;
        validate_v2_reader(&reader, &manifest)?;
        reader
    };
    Ok(Some(OpenedManifest { manifest, reader }))
}

fn open_legacy(
    bytes: &[u8],
    manifest: &Manifest,
    limits: &ColumnarLimits,
) -> Result<SegmentReader> {
    let segment: LegacySegment = serde_json::from_slice(bytes).map_err(json_error)?;
    if segment.magic != LEGACY_MAGIC || segment.commit_seq != manifest.commit_seq {
        return Err(corrupt("legacy checkpoint header does not match manifest"));
    }
    let mut rows = Vec::new();
    for (id, versions) in segment.versions {
        for version in versions {
            if version.commit_seq > manifest.commit_seq {
                return Err(corrupt("legacy checkpoint contains a future row"));
            }
            let operation = match version.operation {
                cognivium_storage_api::MutationOperation::Put => RowOperation::Put,
                cognivium_storage_api::MutationOperation::Delete => RowOperation::Delete,
            };
            rows.push(PhysicalRow {
                resource_id: id.clone(),
                commit_seq: version.commit_seq,
                type_url: version.type_url,
                schema_version: version.schema_version,
                operation,
                payload: if operation == RowOperation::Delete {
                    Vec::new()
                } else {
                    version.payload
                },
            });
        }
    }
    SegmentReader::build(rows, limits.clone()).map(|(_, reader)| reader)
}

fn validate_v2_reader(reader: &SegmentReader, manifest: &Manifest) -> Result<()> {
    if u64::try_from(reader.row_count()).ok() != Some(manifest.row_count)
        || reader.max_commit() > manifest.commit_seq
        || reader.row_count() > 0 && reader.min_commit() > reader.max_commit()
    {
        return Err(corrupt(
            "columnar checkpoint metadata does not match manifest",
        ));
    }
    reader.verify()
}

pub(crate) fn encode(manifest: &Manifest) -> Result<Vec<u8>> {
    serde_json::to_vec_pretty(manifest).map_err(json_error)
}

pub(crate) fn active_files(directory: &Path) -> Result<Vec<PathBuf>> {
    let manifest_path = directory.join("MANIFEST.json");
    if !manifest_path.exists() {
        return Ok(Vec::new());
    }
    require_regular_file(&manifest_path)?;
    let manifest: Manifest =
        serde_json::from_slice(&fs::read(&manifest_path).map_err(io_error)?).map_err(json_error)?;
    validate_name(&manifest.segment)?;
    let segment = directory.join(manifest.segment);
    require_regular_file(&segment)?;
    Ok(vec![manifest_path, segment])
}

fn validate_name(name: &str) -> Result<()> {
    let path = Path::new(name);
    if name.is_empty()
        || path.components().count() != 1
        || path.file_name().and_then(|value| value.to_str()) != Some(name)
    {
        return Err(corrupt("storage manifest contains an unsafe segment name"));
    }
    Ok(())
}

fn require_regular_file(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.file_type().is_file() {
        return Err(corrupt("storage manifest references a non-regular file"));
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

pub(crate) fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("SERIALIZATION_ERROR", error.to_string())
}
