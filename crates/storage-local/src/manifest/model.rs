use cognivium_common::Digest;
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};

pub(crate) const CURRENT_FORMAT_VERSION: u16 = 6;
pub(crate) const TYPED_PROJECTION_CONTRACT_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FileRole {
    Base,
    DeltaRun,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FileFormat {
    LegacyJsonV1,
    ColumnarV2,
    DeltaRunV1,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct TypedProjectionBinding {
    pub contract_version: u16,
    pub registry_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileBinding {
    pub file_id: String,
    pub name: String,
    pub role: FileRole,
    pub file_format: FileFormat,
    pub bytes: u64,
    pub digest: Digest,
    pub crc32: u32,
    pub row_count: u64,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub typed_projection: Option<TypedProjectionBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct BaseBinding {
    pub file: FileBinding,
    pub min_resource_id: Option<ResourceId>,
    pub max_resource_id: Option<ResourceId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunBinding {
    pub file: FileBinding,
    pub level: u8,
    pub coverage_start: CommitSeq,
    pub coverage_end: CommitSeq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    pub format_version: u16,
    pub generation: u64,
    pub base_watermark: CommitSeq,
    pub durable_delta_watermark: CommitSeq,
    pub bases: Vec<BaseBinding>,
    pub runs: Vec<RunBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_watermarks:
        Option<Vec<cognivium_common::range_watermark::WatermarkBand<ResourceId, CommitSeq>>>,
}

impl Manifest {
    pub const fn empty() -> Self {
        Self {
            format_version: 4,
            generation: 0,
            base_watermark: CommitSeq(0),
            durable_delta_watermark: CommitSeq(0),
            bases: Vec::new(),
            runs: Vec::new(),
            range_watermarks: None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestV3 {
    pub format_version: u16,
    pub generation: u64,
    pub base_watermark: CommitSeq,
    pub durable_delta_watermark: CommitSeq,
    pub base: Option<FileBinding>,
    pub runs: Vec<RunBinding>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct LegacyManifest {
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

#[derive(Debug, Deserialize)]
pub(crate) struct LegacyVersion {
    pub commit_seq: CommitSeq,
    pub type_url: String,
    pub schema_version: u32,
    pub operation: cognivium_storage_api::MutationOperation,
    pub payload: Vec<u8>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct LegacySegment {
    pub magic: String,
    pub commit_seq: CommitSeq,
    pub versions: std::collections::BTreeMap<ResourceId, Vec<LegacyVersion>>,
}
