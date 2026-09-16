use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

use cognivium_common::{Digest, Result, StableError, io_errors::stable_io_error as map_io_error};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter, FormatVersion,
    TrackedArtifactBuildWorkspace,
};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

use crate::format_v2::envelope::FileKind;
use crate::format_v2::file::V2FilePlan;

const CONTROL_SCHEMA: u16 = 1;
const MAX_CONTROL_BYTES: usize = 16 * 1024 * 1024;
const CHECKSUM_DOMAIN: &[u8] = b"cognivium.graph-analytics.v2-checksums.v1\0";

const META_FILE: &str = "analytics.meta.json";
const VERTICES_FILE: &str = "vertices.bin";
const TOPOLOGY_FILE: &str = "topology.bin";
const SCORES_FILE: &str = "scores.bin";
const MEMBERSHIPS_FILE: &str = "memberships.bin";

const DATA_FILES: [&str; 4] = [VERTICES_FILE, TOPOLOGY_FILE, SCORES_FILE, MEMBERSHIPS_FILE];

const INVENTORY_FILES: [&str; 5] = [
    META_FILE,
    VERTICES_FILE,
    TOPOLOGY_FILE,
    SCORES_FILE,
    MEMBERSHIPS_FILE,
];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct FinalFileControl {
    pub(crate) kind: String,
    pub(crate) bytes: u64,
    pub(crate) records: u64,
    pub(crate) pages: u64,
    pub(crate) root_bytes: u64,
    pub(crate) decoded_page_bytes: u64,
    pub(crate) file_digest: Digest,
    pub(crate) root_digest: Digest,
    pub(crate) content_digest: Digest,
}

impl FinalFileControl {
    pub(crate) fn from_readback(
        name: &str,
        file: &ArtifactFile,
        plan: V2FilePlan,
        content_digest: [u8; 32],
    ) -> Result<Self> {
        let expected_kind = kind_for_name(name)?;
        if plan.header.spec.kind != expected_kind
            || plan.file_bytes != file.bytes
            || plan.header.layout.root_decoded_bytes == 0
            || plan.header.layout.page_count == 0
            || plan.root_digest == [0; 32]
            || content_digest == [0; 32]
        {
            return Err(corrupt(
                "final file readback differs from its control identity",
            ));
        }
        let output = Self {
            kind: kind_name(expected_kind).to_owned(),
            bytes: file.bytes,
            records: plan.header.layout.record_count,
            pages: plan.header.layout.page_count,
            root_bytes: plan.header.layout.root_decoded_bytes,
            decoded_page_bytes: plan.header.layout.total_decoded_page_bytes,
            file_digest: file.digest.clone(),
            root_digest: Digest::from_blake3_bytes(plan.root_digest),
            content_digest: Digest::from_blake3_bytes(content_digest),
        };
        output.validate(name)?;
        Ok(output)
    }

    fn validate(&self, name: &str) -> Result<()> {
        let expected_kind = kind_for_name(name)?;
        if self.kind != kind_name(expected_kind)
            || self.bytes == 0
            || self.pages == 0
            || self.root_bytes == 0
            || self.decoded_page_bytes < self.root_bytes
            || !canonical_blake3(&self.file_digest)
            || !canonical_blake3(&self.root_digest)
            || !canonical_blake3(&self.content_digest)
        {
            return Err(corrupt("final file control is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobControl {
    pub(crate) job_id: String,
    pub(crate) algorithm: String,
    pub(crate) config_digest: Digest,
    pub(crate) output_file: String,
    pub(crate) output_rows: u64,
    pub(crate) iterations: u64,
    pub(crate) converged: bool,
    pub(crate) approximate: bool,
    pub(crate) processed_vertices: u64,
    pub(crate) processed_edges: u64,
    pub(crate) graph_io_units: u64,
    pub(crate) graph_decoded_bytes: u64,
    pub(crate) graph_decoded_edges: u64,
    pub(crate) scratch_peak_bytes: u64,
    pub(crate) levels: u32,
    pub(crate) initial_runs: u64,
    pub(crate) merge_passes: u64,
}

impl JobControl {
    fn validate(&self) -> Result<()> {
        if self.job_id.is_empty()
            || self.job_id.len() > 128
            || self.algorithm.is_empty()
            || self.algorithm.len() > 64
            || !canonical_blake3(&self.config_digest)
            || !matches!(self.output_file.as_str(), SCORES_FILE | MEMBERSHIPS_FILE)
            || self.iterations > u64::from(u32::MAX)
            || (!self.converged && self.iterations == 0)
        {
            return Err(corrupt("job control is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArtifactMetadataV2 {
    pub(crate) schema: u16,
    pub(crate) format: FormatVersion,
    pub(crate) provider: ProviderId,
    pub(crate) descriptor_digest: Digest,
    pub(crate) config_digest: Digest,
    pub(crate) source_generation: u64,
    pub(crate) source_snapshot: u64,
    pub(crate) projection_digest: Option<Digest>,
    pub(crate) vertices: u64,
    pub(crate) edges: u64,
    pub(crate) result_rows: u64,
    pub(crate) topology_proof_digest: Digest,
    pub(crate) files: BTreeMap<String, FinalFileControl>,
    pub(crate) jobs: Vec<JobControl>,
}

impl ArtifactMetadataV2 {
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        encode_json(self)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        bounded(bytes)?;
        let value: Self = serde_json::from_slice(bytes).map_err(json_error)?;
        value.validate()?;
        if encode_json(&value)? != bytes {
            return Err(corrupt("graph metadata JSON is not canonical"));
        }
        Ok(value)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.schema != CONTROL_SCHEMA
            || self.format != (FormatVersion { major: 2, minor: 0 })
            || self.provider.as_str().is_empty()
            || !canonical_blake3(&self.descriptor_digest)
            || !canonical_blake3(&self.config_digest)
            || self.source_generation == 0
            || self
                .projection_digest
                .as_ref()
                .is_some_and(|digest| !canonical_blake3(digest))
            || !canonical_blake3(&self.topology_proof_digest)
            || self.vertices > u64::from(u32::MAX)
        {
            return Err(corrupt("graph metadata binding is invalid"));
        }
        exact_keys(&self.files, &DATA_FILES, "metadata data-file")?;
        for (name, file) in &self.files {
            file.validate(name)?;
        }
        let vertex = &self.files[VERTICES_FILE];
        let topology = &self.files[TOPOLOGY_FILE];
        let scores = &self.files[SCORES_FILE];
        let memberships = &self.files[MEMBERSHIPS_FILE];
        if vertex.records != self.vertices
            || topology.records
                != self
                    .edges
                    .checked_mul(2)
                    .ok_or_else(|| corrupt("graph metadata topology record count overflows"))?
            || scores
                .records
                .checked_add(memberships.records)
                .is_none_or(|rows| rows != self.result_rows)
        {
            return Err(corrupt("graph metadata record totals disagree"));
        }
        let mut prior: Option<&str> = None;
        let mut rows = 0_u64;
        for job in &self.jobs {
            job.validate()?;
            if prior.is_some_and(|value| canonical_text_cmp(value, &job.job_id).is_ge()) {
                return Err(corrupt("graph metadata jobs are not canonical and unique"));
            }
            prior = Some(&job.job_id);
            rows = rows
                .checked_add(job.output_rows)
                .ok_or_else(|| corrupt("graph metadata job row total overflows"))?;
        }
        if rows != self.result_rows {
            return Err(corrupt(
                "graph metadata job rows disagree with result files",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FinalControlReceipt {
    pub(crate) metadata: ArtifactFile,
    pub(crate) checksums: ArtifactFile,
    pub(crate) checked_bytes: u64,
    pub(crate) verification_digest: Digest,
}

pub(crate) fn write_control_files(
    metadata: &ArtifactMetadataV2,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
) -> Result<FinalControlReceipt> {
    metadata.validate()?;
    for name in DATA_FILES {
        let expected = workspace
            .final_file(name)
            .ok_or_else(|| contract("metadata was finalized before all data files"))?;
        let control = metadata
            .files
            .get(name)
            .ok_or_else(|| contract("metadata data-file control is absent"))?;
        if control.bytes != expected.bytes || control.file_digest != expected.digest {
            return Err(contract(
                "metadata data-file control differs from workspace output",
            ));
        }
    }

    let metadata_bytes = metadata.encode()?;
    let mut metadata_emitter = ControlBytesEmitter::new(metadata_bytes.clone())?;
    let metadata_file = workspace.write_final(META_FILE, &mut metadata_emitter)?;
    let reopened_metadata = read_control(workspace, META_FILE)?;
    if reopened_metadata != metadata_bytes
        || ArtifactMetadataV2::decode(&reopened_metadata)? != *metadata
    {
        return Err(corrupt("reopened graph metadata differs after write"));
    }

    let mut inventory = BTreeMap::new();
    for name in INVENTORY_FILES {
        inventory.insert(
            name.to_owned(),
            workspace
                .final_file(name)
                .cloned()
                .ok_or_else(|| contract("checksum inventory final file is absent"))?,
        );
    }
    let checksums = ChecksumManifestV2::new(
        metadata.source_snapshot,
        metadata.config_digest.clone(),
        metadata.topology_proof_digest.clone(),
        inventory,
        &metadata.files,
    )?;
    let checksum_bytes = checksums.encode()?;
    let mut checksum_emitter = ControlBytesEmitter::new(checksum_bytes.clone())?;
    let checksum_file = workspace.write_final("checksums.bin", &mut checksum_emitter)?;
    let reopened_checksums = read_control(workspace, "checksums.bin")?;
    if reopened_checksums != checksum_bytes
        || ChecksumManifestV2::decode(&reopened_checksums)? != checksums
    {
        return Err(corrupt(
            "reopened graph checksum manifest differs after write",
        ));
    }

    Ok(FinalControlReceipt {
        metadata: metadata_file,
        checksums: checksum_file,
        checked_bytes: (metadata_bytes.len() as u64)
            .checked_add(checksum_bytes.len() as u64)
            .ok_or_else(|| limit("graph control readback byte count overflows"))?,
        verification_digest: checksums.body_digest,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RootChecksum {
    pub(crate) root_digest: Digest,
    pub(crate) content_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChecksumBodyV2 {
    pub(crate) schema: u16,
    pub(crate) source_snapshot: u64,
    pub(crate) config_digest: Digest,
    pub(crate) topology_proof_digest: Digest,
    pub(crate) files: BTreeMap<String, ArtifactFile>,
    pub(crate) roots: BTreeMap<String, RootChecksum>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChecksumManifestV2 {
    pub(crate) body: ChecksumBodyV2,
    pub(crate) body_digest: Digest,
}

impl ChecksumManifestV2 {
    pub(crate) fn new(
        source_snapshot: u64,
        config_digest: Digest,
        topology_proof_digest: Digest,
        files: BTreeMap<String, ArtifactFile>,
        controls: &BTreeMap<String, FinalFileControl>,
    ) -> Result<Self> {
        let roots = controls
            .iter()
            .map(|(name, control)| {
                (
                    name.clone(),
                    RootChecksum {
                        root_digest: control.root_digest.clone(),
                        content_digest: control.content_digest.clone(),
                    },
                )
            })
            .collect();
        let body = ChecksumBodyV2 {
            schema: CONTROL_SCHEMA,
            source_snapshot,
            config_digest,
            topology_proof_digest,
            files,
            roots,
        };
        body.validate()?;
        let body_digest = checksum_body(&body)?;
        Ok(Self { body, body_digest })
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        encode_json(self)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        bounded(bytes)?;
        let value: Self = serde_json::from_slice(bytes).map_err(json_error)?;
        value.validate()?;
        if encode_json(&value)? != bytes {
            return Err(corrupt("graph checksum JSON is not canonical"));
        }
        Ok(value)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.body.validate()?;
        if self.body_digest != checksum_body(&self.body)? {
            return Err(corrupt("graph checksum body seal differs"));
        }
        Ok(())
    }
}

impl ChecksumBodyV2 {
    fn validate(&self) -> Result<()> {
        if self.schema != CONTROL_SCHEMA
            || !canonical_blake3(&self.config_digest)
            || !canonical_blake3(&self.topology_proof_digest)
        {
            return Err(corrupt("graph checksum binding is invalid"));
        }
        exact_keys(&self.files, &INVENTORY_FILES, "checksum inventory")?;
        exact_keys(&self.roots, &DATA_FILES, "checksum root")?;
        for file in self.files.values() {
            if file.bytes == 0 || !canonical_blake3(&file.digest) {
                return Err(corrupt("graph checksum file identity is invalid"));
            }
        }
        for root in self.roots.values() {
            if !canonical_blake3(&root.root_digest) || !canonical_blake3(&root.content_digest) {
                return Err(corrupt("graph checksum root identity is invalid"));
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct ControlBytesEmitter {
    bytes: Vec<u8>,
}

impl ControlBytesEmitter {
    pub(crate) fn new(bytes: Vec<u8>) -> Result<Self> {
        bounded(&bytes)?;
        Ok(Self { bytes })
    }
}

impl ArtifactFileEmitter for ControlBytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.bytes)
            .map_err(|error| map_io_error("GRAPH_ANALYTICS_V2_IO", error))
    }
}

fn read_control(workspace: &TrackedArtifactBuildWorkspace<'_>, name: &str) -> Result<Vec<u8>> {
    let file = workspace.open_final(name)?;
    let bytes = usize::try_from(file.metadata.bytes)
        .ok()
        .filter(|bytes| (1..=MAX_CONTROL_BYTES).contains(bytes))
        .ok_or_else(|| limit("graph control file exceeds its readback bound"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(bytes)
        .map_err(|_| limit("graph control readback allocation failed"))?;
    output.resize(bytes, 0);
    file.source
        .read_exact_at(0, &mut output)
        .map_err(|error| map_io_error("GRAPH_ANALYTICS_V2_IO", error))?;
    Ok(output)
}

fn checksum_body(body: &ChecksumBodyV2) -> Result<Digest> {
    let bytes = encode_json(body)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(CHECKSUM_DOMAIN.len() as u64).to_le_bytes());
    hasher.update(CHECKSUM_DOMAIN);
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(&bytes);
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

fn kind_for_name(name: &str) -> Result<FileKind> {
    match name {
        VERTICES_FILE => Ok(FileKind::Vertices),
        TOPOLOGY_FILE => Ok(FileKind::Topology),
        SCORES_FILE => Ok(FileKind::Scores),
        MEMBERSHIPS_FILE => Ok(FileKind::Memberships),
        _ => Err(corrupt("unknown graph v2 data file name")),
    }
}

fn kind_name(kind: FileKind) -> &'static str {
    match kind {
        FileKind::Vertices => "vertices",
        FileKind::Topology => "topology",
        FileKind::Scores => "scores",
        FileKind::Memberships => "memberships",
        FileKind::WeightedLevel => "weighted_level",
    }
}

fn canonical_blake3(digest: &Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
}

fn exact_keys<T>(values: &BTreeMap<String, T>, expected: &[&str], label: &str) -> Result<()> {
    let actual = values.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = expected.iter().copied().collect::<BTreeSet<_>>();
    if actual != expected {
        return Err(corrupt(format!("graph {label} file set differs")));
    }
    Ok(())
}

fn canonical_text_cmp(left: &str, right: &str) -> std::cmp::Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

fn encode_json<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(json_error)?;
    bounded(&bytes)?;
    Ok(bytes)
}

fn bounded(bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() || bytes.len() > MAX_CONTROL_BYTES {
        return Err(limit("graph v2 control file exceeds its byte bound"));
    }
    Ok(())
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_CONTROL_FORMAT", error.to_string())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_CONTROL_CORRUPT", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_FINAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;

    use super::*;
    use crate::format_v2::envelope::{FileHeader, FileLayout, FileSpec};
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactRangeFile, ArtifactWorkspacePlan, ScratchArtifact, ScratchId,
    };
    use cognivium_page_codec::PageCodecKey;

    fn digest(value: &[u8]) -> Digest {
        Digest::blake3(value)
    }

    fn file(value: &[u8]) -> ArtifactFile {
        ArtifactFile {
            bytes: value.len() as u64,
            digest: digest(value),
        }
    }

    fn data_bytes(name: &str) -> Vec<u8> {
        let mut bytes = vec![0_u8; 576];
        bytes[..name.len()].copy_from_slice(name.as_bytes());
        bytes
    }

    fn control(name: &str, records: u64) -> FinalFileControl {
        let kind = kind_for_name(name).unwrap();
        let plan = V2FilePlan {
            header: FileHeader {
                spec: FileSpec {
                    kind,
                    page_payload_bytes: 32 * 1024,
                    default_codec: PageCodecKey::raw(),
                    snapshot: 7,
                    config_digest: [3; 32],
                },
                layout: FileLayout {
                    root_page_count: 1,
                    root_offset: 256,
                    root_encoded_span_bytes: 128,
                    root_decoded_bytes: 64,
                    record_count: records,
                    page_count: 1,
                    total_decoded_page_bytes: 64,
                },
            },
            file_bytes: 576,
            root_digest: [4; 32],
            page_chain_digest: [5; 32],
        };
        FinalFileControl::from_readback(
            name,
            &ArtifactFile {
                bytes: 576,
                digest: digest(&data_bytes(name)),
            },
            plan,
            [6; 32],
        )
        .unwrap()
    }

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct MemoryWorkspace {
        finals: BTreeMap<String, Vec<u8>>,
    }

    impl ArtifactBuildWorkspace for MemoryWorkspace {
        fn write_scratch(
            &mut self,
            _emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ScratchArtifact> {
            Err(contract("scratch is outside control test"))
        }

        fn open_scratch(&self, _id: ScratchId) -> Result<ScratchArtifact> {
            Err(contract("scratch is outside control test"))
        }

        fn remove_scratch(&mut self, _id: ScratchId) -> Result<()> {
            Err(contract("scratch is outside control test"))
        }

        fn write_final(
            &mut self,
            name: &str,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            let file = ArtifactFile {
                bytes: bytes.len() as u64,
                digest: digest(&bytes),
            };
            self.finals.insert(name.to_owned(), bytes);
            Ok(file)
        }

        fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
            let bytes = self
                .finals
                .get(name)
                .cloned()
                .ok_or_else(|| contract("missing test final"))?;
            Ok(ArtifactRangeFile::new(file(&bytes), Arc::new(Bytes(bytes))))
        }
    }

    fn workspace_plan() -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: 1,
            maximum_workspace_bytes: 64 * 1024 * 1024,
            maximum_scratch_entries: 1,
            maximum_final_bytes: 64 * 1024 * 1024,
            final_file_count: 6,
        }
    }

    fn metadata() -> ArtifactMetadataV2 {
        let files = BTreeMap::from([
            (VERTICES_FILE.to_owned(), control(VERTICES_FILE, 3)),
            (TOPOLOGY_FILE.to_owned(), control(TOPOLOGY_FILE, 4)),
            (SCORES_FILE.to_owned(), control(SCORES_FILE, 3)),
            (MEMBERSHIPS_FILE.to_owned(), control(MEMBERSHIPS_FILE, 3)),
        ]);
        ArtifactMetadataV2 {
            schema: CONTROL_SCHEMA,
            format: FormatVersion { major: 2, minor: 0 },
            provider: ProviderId::parse("builtin.graph.analytics.paged").unwrap(),
            descriptor_digest: digest(b"descriptor"),
            config_digest: digest(b"config"),
            source_generation: 1,
            source_snapshot: 7,
            projection_digest: Some(digest(b"projection")),
            vertices: 3,
            edges: 2,
            result_rows: 6,
            topology_proof_digest: digest(b"proof"),
            files,
            jobs: vec![
                JobControl {
                    job_id: "wcc".to_owned(),
                    algorithm: "wcc".to_owned(),
                    config_digest: digest(b"wcc"),
                    output_file: MEMBERSHIPS_FILE.to_owned(),
                    output_rows: 3,
                    iterations: 1,
                    converged: true,
                    approximate: false,
                    processed_vertices: 3,
                    processed_edges: 2,
                    graph_io_units: 1,
                    graph_decoded_bytes: 32,
                    graph_decoded_edges: 2,
                    scratch_peak_bytes: 12,
                    levels: 0,
                    initial_runs: 0,
                    merge_passes: 0,
                },
                JobControl {
                    job_id: "degree".to_owned(),
                    algorithm: "total_degree".to_owned(),
                    config_digest: digest(b"degree"),
                    output_file: SCORES_FILE.to_owned(),
                    output_rows: 3,
                    iterations: 1,
                    converged: true,
                    approximate: false,
                    processed_vertices: 3,
                    processed_edges: 2,
                    graph_io_units: 2,
                    graph_decoded_bytes: 64,
                    graph_decoded_edges: 4,
                    scratch_peak_bytes: 24,
                    levels: 0,
                    initial_runs: 0,
                    merge_passes: 0,
                },
            ],
        }
    }

    #[test]
    fn metadata_is_canonical_and_cross_checks_all_totals() {
        let value = metadata();
        let bytes = value.encode().unwrap();
        assert_eq!(ArtifactMetadataV2::decode(&bytes).unwrap(), value);

        let mut whitespace = bytes.clone();
        whitespace.push(b' ');
        assert!(ArtifactMetadataV2::decode(&whitespace).is_err());

        let mut bad = value.clone();
        bad.edges = 3;
        assert_eq!(
            bad.validate().unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CONTROL_CORRUPT"
        );
        let mut bad = value;
        bad.jobs.swap(0, 1);
        assert!(bad.validate().is_err());
    }

    #[test]
    fn checksum_seal_covers_exact_five_files_and_four_roots() {
        let metadata = metadata();
        let files = BTreeMap::from([
            (META_FILE.to_owned(), file(b"meta")),
            (VERTICES_FILE.to_owned(), file(b"vertices")),
            (TOPOLOGY_FILE.to_owned(), file(b"topology")),
            (SCORES_FILE.to_owned(), file(b"scores")),
            (MEMBERSHIPS_FILE.to_owned(), file(b"memberships")),
        ]);
        let value = ChecksumManifestV2::new(
            metadata.source_snapshot,
            metadata.config_digest.clone(),
            metadata.topology_proof_digest.clone(),
            files,
            &metadata.files,
        )
        .unwrap();
        let bytes = value.encode().unwrap();
        assert_eq!(ChecksumManifestV2::decode(&bytes).unwrap(), value);

        let mut changed = value.clone();
        changed.body.files.get_mut(META_FILE).unwrap().bytes += 1;
        assert_eq!(
            changed.validate().unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CONTROL_CORRUPT"
        );
        let mut missing = value;
        missing.body.files.remove(META_FILE);
        assert!(missing.validate().is_err());
    }

    #[test]
    fn control_emitter_is_exact_and_bounded() {
        let mut emitter = ControlBytesEmitter::new(b"control".to_vec()).unwrap();
        let mut output = Vec::new();
        emitter.emit(&mut output).unwrap();
        assert_eq!(output, b"control");
        assert_eq!(emitter.maximum_bytes(), 7);
        assert!(ControlBytesEmitter::new(Vec::new()).is_err());
    }

    #[test]
    fn control_writer_cross_binds_reopens_and_seals_all_six_files() {
        let metadata = metadata();
        let mut inner = MemoryWorkspace::default();
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(&mut inner, workspace_plan()).unwrap();
        for name in DATA_FILES {
            let mut emitter = ControlBytesEmitter::new(data_bytes(name)).unwrap();
            workspace.write_final(name, &mut emitter).unwrap();
        }
        let receipt = write_control_files(&metadata, &mut workspace).unwrap();
        assert_eq!(workspace.usage().final_files, 6);
        assert_eq!(
            receipt.metadata,
            workspace.final_file(META_FILE).unwrap().clone()
        );
        assert_eq!(
            receipt.checksums,
            workspace.final_file("checksums.bin").unwrap().clone()
        );
        assert!(receipt.checked_bytes > 0);
        assert_eq!(receipt.verification_digest.algorithm, "blake3");
        drop(workspace);
        assert_eq!(inner.finals.len(), 6);
    }
}
