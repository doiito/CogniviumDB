use std::collections::BTreeSet;

use cognivium_common::{Digest, Result, StableError, io_errors::stable_io_error as map_io_error};
use cognivium_index_api::{
    ArtifactFile, ArtifactRangeSnapshot, IndexDescriptor, descriptor_digest,
};

use crate::config::JobConfig;
use crate::external::{ArtifactMetadataV2, ChecksumManifestV2};
use crate::model::algorithm;
use crate::paged::PagedAnalyticsConfig;
use crate::{
    CHECKSUMS_FILE, MEMBERSHIPS_FILE, META_FILE, SCORES_FILE, TOPOLOGY_FILE, VERTICES_FILE,
};

const MAX_CONTROL_BYTES: u64 = 16 * 1024 * 1024;
const DATA_FILES: [&str; 4] = [VERTICES_FILE, TOPOLOGY_FILE, SCORES_FILE, MEMBERSHIPS_FILE];
const ALL_FILES: [&str; 6] = [
    META_FILE,
    VERTICES_FILE,
    TOPOLOGY_FILE,
    SCORES_FILE,
    MEMBERSHIPS_FILE,
    CHECKSUMS_FILE,
];
const INVENTORY_FILES: [&str; 5] = [
    META_FILE,
    VERTICES_FILE,
    TOPOLOGY_FILE,
    SCORES_FILE,
    MEMBERSHIPS_FILE,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ControlOpenReceipt {
    pub(crate) metadata: ArtifactMetadataV2,
    pub(crate) checksums: ChecksumManifestV2,
    pub(crate) checked_bytes: u64,
}

pub(crate) fn open_controls(
    descriptor: &IndexDescriptor,
    config: &PagedAnalyticsConfig,
    artifact: &ArtifactRangeSnapshot,
) -> Result<ControlOpenReceipt> {
    validate_manifest(descriptor, artifact)?;
    let metadata_bytes = read_small_file(artifact, META_FILE)?;
    let checksum_bytes = read_small_file(artifact, CHECKSUMS_FILE)?;
    let metadata = ArtifactMetadataV2::decode(&metadata_bytes)?;
    let checksums = ChecksumManifestV2::decode(&checksum_bytes)?;
    validate_metadata(descriptor, config, artifact, &metadata, &checksums)?;
    Ok(ControlOpenReceipt {
        metadata,
        checksums,
        checked_bytes: (metadata_bytes.len() as u64)
            .checked_add(checksum_bytes.len() as u64)
            .ok_or_else(|| corrupt("graph control checked-byte count overflows"))?,
    })
}

fn validate_manifest(descriptor: &IndexDescriptor, artifact: &ArtifactRangeSnapshot) -> Result<()> {
    let body_bytes =
        serde_json::to_vec(&artifact.manifest.body).map_err(|error| corrupt(error.to_string()))?;
    let seed = &artifact.manifest.body.seed;
    let expected_files = ALL_FILES
        .iter()
        .map(|name| (*name).to_owned())
        .collect::<BTreeSet<_>>();
    if artifact.manifest.manifest_digest != Digest::blake3(&body_bytes)
        || seed.key.index_id != descriptor.id
        || seed.key.generation != descriptor.generation
        || seed.provider != descriptor.provider
        || seed.format != descriptor.format
        || seed.config_digest != descriptor.config_digest
        || seed.descriptor_digest != descriptor_digest(descriptor)?
        || seed.watermark.base_seq != seed.watermark.delta_seq
        || artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected_files
        || artifact
            .manifest
            .body
            .files
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>()
            != expected_files
    {
        return Err(corrupt("graph range artifact binding or file set differs"));
    }
    let total = artifact
        .files
        .iter()
        .try_fold(0_u64, |total, (name, file)| {
            let manifest = artifact
                .manifest
                .body
                .files
                .get(name)
                .ok_or_else(|| corrupt("graph manifest file identity is absent"))?;
            if &file.metadata != manifest || file.source.len() != manifest.bytes {
                return Err(corrupt("graph range file differs from manifest"));
            }
            total
                .checked_add(manifest.bytes)
                .ok_or_else(|| corrupt("graph manifest total bytes overflow"))
        })?;
    if total != artifact.manifest.body.total_bytes {
        return Err(corrupt("graph manifest total bytes differ"));
    }
    Ok(())
}

fn validate_metadata(
    descriptor: &IndexDescriptor,
    config: &PagedAnalyticsConfig,
    artifact: &ArtifactRangeSnapshot,
    metadata: &ArtifactMetadataV2,
    checksums: &ChecksumManifestV2,
) -> Result<()> {
    let watermark = artifact.manifest.body.seed.watermark;
    if metadata.format != descriptor.format
        || metadata.provider != descriptor.provider
        || metadata.descriptor_digest != descriptor_digest(descriptor)?
        || metadata.config_digest != descriptor.config_digest
        || metadata.source_generation != config.analytics.source_generation
        || metadata.source_snapshot != watermark.base_seq.0
        || metadata.vertices > config.analytics.max_vertices
        || metadata.edges > config.analytics.max_edges
        || metadata.result_rows > config.analytics.max_result_rows
        || metadata.jobs.len() != config.analytics.jobs.len()
        || checksums.body.source_snapshot != metadata.source_snapshot
        || checksums.body.config_digest != metadata.config_digest
        || checksums.body.topology_proof_digest != metadata.topology_proof_digest
    {
        return Err(corrupt("graph v2 metadata binding differs"));
    }
    for name in INVENTORY_FILES {
        let expected = artifact_file(artifact, name)?;
        if checksums.body.files.get(name) != Some(expected) {
            return Err(corrupt("graph checksum inventory differs from manifest"));
        }
    }
    for name in DATA_FILES {
        let control = metadata
            .files
            .get(name)
            .ok_or_else(|| corrupt("graph data-file control is absent"))?;
        let expected = artifact_file(artifact, name)?;
        let root = checksums
            .body
            .roots
            .get(name)
            .ok_or_else(|| corrupt("graph checksum root is absent"))?;
        if control.bytes != expected.bytes
            || control.file_digest != expected.digest
            || root.root_digest != control.root_digest
            || root.content_digest != control.content_digest
        {
            return Err(corrupt("graph data-file control identities disagree"));
        }
    }
    validate_jobs(config, metadata)
}

fn validate_jobs(config: &PagedAnalyticsConfig, metadata: &ArtifactMetadataV2) -> Result<()> {
    let mut expected = config.analytics.jobs.iter().collect::<Vec<_>>();
    expected.sort_unstable_by(|left, right| canonical_cmp(left.id(), right.id()));
    for (job, control) in expected.into_iter().zip(&metadata.jobs) {
        let bytes = serde_json::to_vec(job).map_err(|error| corrupt(error.to_string()))?;
        let output_file = match job {
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => MEMBERSHIPS_FILE,
            _ => SCORES_FILE,
        };
        if control.job_id != job.id()
            || control.algorithm != algorithm(job).id.as_str()
            || control.config_digest != Digest::blake3(&bytes)
            || control.output_file != output_file
            || !control.converged
        {
            return Err(corrupt("graph job control differs from normalized config"));
        }
    }
    Ok(())
}

fn artifact_file<'a>(artifact: &'a ArtifactRangeSnapshot, name: &str) -> Result<&'a ArtifactFile> {
    artifact
        .manifest
        .body
        .files
        .get(name)
        .ok_or_else(|| corrupt("graph manifest file is absent"))
}

fn read_small_file(artifact: &ArtifactRangeSnapshot, name: &str) -> Result<Vec<u8>> {
    let file = artifact
        .files
        .get(name)
        .ok_or_else(|| corrupt("graph control file is absent"))?;
    let length = usize::try_from(file.metadata.bytes)
        .ok()
        .filter(|bytes| file.metadata.bytes <= MAX_CONTROL_BYTES && *bytes > 0)
        .ok_or_else(|| corrupt("graph control file exceeds its byte bound"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("graph control read allocation failed"))?;
    bytes.resize(length, 0);
    file.source.read_exact_at(0, &mut bytes).map_err(io_error)?;
    if Digest::blake3(&bytes) != file.metadata.digest {
        return Err(corrupt("graph control file digest differs"));
    }
    Ok(bytes)
}

fn canonical_cmp(left: &str, right: &str) -> std::cmp::Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

fn io_error(error: std::io::Error) -> StableError {
    map_io_error("GRAPH_ANALYTICS_V2_IO", error)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_OPEN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::sync::Arc;

    use cognivium_index_api::{
        ArtifactByteSource, ArtifactKey, ArtifactManifest, ArtifactManifestBody,
        ArtifactManifestSeed, ArtifactRangeFile, CapabilitySet, ConsistencyCapability,
        FormatVersion, IndexWatermark, QueryCapability,
    };
    use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId};

    use super::*;
    use crate::external::final_control::{FinalFileControl, JobControl};
    use crate::paged::{PagedGraphAnalyticsIndexProvider, parse_paged};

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

    fn descriptor(config_digest: Digest) -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("claim-graph-analytics").unwrap(),
            provider: ProviderId::parse("builtin.graph.analytics.paged").unwrap(),
            domain: Domain::Node,
            capabilities: CapabilitySet {
                queries: BTreeSet::from([QueryCapability::GraphAnalytics]),
                consistency: ConsistencyCapability::EventuallyConsistent,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 2, minor: 0 },
            generation: Generation(2),
            config_digest,
        }
    }

    fn output_file(job: &JobConfig) -> &'static str {
        match job {
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => MEMBERSHIPS_FILE,
            _ => SCORES_FILE,
        }
    }

    fn fixture() -> (IndexDescriptor, PagedAnalyticsConfig, ArtifactRangeSnapshot) {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let normalized = provider.normalize_config(b"{}").unwrap();
        let (config, _, config_digest) = parse_paged(&normalized).unwrap();
        let descriptor = descriptor(config_digest.clone());

        let raw = BTreeMap::from([
            (VERTICES_FILE.to_owned(), b"vertices".to_vec()),
            (TOPOLOGY_FILE.to_owned(), b"topology".to_vec()),
            (SCORES_FILE.to_owned(), b"scores".to_vec()),
            (MEMBERSHIPS_FILE.to_owned(), b"memberships".to_vec()),
        ]);
        let controls = raw
            .iter()
            .map(|(name, bytes)| {
                let kind = match name.as_str() {
                    VERTICES_FILE => "vertices",
                    TOPOLOGY_FILE => "topology",
                    SCORES_FILE => "scores",
                    MEMBERSHIPS_FILE => "memberships",
                    _ => unreachable!(),
                };
                (
                    name.clone(),
                    FinalFileControl {
                        kind: kind.to_owned(),
                        bytes: bytes.len() as u64,
                        records: 0,
                        pages: 1,
                        root_bytes: 32,
                        decoded_page_bytes: 32,
                        file_digest: Digest::blake3(bytes),
                        root_digest: Digest::blake3(format!("{name}-root").as_bytes()),
                        content_digest: Digest::blake3(format!("{name}-content").as_bytes()),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut jobs = config.analytics.jobs.iter().collect::<Vec<_>>();
        jobs.sort_unstable_by(|left, right| canonical_cmp(left.id(), right.id()));
        let jobs = jobs
            .into_iter()
            .map(|job| JobControl {
                job_id: job.id().to_owned(),
                algorithm: algorithm(job).id.as_str().to_owned(),
                config_digest: Digest::blake3(&serde_json::to_vec(job).unwrap()),
                output_file: output_file(job).to_owned(),
                output_rows: 0,
                iterations: 1,
                converged: true,
                approximate: false,
                processed_vertices: 0,
                processed_edges: 0,
                graph_io_units: 0,
                graph_decoded_bytes: 0,
                graph_decoded_edges: 0,
                scratch_peak_bytes: 0,
                levels: 0,
                initial_runs: 0,
                merge_passes: 0,
            })
            .collect();
        let metadata = ArtifactMetadataV2 {
            schema: 1,
            format: descriptor.format,
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            source_generation: config.analytics.source_generation,
            source_snapshot: 0,
            projection_digest: None,
            vertices: 0,
            edges: 0,
            result_rows: 0,
            topology_proof_digest: Digest::blake3(b"proof"),
            files: controls.clone(),
            jobs,
        };
        let metadata_bytes = metadata.encode().unwrap();
        let mut inventory = raw
            .iter()
            .map(|(name, bytes)| {
                (
                    name.clone(),
                    ArtifactFile {
                        bytes: bytes.len() as u64,
                        digest: Digest::blake3(bytes),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        inventory.insert(
            META_FILE.to_owned(),
            ArtifactFile {
                bytes: metadata_bytes.len() as u64,
                digest: Digest::blake3(&metadata_bytes),
            },
        );
        let checksums = ChecksumManifestV2::new(
            0,
            descriptor.config_digest.clone(),
            metadata.topology_proof_digest.clone(),
            inventory,
            &controls,
        )
        .unwrap();
        let checksum_bytes = checksums.encode().unwrap();
        let mut all = raw;
        all.insert(META_FILE.to_owned(), metadata_bytes);
        all.insert(CHECKSUMS_FILE.to_owned(), checksum_bytes);
        let files = all
            .iter()
            .map(|(name, bytes)| {
                let metadata = ArtifactFile {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(bytes),
                };
                (
                    name.clone(),
                    ArtifactRangeFile::new(metadata, Arc::new(Bytes(bytes.clone()))),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let manifest_files = files
            .iter()
            .map(|(name, file)| (name.clone(), file.metadata.clone()))
            .collect::<BTreeMap<_, _>>();
        let body = ArtifactManifestBody {
            seed: ArtifactManifestSeed {
                format: descriptor.format,
                key: ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(0),
                    delta_seq: CommitSeq(0),
                    schema_generation: descriptor.generation,
                    policy_generation: descriptor.generation,
                },
            },
            total_bytes: manifest_files.values().map(|file| file.bytes).sum(),
            files: manifest_files,
        };
        let manifest = ArtifactManifest {
            manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
            body,
        };
        (
            descriptor,
            config,
            ArtifactRangeSnapshot::new(manifest, files),
        )
    }

    #[test]
    fn controls_bind_manifest_config_jobs_and_all_strong_digests() {
        let (descriptor, config, artifact) = fixture();
        let receipt = open_controls(&descriptor, &config, &artifact).unwrap();
        assert_eq!(receipt.metadata.vertices, 0);
        assert_eq!(receipt.metadata.jobs.len(), config.analytics.jobs.len());
        assert!(receipt.checked_bytes > 0);

        let mut damaged = artifact;
        damaged.manifest.body.total_bytes += 1;
        assert_eq!(
            open_controls(&descriptor, &config, &damaged)
                .unwrap_err()
                .code,
            "GRAPH_ANALYTICS_V2_OPEN_CORRUPT"
        );
    }
}
