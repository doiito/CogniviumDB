use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Digest, Result};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactByteSource, ArtifactFile, ArtifactKey, ArtifactManifest, ArtifactManifestBody,
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactRangeSnapshot, ArtifactStore, DeltaOperation,
    ExternalBuildSourceShape, FormatVersion, IndexDelta, IndexDeltaSource, IndexDescriptor,
    IndexProvider, IndexWatermark, VectorMetric, VectorNormalization, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_vector_paged::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorIndexProvider, PagedVectorPartitioning, PagedVectorResources,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_rabitq::SegmentedRaBitQ4;

const FORMAT: FormatVersion = FormatVersion { major: 1, minor: 3 };
const SNAPSHOT: CommitSeq = CommitSeq(17);
const DIMENSION: usize = 64;
const GENERATION: Generation = Generation(1);
const MINIMUM_READ_LIMIT: u64 = 8 * 1024 * 1024;
const READ_LIMIT_MULTIPLIER: u64 = 64;

#[derive(Debug)]
struct VectorSource {
    shape: ExternalBuildSourceShape,
    values: std::vec::IntoIter<IndexDelta>,
}

impl VectorSource {
    fn new(values: Vec<IndexDelta>) -> Self {
        let sizes = values
            .iter()
            .map(|value| index_delta_memory_bytes(value).unwrap())
            .collect::<Vec<_>>();
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: SNAPSHOT,
                maximum_records: values.len() as u64,
                maximum_input_bytes: sizes.iter().sum(),
                maximum_record_bytes: sizes.into_iter().max().unwrap_or(0),
                maximum_text_bytes: 0,
            }
            .validate()
            .unwrap(),
            values: values.into_iter(),
        }
    }
}

impl IndexDeltaSource for VectorSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

struct Fixture {
    provider: PagedVectorIndexProvider,
    normalized: Vec<u8>,
    descriptor: IndexDescriptor,
    seed: ArtifactManifestSeed,
}

impl Fixture {
    fn new() -> Self {
        let resources = PagedVectorResources::isolated(128 * 1024 * 1024);
        resources
            .segmented_quantizers
            .register(Arc::new(SegmentedRaBitQ4::new()))
            .unwrap();
        resources
            .partitioners
            .register(Arc::new(PortableCentroidPartitioner::new()))
            .unwrap();
        let provider = PagedVectorIndexProvider::new(
            ProviderId::parse("builtin.vector.paged-exact").unwrap(),
            resources,
        );
        let normalized = provider
            .normalize_config(&serde_json::to_vec(&config()).unwrap())
            .unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claim-vector-format-1-3-mutation").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities_for_format(FORMAT).unwrap(),
            format: FORMAT,
            generation: GENERATION,
            config_digest: provider.validate(&normalized).unwrap(),
        };
        let seed = ArtifactManifestSeed {
            format: FORMAT,
            key: ArtifactKey {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
            },
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: SNAPSHOT,
                delta_seq: SNAPSHOT,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
        };
        Self {
            provider,
            normalized,
            descriptor,
            seed,
        }
    }

    fn build_corpus(&self) -> BTreeMap<String, Vec<u8>> {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let mut source = VectorSource::new(records());
        let plan = self
            .provider
            .external_build_plan(&self.descriptor, &self.normalized, source.shape())
            .unwrap();
        let builder = self
            .provider
            .create_external(self.descriptor.clone(), &self.normalized, plan)
            .unwrap();
        let published = store
            .publish_external(self.seed.clone(), &mut source, plan, builder)
            .unwrap();
        assert_eq!(published.manifest.body.files.len(), 6);
        let range = store
            .open_range(&self.seed.key, &published.manifest.manifest_digest)
            .unwrap();
        let files = read_files(&range);
        self.assert_healthy(files.clone());
        files
    }

    fn assert_healthy(&self, files: BTreeMap<String, Vec<u8>>) {
        let read_limit = read_limit(&files);
        let (snapshot, meter) = range_snapshot(self.seed.clone(), files, read_limit);
        let opened = self
            .provider
            .open_range(self.descriptor.clone(), &self.normalized, snapshot)
            .unwrap();
        opened.verify().unwrap();
        assert!(meter.requested_bytes() <= read_limit);
    }

    fn assert_rejected(
        &self,
        label: &str,
        files: BTreeMap<String, Vec<u8>>,
        corpus: &mut CorpusProof,
    ) {
        corpus.record(label, &files);
        let read_limit = read_limit(&files);
        let (snapshot, meter) = range_snapshot(self.seed.clone(), files, read_limit);
        self.assert_snapshot_rejected(label, snapshot, meter, read_limit);
    }

    fn assert_snapshot_rejected(
        &self,
        label: &str,
        snapshot: ArtifactRangeSnapshot,
        meter: Arc<ReadMeter>,
        read_limit: u64,
    ) {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.provider
                .open_range(self.descriptor.clone(), &self.normalized, snapshot)
        }));
        let error = match result {
            Ok(Err(error)) => error,
            Ok(Ok(_)) => panic!("format mutation was accepted: {label}"),
            Err(_) => panic!("format mutation panicked: {label}"),
        };
        assert!(
            !error.code.is_empty(),
            "mutation returned an empty code: {label}"
        );
        assert!(
            meter.requested_bytes() <= read_limit,
            "mutation exceeded the read bound: {label}; requested={} limit={read_limit}",
            meter.requested_bytes()
        );
    }
}

#[derive(Debug, Default)]
struct ReadMeter {
    calls: AtomicU64,
    requested_bytes: AtomicU64,
}

impl ReadMeter {
    fn requested_bytes(&self) -> u64 {
        self.requested_bytes.load(Ordering::Relaxed)
    }
}

#[derive(Debug)]
struct CountingBytesSource {
    bytes: Arc<[u8]>,
    meter: Arc<ReadMeter>,
    read_limit: u64,
}

impl ArtifactByteSource for CountingBytesSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.meter.calls.fetch_add(1, Ordering::Relaxed);
        let requested = self
            .meter
            .requested_bytes
            .fetch_add(output.len() as u64, Ordering::Relaxed)
            .saturating_add(output.len() as u64);
        if requested > self.read_limit {
            return Err(io::Error::other("mutation source read limit exceeded"));
        }
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds usize"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read range overflow"))?;
        let source = self
            .bytes
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "read past EOF"))?;
        output.copy_from_slice(source);
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "format-1.3-mutation-memory"
    }
}

struct CorpusProof {
    hasher: blake3::Hasher,
    cases: u64,
}

impl CorpusProof {
    fn new() -> Self {
        Self {
            hasher: blake3::Hasher::new(),
            cases: 0,
        }
    }

    fn record(&mut self, label: &str, files: &BTreeMap<String, Vec<u8>>) {
        self.cases += 1;
        hash_field(&mut self.hasher, label.as_bytes());
        self.hasher.update(&(files.len() as u64).to_le_bytes());
        for (name, bytes) in files {
            hash_field(&mut self.hasher, name.as_bytes());
            self.hasher.update(&(bytes.len() as u64).to_le_bytes());
            self.hasher.update(blake3::hash(bytes).as_bytes());
        }
    }

    fn finish(self) -> (u64, String) {
        (self.cases, self.hasher.finalize().to_hex().to_string())
    }
}

#[derive(Debug, Clone, Copy)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }

    fn fill(&mut self, bytes: &mut [u8]) {
        for chunk in bytes.chunks_mut(8) {
            let value = self.next().to_le_bytes();
            chunk.copy_from_slice(&value[..chunk.len()]);
        }
    }
}

fn config() -> PagedVectorConfig {
    PagedVectorConfig {
        dimension: DIMENSION as u32,
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: VectorNormalization::None,
        data_page_bytes: 16 * 1024,
        directory_leaf_bytes: 16 * 1024,
        compression: PagedVectorCompression::AdaptiveLz4Fast,
        max_page_expansion_ratio: 128,
        max_documents: 1_000,
        max_tenants: 16,
        max_pages: 1_000,
        max_overlay_documents: 1_000,
        max_query_k: 100,
        max_rerank_candidates: 1_000,
        candidate_quantization: Some(PagedVectorCandidateQuantization {
            build_seed: 17,
            exact_scan_threshold: 1,
            maximum_model_file_bytes: 1024 * 1024,
            maximum_model_resident_bytes: 8 * 1024 * 1024,
            ..PagedVectorCandidateQuantization::default()
        }),
        partitioning: Some(PagedVectorPartitioning {
            build_seed: 19,
            partition_count: 4,
            max_training_vectors: 64,
            training_iterations: 3,
            nprobe: 4,
            max_partitions_per_tenant: 4,
            maximum_partition_skew_permille: 1_000_000,
            maximum_model_file_bytes: 1024 * 1024,
            maximum_model_resident_bytes: 8 * 1024 * 1024,
            ..PagedVectorPartitioning::default()
        }),
    }
}

fn records() -> Vec<IndexDelta> {
    (0..SNAPSHOT.0 as usize)
        .map(|ordinal| IndexDelta {
            commit_seq: CommitSeq(ordinal as u64 + 1),
            tenant: TenantId::parse(if ordinal % 3 == 0 {
                "tenant-beta"
            } else {
                "tenant-alpha"
            })
            .unwrap(),
            resource_id: ResourceId::parse(format!("mutation-record-{ordinal:04}")).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: Some(vector(ordinal)),
            prior_vector_presence: Some(false),
            links: Vec::new(),
            graph: None,
        })
        .collect()
}

fn vector(seed: usize) -> Vec<f32> {
    (0..DIMENSION)
        .map(|dimension| ((seed * 31 + dimension * 17) % 101 + 1) as f32 / 101.0)
        .collect()
}

fn read_files(artifact: &ArtifactRangeSnapshot) -> BTreeMap<String, Vec<u8>> {
    artifact
        .files
        .iter()
        .map(|(name, file)| {
            let mut bytes = vec![0; file.metadata.bytes as usize];
            file.source.read_exact_at(0, &mut bytes).unwrap();
            (name.clone(), bytes)
        })
        .collect()
}

fn range_snapshot(
    seed: ArtifactManifestSeed,
    files: BTreeMap<String, Vec<u8>>,
    read_limit: u64,
) -> (ArtifactRangeSnapshot, Arc<ReadMeter>) {
    let meter = Arc::new(ReadMeter::default());
    let mut metadata = BTreeMap::new();
    let mut ranges = BTreeMap::new();
    let mut total_bytes = 0_u64;
    for (name, bytes) in files {
        let bytes: Arc<[u8]> = bytes.into();
        let length = bytes.len() as u64;
        let file = ArtifactFile {
            bytes: length,
            digest: Digest::blake3(&bytes),
        };
        total_bytes = total_bytes.checked_add(length).unwrap();
        metadata.insert(name.clone(), file.clone());
        ranges.insert(
            name,
            ArtifactRangeFile::new(
                file,
                Arc::new(CountingBytesSource {
                    bytes,
                    meter: meter.clone(),
                    read_limit,
                }),
            ),
        );
    }
    let body = ArtifactManifestBody {
        seed,
        files: metadata,
        total_bytes,
    };
    let manifest = ArtifactManifest {
        manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
        body,
    };
    (ArtifactRangeSnapshot::new(manifest, ranges), meter)
}

fn read_limit(files: &BTreeMap<String, Vec<u8>>) -> u64 {
    files
        .values()
        .map(|bytes| bytes.len() as u64)
        .sum::<u64>()
        .saturating_mul(READ_LIMIT_MULTIPLIER)
        .max(MINIMUM_READ_LIMIT)
}

fn hash_field(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn stratified_offsets(length: usize) -> Vec<usize> {
    let mut offsets = BTreeSet::new();
    for value in [
        0,
        1,
        2,
        3,
        7,
        15,
        31,
        63,
        127,
        255,
        length / 4,
        length / 2,
        length.saturating_mul(3) / 4,
        length.saturating_sub(2),
        length.saturating_sub(1),
    ] {
        if value < length {
            offsets.insert(value);
        }
    }
    offsets.into_iter().collect()
}

fn mutate_one(
    baseline: &BTreeMap<String, Vec<u8>>,
    name: &str,
    mutate: impl FnOnce(&mut Vec<u8>),
) -> BTreeMap<String, Vec<u8>> {
    let mut files = baseline.clone();
    mutate(files.get_mut(name).unwrap());
    assert_ne!(&files, baseline, "mutation did not change the corpus");
    files
}

fn bit_flip_cases(
    fixture: &Fixture,
    baseline: &BTreeMap<String, Vec<u8>>,
    proof: &mut CorpusProof,
) {
    for (name, original) in baseline {
        for offset in stratified_offsets(original.len()) {
            for mask in [0x01, 0x80] {
                let files = mutate_one(baseline, name, |bytes| bytes[offset] ^= mask);
                fixture.assert_rejected(
                    &format!("bit-flip/{name}/{offset}/{mask:02x}"),
                    files,
                    proof,
                );
            }
        }
    }
}

fn header_field_cases(
    fixture: &Fixture,
    baseline: &BTreeMap<String, Vec<u8>>,
    proof: &mut CorpusProof,
) {
    const PATTERNS: [u64; 5] = [0, 1, u32::MAX as u64, u64::MAX / 2, u64::MAX];
    for (name, original) in baseline {
        let header_bytes = original.len().min(256);
        for offset in (0..header_bytes.saturating_sub(7)).step_by(8) {
            for pattern in PATTERNS {
                let replacement = pattern.to_le_bytes();
                if original[offset..offset + 8] == replacement {
                    continue;
                }
                let files = mutate_one(baseline, name, |bytes| {
                    bytes[offset..offset + 8].copy_from_slice(&replacement);
                });
                fixture.assert_rejected(
                    &format!("header-u64/{name}/{offset}/{pattern:016x}"),
                    files,
                    proof,
                );
            }
        }
    }
}

fn length_cases(fixture: &Fixture, baseline: &BTreeMap<String, Vec<u8>>, proof: &mut CorpusProof) {
    for (name, original) in baseline {
        let lengths = BTreeSet::from([
            0,
            1.min(original.len()),
            original.len() / 2,
            original.len().saturating_sub(1),
        ]);
        for length in lengths {
            if length == original.len() {
                continue;
            }
            let files = mutate_one(baseline, name, |bytes| bytes.truncate(length));
            fixture.assert_rejected(&format!("truncate/{name}/{length}"), files, proof);
        }
        for extra in [1, 7, 257] {
            let files = mutate_one(baseline, name, |bytes| {
                bytes.extend((0..extra).map(|value| value as u8 ^ 0xa5));
            });
            fixture.assert_rejected(&format!("extend/{name}/{extra}"), files, proof);
        }
    }
}

fn random_cases(fixture: &Fixture, baseline: &BTreeMap<String, Vec<u8>>, proof: &mut CorpusProof) {
    let mut random = SplitMix64(0xc061_91db_f013_0325);
    for (name, original) in baseline {
        for case in 0..128 {
            let offset = (random.next() as usize) % original.len();
            let bit = 1_u8 << (random.next() & 7);
            let files = mutate_one(baseline, name, |bytes| bytes[offset] ^= bit);
            fixture.assert_rejected(
                &format!("random-bit/{name}/{case}/{offset}/{bit:02x}"),
                files,
                proof,
            );
        }
        for case in 0..16 {
            let maximum = original.len().saturating_mul(2).clamp(1, 4096);
            let length = 1 + (random.next() as usize % maximum);
            let mut replacement = vec![0; length];
            random.fill(&mut replacement);
            let files = mutate_one(baseline, name, |bytes| *bytes = replacement);
            fixture.assert_rejected(
                &format!("random-replace/{name}/{case}/{length}"),
                files,
                proof,
            );
        }
    }
}

fn topology_cases(
    fixture: &Fixture,
    baseline: &BTreeMap<String, Vec<u8>>,
    proof: &mut CorpusProof,
) {
    let names = baseline.keys().cloned().collect::<Vec<_>>();
    for name in &names {
        let mut files = baseline.clone();
        files.remove(name);
        assert_ne!(&files, baseline);
        fixture.assert_rejected(&format!("missing/{name}"), files, proof);

        let mut files = baseline.clone();
        let bytes = files.remove(name).unwrap();
        files.insert(format!("renamed-{name}"), bytes);
        assert_ne!(&files, baseline);
        fixture.assert_rejected(&format!("renamed/{name}"), files, proof);
    }
    let mut extra = baseline.clone();
    extra.insert("vector.unexpected.bin".to_owned(), vec![0x5a; 257]);
    assert_ne!(&extra, baseline);
    fixture.assert_rejected("extra/vector.unexpected.bin", extra, proof);

    for pair in names.windows(2) {
        let mut files = baseline.clone();
        let first = files.remove(&pair[0]).unwrap();
        let second = files.remove(&pair[1]).unwrap();
        files.insert(pair[0].clone(), second);
        files.insert(pair[1].clone(), first);
        assert_ne!(&files, baseline);
        fixture.assert_rejected(&format!("swap/{}/{}", pair[0], pair[1]), files, proof);
    }
}

fn outer_envelope_cases(
    fixture: &Fixture,
    baseline: &BTreeMap<String, Vec<u8>>,
    proof: &mut CorpusProof,
) {
    let read_limit = read_limit(baseline);

    proof.record("outer/manifest-digest", baseline);
    let (mut snapshot, meter) = range_snapshot(fixture.seed.clone(), baseline.clone(), read_limit);
    snapshot.manifest.manifest_digest = Digest::blake3(b"invalid manifest body");
    fixture.assert_snapshot_rejected("outer/manifest-digest", snapshot, meter, read_limit);

    proof.record("outer/total-bytes", baseline);
    let (mut snapshot, meter) = range_snapshot(fixture.seed.clone(), baseline.clone(), read_limit);
    snapshot.manifest.body.total_bytes += 1;
    snapshot.manifest.manifest_digest =
        Digest::blake3(&serde_json::to_vec(&snapshot.manifest.body).unwrap());
    fixture.assert_snapshot_rejected("outer/total-bytes", snapshot, meter, read_limit);

    proof.record("outer/range-metadata", baseline);
    let (mut snapshot, meter) = range_snapshot(fixture.seed.clone(), baseline.clone(), read_limit);
    let first = snapshot.files.values_mut().next().unwrap();
    first.metadata.digest = Digest::blake3(b"invalid range metadata");
    fixture.assert_snapshot_rejected("outer/range-metadata", snapshot, meter, read_limit);
}

#[test]
fn format_1_3_adversarial_mutations_fail_closed_without_panics_or_unbounded_reads() {
    let fixture = Fixture::new();
    let baseline = fixture.build_corpus();
    assert_eq!(baseline.len(), 6);
    assert!(baseline.values().all(|bytes| !bytes.is_empty()));
    let mut proof = CorpusProof::new();

    bit_flip_cases(&fixture, &baseline, &mut proof);
    assert_eq!(proof.cases, 180);
    header_field_cases(&fixture, &baseline, &mut proof);
    assert_eq!(proof.cases, 1_107);
    length_cases(&fixture, &baseline, &mut proof);
    assert_eq!(proof.cases, 1_149);
    random_cases(&fixture, &baseline, &mut proof);
    assert_eq!(proof.cases, 2_013);
    topology_cases(&fixture, &baseline, &mut proof);
    assert_eq!(proof.cases, 2_031);
    outer_envelope_cases(&fixture, &baseline, &mut proof);

    let (cases, digest) = proof.finish();
    eprintln!("format 1.3 mutation corpus: cases={cases} digest={digest}");
    assert_eq!(cases, 2_034);
    assert_eq!(
        digest, "895b588af98dfaae56e8b06f87cc24a222a94008d04ecd8aa617a1079fe5c061",
        "deterministic mutation corpus changed"
    );
}
