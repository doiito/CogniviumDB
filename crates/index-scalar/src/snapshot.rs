use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::RwLock;
use std::sync::atomic::AtomicU64;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, ArtifactOpenMode, ArtifactRangeFile,
    ArtifactRangeSnapshot, CapabilitySet, ConsistencyCapability, DeltaOperation, ExternalBuildPlan,
    ExternalBuildReceipt, ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder,
    Index, IndexBuildMode, IndexBuilder, IndexDelta, IndexDeltaSource, IndexDescriptor,
    IndexProvider, IndexVerificationReport, IndexWatermark, MutableIndex, OrderedNumber,
    OrderedScalar, QueryCapability, TrackedArtifactBuildWorkspace, descriptor_digest,
};
use cognivium_types::{CommitSeq, Domain, ProviderId, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use super::temporal::ValidInterval;
use super::{Data, Document, ScalarIndex, add_secondary, memory};

mod window;

pub const PERSISTENT_SCALAR_SNAPSHOT_PROVIDER: &str = "builtin.scalar.snapshot";

const ARTIFACT_FILE: &str = "scalar.snapshot";
const HEADER_MAGIC: &[u8; 8] = b"CGSCALS1";
const FOOTER_MAGIC: &[u8; 8] = b"CGSCALF1";
const HEADER_BYTES: usize = 128;
const FOOTER_BYTES: usize = 128;
const CRC_OFFSET: usize = 124;
const RECORD_FIXED_BYTES: usize = 28;
const RECORD_FRAME_BYTES: u64 = 8;
const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.scalar.snapshot.external.v1\0";
const OPEN_FIXED_BYTES: u64 = 2_048;
// Covers the allocation and collection-node overhead of one decoded Memory
// projection independently of its string payload. Payload duplication across
// the document, exact, ordered and temporal maps is charged separately below.
const OPEN_RECORD_BYTES: u64 = 16 * 1024;
const OPEN_PAYLOAD_MULTIPLIER: u64 = 16;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
struct SnapshotConfig {
    maximum_documents: u64,
    maximum_record_bytes: u32,
    maximum_artifact_bytes: u64,
    maximum_open_memory_bytes: u64,
}

impl Default for SnapshotConfig {
    fn default() -> Self {
        Self {
            maximum_documents: 1_000_000,
            maximum_record_bytes: 1024 * 1024,
            maximum_artifact_bytes: 16 * 1024 * 1024 * 1024,
            maximum_open_memory_bytes: 64 * 1024 * 1024 * 1024,
        }
    }
}

impl SnapshotConfig {
    fn parse(bytes: &[u8]) -> Result<(Self, Vec<u8>, Digest)> {
        let value: Self =
            serde_json::from_slice(bytes).map_err(|error| invalid_config(error.to_string()))?;
        value.validate()?;
        let canonical =
            serde_json::to_vec(&value).map_err(|error| invalid_config(error.to_string()))?;
        let digest = Digest::blake3(&canonical);
        Ok((value, canonical, digest))
    }

    fn validate(self) -> Result<Self> {
        if !(1..=100_000_000).contains(&self.maximum_documents)
            || !(4 * 1024..=16 * 1024 * 1024).contains(&self.maximum_record_bytes)
            || !(HEADER_BYTES as u64 + FOOTER_BYTES as u64..=16 * 1024 * 1024 * 1024 * 1024)
                .contains(&self.maximum_artifact_bytes)
            || !(1024 * 1024..=16 * 1024 * 1024 * 1024 * 1024)
                .contains(&self.maximum_open_memory_bytes)
        {
            return Err(invalid_config(
                "scalar snapshot limits are outside their supported bounds",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct PersistentScalarSnapshotProvider {
    id: ProviderId,
}

impl Default for PersistentScalarSnapshotProvider {
    fn default() -> Self {
        Self::new(
            ProviderId::parse(PERSISTENT_SCALAR_SNAPSHOT_PROVIDER)
                .expect("static scalar snapshot provider ID"),
        )
    }
}

impl PersistentScalarSnapshotProvider {
    pub fn new(id: ProviderId) -> Self {
        Self { id }
    }

    pub fn normalize_config(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        SnapshotConfig::parse(bytes).map(|(_, canonical, _)| canonical)
    }

    fn validated(&self, descriptor: &IndexDescriptor, config: &[u8]) -> Result<SnapshotConfig> {
        if descriptor.provider != self.id
            || descriptor.id.as_str() != "memory-temporal"
            || descriptor.domain != Domain::Memory
        {
            return Err(contract(
                "descriptor does not identify the persistent Memory scalar provider",
            ));
        }
        if descriptor.format != self.preferred_format()
            || descriptor.capabilities != self.capabilities()
        {
            return Err(contract(
                "persistent scalar descriptor format or capabilities differ",
            ));
        }
        let (value, _, digest) = SnapshotConfig::parse(config)?;
        if digest != descriptor.config_digest {
            return Err(contract(
                "persistent scalar configuration digest differs from its descriptor",
            ));
        }
        Ok(value)
    }
}

impl IndexProvider for PersistentScalarSnapshotProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([
                QueryCapability::Exact,
                QueryCapability::Range,
                QueryCapability::NumericRange,
            ]),
            consistency: ConsistencyCapability::Synchronous,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::External
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        SnapshotConfig::parse(config).map(|(_, _, digest)| digest)
    }

    fn create(
        &self,
        _descriptor: IndexDescriptor,
        _normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        Err(contract(
            "persistent scalar snapshots require the external build path",
        ))
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        let config = self.validated(descriptor, normalized_config)?;
        external_plan(config, source)
    }

    fn create_external(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        let config = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(SnapshotBuilder {
            descriptor,
            config,
            plan,
        }))
    }

    fn open_range_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactRangeSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let config = self.validated(descriptor, normalized_config)?;
        let inspected = inspect_artifact(artifact, descriptor, config)?;
        open_memory_plan(config, inspected.footer)
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let config = self.validated(&descriptor, normalized_config)?;
        let inspected = inspect_artifact(&artifact, &descriptor, config)?;
        let data = decode_artifact(&inspected.file, config, inspected.footer, true)?
            .data
            .expect("index decode requested retained data");
        let resident = memory::resident(&data)?;
        let index = ScalarIndex {
            descriptor,
            base_seq: inspected.footer.snapshot,
            data: RwLock::new(data),
            resident_bytes: AtomicU64::new(resident),
        };
        index.verify()?;
        Ok(Box::new(index))
    }
}

fn external_plan(
    config: SnapshotConfig,
    source: ExternalBuildSourceShape,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    if source.maximum_records > config.maximum_documents {
        return Err(limit("scalar snapshot source exceeds maximum_documents"));
    }
    let framed = checked_add(
        source.maximum_input_bytes,
        checked_mul(source.maximum_records, RECORD_FRAME_BYTES)?,
    )?;
    let maximum_final_bytes = checked_add(
        checked_add(HEADER_BYTES as u64, FOOTER_BYTES as u64)?,
        framed,
    )?;
    if maximum_final_bytes > config.maximum_artifact_bytes {
        return Err(limit("scalar snapshot exceeds maximum_artifact_bytes"));
    }
    let run_memory_bytes = u64::from(config.maximum_record_bytes).max(64 * 1024);
    let plan = ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(run_memory_bytes, 0)?,
        run_memory_bytes,
        maximum_scratch_bytes: run_memory_bytes,
        maximum_workspace_bytes: run_memory_bytes.max(maximum_final_bytes),
        maximum_scratch_entries: 1,
        maximum_final_bytes,
        final_file_count: 1,
        fan_in: 2,
        maximum_runs: 1,
        maximum_merge_passes: 1,
    };
    plan.validate(source)
}

#[derive(Debug)]
struct SnapshotBuilder {
    descriptor: IndexDescriptor,
    config: SnapshotConfig,
    plan: ExternalBuildPlan,
}

impl ExternalIndexBuilder for SnapshotBuilder {
    fn build(
        self: Box<Self>,
        watermark: IndexWatermark,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let shape = source.shape().validate()?;
        let watermark = shape.validate_watermark(watermark)?;
        let expected = external_plan(self.config, shape)?;
        if self.plan != expected {
            return Err(contract(
                "scalar snapshot build plan differs from the frozen provider plan",
            ));
        }
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(workspace, self.plan.workspace_plan())?;
        let mut emitter = SnapshotEmitter::new(
            source,
            shape,
            &self.descriptor,
            self.config,
            self.plan.maximum_final_bytes,
        )?;
        let file = workspace.write_final(ARTIFACT_FILE, &mut emitter)?;
        let summary = emitter
            .summary
            .take()
            .ok_or_else(|| contract("scalar snapshot emitter produced no summary"))?;
        drop(emitter);
        if file.bytes != summary.file_bytes || file.digest != summary.file_digest {
            return Err(contract(
                "scalar snapshot publication metadata differs from emitted bytes",
            ));
        }
        let final_file = workspace.open_final(ARTIFACT_FILE)?;
        let decoded = decode_artifact(&final_file, self.config, summary.footer, false)?;
        if decoded.records != summary.footer.records {
            return Err(corrupt("scalar snapshot readback record count changed"));
        }
        if workspace.has_scratch() {
            return Err(contract("scalar snapshot builder retained scratch"));
        }
        let usage = workspace.usage();
        let receipt = ExternalBuildReceipt {
            source_snapshot: shape.snapshot,
            source_records: summary.footer.records,
            source_bytes: shape.maximum_input_bytes,
            output_records: summary.footer.records,
            spill_runs: 0,
            merge_passes: 0,
            scratch_peak_bytes: usage.scratch_peak_bytes,
            scratch_peak_entries: usage.scratch_peak_entries,
            final_bytes: usage.final_bytes,
            final_file_count: usage.final_files,
            run_chain_digest: summary.run_chain_digest,
        };
        receipt.validate(shape, self.plan)?;
        Ok(ExternalIndexBuildOutput {
            watermark,
            verification: IndexVerificationReport {
                checked_files: 1,
                checked_entries: decoded.records,
                exact_samples: u32::try_from(decoded.records).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt,
        })
    }
}

struct SnapshotEmitter<'a> {
    source: &'a mut dyn IndexDeltaSource,
    shape: ExternalBuildSourceShape,
    descriptor_digest: [u8; 32],
    config_digest: [u8; 32],
    config: SnapshotConfig,
    maximum_bytes: u64,
    summary: Option<EmissionSummary>,
}

impl std::fmt::Debug for SnapshotEmitter<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SnapshotEmitter")
            .field("shape", &self.shape)
            .field("maximum_bytes", &self.maximum_bytes)
            .field("consumed", &self.summary.is_some())
            .finish_non_exhaustive()
    }
}

impl<'a> SnapshotEmitter<'a> {
    fn new(
        source: &'a mut dyn IndexDeltaSource,
        shape: ExternalBuildSourceShape,
        descriptor: &IndexDescriptor,
        config: SnapshotConfig,
        maximum_bytes: u64,
    ) -> Result<Self> {
        Ok(Self {
            source,
            shape,
            descriptor_digest: digest_bytes(&descriptor_digest(descriptor)?)?,
            config_digest: digest_bytes(&descriptor.config_digest)?,
            config,
            maximum_bytes,
            summary: None,
        })
    }
}

impl ArtifactFileEmitter for SnapshotEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(contract("scalar snapshot emitter cannot be consumed twice"));
        }
        if self.source.shape() != self.shape {
            return Err(contract(
                "scalar snapshot source shape changed before emission",
            ));
        }
        let header = encode_header(
            self.shape.snapshot,
            self.shape.maximum_records,
            self.config_digest,
            self.descriptor_digest,
        );
        write_all(output, &header)?;
        let mut file_hasher = blake3::Hasher::new();
        file_hasher.update(&header);
        let mut payload = blake3::Hasher::new();
        let mut records = 0_u64;
        let mut payload_bytes = 0_u64;
        while let Some(delta) = self.source.next()? {
            records = records
                .checked_add(1)
                .filter(|value| *value <= self.shape.maximum_records)
                .ok_or_else(|| contract("scalar snapshot source exceeded its record shape"))?;
            let record = SnapshotRecord::from_delta(&delta, self.shape.snapshot)?;
            let body = record.encode()?;
            if body.len() > self.config.maximum_record_bytes as usize {
                return Err(limit("scalar snapshot record exceeds maximum_record_bytes"));
            }
            let length = u32::try_from(body.len())
                .map_err(|_| limit("scalar snapshot record exceeds u32"))?
                .to_le_bytes();
            let crc = checksum::hash(&body).to_le_bytes();
            for bytes in [&length[..], &body, &crc[..]] {
                write_all(output, bytes)?;
                file_hasher.update(bytes);
                payload.update(bytes);
                payload_bytes = payload_bytes
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| limit("scalar snapshot payload bytes overflow"))?;
            }
        }
        if records != self.shape.maximum_records {
            return Err(contract(
                "scalar snapshot source ended before its declared record shape",
            ));
        }
        let file_bytes = checked_add(
            checked_add(HEADER_BYTES as u64, payload_bytes)?,
            FOOTER_BYTES as u64,
        )?;
        if file_bytes > self.maximum_bytes || file_bytes > self.config.maximum_artifact_bytes {
            return Err(limit("scalar snapshot emitter exceeded its artifact bound"));
        }
        let footer = Footer {
            snapshot: self.shape.snapshot,
            records,
            payload_bytes,
            file_bytes,
            payload_digest: *payload.finalize().as_bytes(),
            header_digest: *blake3::hash(&header).as_bytes(),
        };
        let encoded_footer = encode_footer(footer);
        write_all(output, &encoded_footer)?;
        file_hasher.update(&encoded_footer);
        let mut run_chain = blake3::Hasher::new();
        run_chain.update(RUN_CHAIN_DOMAIN);
        run_chain.update(&footer.snapshot.0.to_le_bytes());
        run_chain.update(&self.config_digest);
        run_chain.update(&self.descriptor_digest);
        run_chain.update(&footer.payload_digest);
        run_chain.update(&footer.records.to_le_bytes());
        let file_digest = Digest::from_blake3_bytes(*file_hasher.finalize().as_bytes());
        self.summary = Some(EmissionSummary {
            footer,
            file_bytes,
            file_digest,
            run_chain_digest: Digest::from_blake3_bytes(*run_chain.finalize().as_bytes()),
        });
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
struct Footer {
    snapshot: CommitSeq,
    records: u64,
    payload_bytes: u64,
    file_bytes: u64,
    payload_digest: [u8; 32],
    header_digest: [u8; 32],
}

#[derive(Debug)]
struct EmissionSummary {
    footer: Footer,
    file_bytes: u64,
    file_digest: Digest,
    run_chain_digest: Digest,
}

#[derive(Debug)]
struct InspectedArtifact {
    file: ArtifactRangeFile,
    footer: Footer,
}

fn inspect_artifact(
    artifact: &ArtifactRangeSnapshot,
    descriptor: &IndexDescriptor,
    config: SnapshotConfig,
) -> Result<InspectedArtifact> {
    let seed = &artifact.manifest.body.seed;
    let expected_descriptor = descriptor_digest(descriptor)?;
    if seed.provider != descriptor.provider
        || seed.format != descriptor.format
        || seed.key.index_id != descriptor.id
        || seed.key.generation != descriptor.generation
        || seed.config_digest != descriptor.config_digest
        || seed.descriptor_digest != expected_descriptor
        || seed.watermark.base_seq != seed.watermark.delta_seq
        || artifact.manifest.body.files.len() != 1
        || artifact.files.len() != 1
    {
        return Err(corrupt(
            "scalar snapshot manifest does not bind its descriptor and watermark",
        ));
    }
    let metadata = artifact
        .manifest
        .body
        .files
        .get(ARTIFACT_FILE)
        .ok_or_else(|| corrupt("scalar snapshot manifest file is missing"))?;
    let file = artifact
        .files
        .get(ARTIFACT_FILE)
        .ok_or_else(|| corrupt("scalar snapshot range file is missing"))?;
    if &file.metadata != metadata
        || file.source.len() != metadata.bytes
        || artifact.manifest.body.total_bytes != metadata.bytes
        || metadata.bytes > config.maximum_artifact_bytes
    {
        return Err(corrupt(
            "scalar snapshot manifest and range metadata disagree",
        ));
    }
    let footer = inspect_file(
        file,
        seed.watermark.base_seq,
        digest_bytes(&descriptor.config_digest)?,
        digest_bytes(&expected_descriptor)?,
    )?;
    if footer.records > config.maximum_documents {
        return Err(limit("scalar snapshot artifact exceeds maximum_documents"));
    }
    Ok(InspectedArtifact {
        file: file.clone(),
        footer,
    })
}

fn inspect_file(
    file: &ArtifactRangeFile,
    snapshot: CommitSeq,
    config_digest: [u8; 32],
    descriptor_digest: [u8; 32],
) -> Result<Footer> {
    let length = file.source.len();
    if length < (HEADER_BYTES + FOOTER_BYTES) as u64 {
        return Err(corrupt("scalar snapshot file is truncated"));
    }
    let mut header = [0_u8; HEADER_BYTES];
    read_exact(&file.source, 0, &mut header)?;
    validate_header(&header, snapshot, config_digest, descriptor_digest)?;
    let footer_offset = length
        .checked_sub(FOOTER_BYTES as u64)
        .ok_or_else(|| corrupt("scalar snapshot footer offset underflows"))?;
    let mut encoded_footer = [0_u8; FOOTER_BYTES];
    read_exact(&file.source, footer_offset, &mut encoded_footer)?;
    let footer = decode_footer(&encoded_footer)?;
    let declared_records = get_u64(&header, 88)?;
    let expected_payload = length
        .checked_sub((HEADER_BYTES + FOOTER_BYTES) as u64)
        .ok_or_else(|| corrupt("scalar snapshot payload length underflows"))?;
    if footer.snapshot != snapshot
        || footer.records != declared_records
        || footer.payload_bytes != expected_payload
        || footer.file_bytes != length
        || footer.header_digest != *blake3::hash(&header).as_bytes()
    {
        return Err(corrupt("scalar snapshot header and footer disagree"));
    }
    Ok(footer)
}

fn open_memory_plan(config: SnapshotConfig, footer: Footer) -> Result<IndexMemoryEstimate> {
    let retained = checked_add(
        OPEN_FIXED_BYTES,
        checked_add(
            checked_mul(footer.records, OPEN_RECORD_BYTES)?,
            checked_mul(footer.payload_bytes, OPEN_PAYLOAD_MULTIPLIER)?,
        )?,
    )?;
    let peak = checked_add(retained, u64::from(config.maximum_record_bytes))?;
    if peak > config.maximum_open_memory_bytes {
        return Err(limit(
            "scalar snapshot open exceeds maximum_open_memory_bytes",
        ));
    }
    IndexMemoryEstimate::new(peak, retained)
}

#[derive(Debug)]
struct DecodeOutcome {
    records: u64,
    data: Option<Data>,
}

fn decode_artifact(
    file: &ArtifactRangeFile,
    config: SnapshotConfig,
    footer: Footer,
    retain: bool,
) -> Result<DecodeOutcome> {
    let mut offset = HEADER_BYTES as u64;
    let end = offset
        .checked_add(footer.payload_bytes)
        .ok_or_else(|| corrupt("scalar snapshot payload end overflows"))?;
    let mut hasher = blake3::Hasher::new();
    let mut records = 0_u64;
    let mut data = retain.then(Data::default);
    let mut window = window::PayloadWindow::new(file, offset, end, config.maximum_record_bytes)?;
    while offset < end {
        let length = window.length_bytes()?;
        hasher.update(&length);
        offset = offset
            .checked_add(4)
            .ok_or_else(|| corrupt("scalar snapshot record offset overflows"))?;
        let length = u32::from_le_bytes(length) as usize;
        if length < RECORD_FIXED_BYTES || length > config.maximum_record_bytes as usize {
            return Err(corrupt("scalar snapshot record length is invalid"));
        }
        let frame_end = offset
            .checked_add(length as u64)
            .and_then(|value| value.checked_add(4))
            .filter(|value| *value <= end)
            .ok_or_else(|| corrupt("scalar snapshot record exceeds its payload"))?;
        let (body, crc) = window.body_and_crc(length)?;
        hasher.update(body);
        hasher.update(&crc);
        if u32::from_le_bytes(crc) != checksum::hash(body) {
            return Err(corrupt("scalar snapshot record checksum differs"));
        }
        offset = frame_end;
        let record = SnapshotRecord::decode(body)?;
        records = records
            .checked_add(1)
            .filter(|value| *value <= footer.records)
            .ok_or_else(|| corrupt("scalar snapshot record count exceeds footer"))?;
        if let Some(data) = &mut data {
            record.insert(data)?;
        }
    }
    if offset != end
        || records != footer.records
        || *hasher.finalize().as_bytes() != footer.payload_digest
    {
        return Err(corrupt(
            "scalar snapshot payload count, length or digest differs",
        ));
    }
    if let Some(data) = &mut data {
        data.watermark = footer.snapshot;
    }
    Ok(DecodeOutcome { records, data })
}

#[derive(Debug)]
struct SnapshotRecord {
    tenant: String,
    id: String,
    agent_id: String,
    kind: String,
    event_time: Option<i64>,
}

impl SnapshotRecord {
    fn from_delta(delta: &IndexDelta, snapshot: CommitSeq) -> Result<Self> {
        let valid_from = i64::MIN.to_string();
        let expected_valid = OrderedScalar::Number(OrderedNumber::parse(&valid_from)?);
        let kind = delta
            .fields
            .get("kind")
            .filter(|value| {
                matches!(
                    value.as_str(),
                    "working" | "episodic" | "procedural" | "reflective"
                )
            })
            .ok_or_else(|| contract("scalar snapshot Memory kind is invalid"))?;
        let agent_id = delta
            .fields
            .get("agent_id")
            .filter(|value| !value.is_empty())
            .ok_or_else(|| contract("scalar snapshot Memory agent is missing"))?;
        if delta.operation != DeltaOperation::Upsert
            || delta.commit_seq != snapshot
            || delta.fields.len() != 3
            || delta.fields.get("valid_from") != Some(&valid_from)
            || delta.ordered_fields.get("valid_from") != Some(&expected_valid)
            || !matches!(delta.ordered_fields.len(), 1 | 2)
            || delta.vector.is_some()
            || delta.prior_vector_presence.is_some()
            || !delta.links.is_empty()
            || delta.graph.is_some()
        {
            return Err(contract(
                "scalar snapshot source delta is not the Memory temporal projection",
            ));
        }
        let event_time = delta
            .ordered_fields
            .get("event_time")
            .map(|value| match value {
                OrderedScalar::Number(number) => ordered_i64(number),
                OrderedScalar::String(_) => Err(contract(
                    "scalar snapshot event_time is not a numeric scalar",
                )),
            })
            .transpose()?;
        Ok(Self {
            tenant: delta.tenant.as_str().to_owned(),
            id: delta.resource_id.as_str().to_owned(),
            agent_id: agent_id.clone(),
            kind: kind.clone(),
            event_time,
        })
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let lengths = [
            self.tenant.len(),
            self.id.len(),
            self.agent_id.len(),
            self.kind.len(),
        ];
        let body_bytes = lengths
            .iter()
            .try_fold(RECORD_FIXED_BYTES, |total, length| {
                total
                    .checked_add(*length)
                    .ok_or_else(|| limit("scalar snapshot record bytes overflow"))
            })?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(body_bytes)
            .map_err(|_| limit("scalar snapshot record allocation failed"))?;
        output.push(1);
        output.push(u8::from(self.event_time.is_some()));
        output.extend_from_slice(&0_u16.to_le_bytes());
        for length in lengths {
            output.extend_from_slice(
                &u32::try_from(length)
                    .map_err(|_| limit("scalar snapshot string exceeds u32"))?
                    .to_le_bytes(),
            );
        }
        output.extend_from_slice(&self.event_time.unwrap_or_default().to_le_bytes());
        for value in [&self.tenant, &self.id, &self.agent_id, &self.kind] {
            output.extend_from_slice(value.as_bytes());
        }
        Ok(output)
    }

    fn decode(body: &[u8]) -> Result<Self> {
        if body.len() < RECORD_FIXED_BYTES || body[0] != 1 || body[1] > 1 || get_u16(body, 2)? != 0
        {
            return Err(corrupt("scalar snapshot record header is invalid"));
        }
        let mut cursor = RECORD_FIXED_BYTES;
        let lengths = [
            get_u32(body, 4)? as usize,
            get_u32(body, 8)? as usize,
            get_u32(body, 12)? as usize,
            get_u32(body, 16)? as usize,
        ];
        let event = get_i64(body, 20)?;
        let tenant = take_string(body, &mut cursor, lengths[0])?;
        let id = take_string(body, &mut cursor, lengths[1])?;
        let agent_id = take_string(body, &mut cursor, lengths[2])?;
        let kind = take_string(body, &mut cursor, lengths[3])?;
        if cursor != body.len()
            || TenantId::parse(tenant.clone()).is_err()
            || ResourceId::parse(id.clone()).is_err()
            || agent_id.trim().is_empty()
            || agent_id.len() > 4096
            || !matches!(
                kind.as_str(),
                "working" | "episodic" | "procedural" | "reflective"
            )
        {
            return Err(corrupt("scalar snapshot record content is invalid"));
        }
        Ok(Self {
            tenant,
            id,
            agent_id,
            kind,
            event_time: (body[1] == 1).then_some(event),
        })
    }

    fn insert(self, data: &mut Data) -> Result<()> {
        let key = (self.tenant.clone(), self.id.clone());
        if data.documents.contains_key(&key) {
            return Err(corrupt(
                "scalar snapshot contains a duplicate Memory identity",
            ));
        }
        let valid_from = i64::MIN.to_string();
        let mut ordered_fields = BTreeMap::from([(
            "valid_from".into(),
            OrderedScalar::Number(OrderedNumber::parse(&valid_from)?),
        )]);
        if let Some(event_time) = self.event_time {
            ordered_fields.insert(
                "event_time".into(),
                OrderedScalar::Number(OrderedNumber::parse(&event_time.to_string())?),
            );
        }
        let document = Document {
            fields: BTreeMap::from([
                ("agent_id".into(), self.agent_id),
                ("kind".into(), self.kind),
                ("valid_from".into(), valid_from),
            ]),
            ordered_fields,
            valid_interval: ValidInterval {
                start: i64::MIN,
                end: None,
            },
        };
        add_secondary(data, &key, &document);
        data.documents.insert(key, document);
        Ok(())
    }
}

fn ordered_i64(number: &OrderedNumber) -> Result<i64> {
    let canonical = number.to_string();
    if let Ok(value) = canonical.parse::<i64>() {
        return Ok(value);
    }
    let (digits, exponent) = canonical
        .split_once('e')
        .ok_or_else(|| contract("scalar snapshot event_time is not i64"))?;
    let exponent = exponent
        .parse::<u32>()
        .map_err(|_| contract("scalar snapshot event_time is not an integer"))?;
    let mut value = digits
        .parse::<i128>()
        .map_err(|_| contract("scalar snapshot event_time is not i64"))?;
    for _ in 0..exponent {
        value = value
            .checked_mul(10)
            .ok_or_else(|| contract("scalar snapshot event_time exceeds i64"))?;
    }
    i64::try_from(value).map_err(|_| contract("scalar snapshot event_time exceeds i64"))
}

fn encode_header(
    snapshot: CommitSeq,
    records: u64,
    config_digest: [u8; 32],
    descriptor_digest: [u8; 32],
) -> [u8; HEADER_BYTES] {
    let mut output = [0_u8; HEADER_BYTES];
    output[..8].copy_from_slice(HEADER_MAGIC);
    output[8..10].copy_from_slice(&1_u16.to_le_bytes());
    output[10..12].copy_from_slice(&0_u16.to_le_bytes());
    output[12..16].copy_from_slice(&(HEADER_BYTES as u32).to_le_bytes());
    output[16..24].copy_from_slice(&snapshot.0.to_le_bytes());
    output[24..56].copy_from_slice(&config_digest);
    output[56..88].copy_from_slice(&descriptor_digest);
    output[88..96].copy_from_slice(&records.to_le_bytes());
    let crc = checksum::hash(&output[..CRC_OFFSET]);
    output[CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    output
}

fn validate_header(
    header: &[u8; HEADER_BYTES],
    snapshot: CommitSeq,
    config_digest: [u8; 32],
    descriptor_digest: [u8; 32],
) -> Result<()> {
    if &header[..8] != HEADER_MAGIC
        || get_u16(header, 8)? != 1
        || get_u16(header, 10)? != 0
        || get_u32(header, 12)? != HEADER_BYTES as u32
        || get_u64(header, 16)? != snapshot.0
        || header[24..56] != config_digest
        || header[56..88] != descriptor_digest
        || header[96..CRC_OFFSET].iter().any(|byte| *byte != 0)
        || get_u32(header, CRC_OFFSET)? != checksum::hash(&header[..CRC_OFFSET])
    {
        return Err(corrupt("scalar snapshot header is invalid"));
    }
    Ok(())
}

fn encode_footer(footer: Footer) -> [u8; FOOTER_BYTES] {
    let mut output = [0_u8; FOOTER_BYTES];
    output[..8].copy_from_slice(FOOTER_MAGIC);
    output[8..16].copy_from_slice(&footer.snapshot.0.to_le_bytes());
    output[16..24].copy_from_slice(&footer.records.to_le_bytes());
    output[24..32].copy_from_slice(&footer.payload_bytes.to_le_bytes());
    output[32..40].copy_from_slice(&footer.file_bytes.to_le_bytes());
    output[40..72].copy_from_slice(&footer.payload_digest);
    output[72..104].copy_from_slice(&footer.header_digest);
    let crc = checksum::hash(&output[..CRC_OFFSET]);
    output[CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    output
}

fn decode_footer(bytes: &[u8; FOOTER_BYTES]) -> Result<Footer> {
    if &bytes[..8] != FOOTER_MAGIC
        || bytes[104..CRC_OFFSET].iter().any(|byte| *byte != 0)
        || get_u32(bytes, CRC_OFFSET)? != checksum::hash(&bytes[..CRC_OFFSET])
    {
        return Err(corrupt("scalar snapshot footer is invalid"));
    }
    Ok(Footer {
        snapshot: CommitSeq(get_u64(bytes, 8)?),
        records: get_u64(bytes, 16)?,
        payload_bytes: get_u64(bytes, 24)?,
        file_bytes: get_u64(bytes, 32)?,
        payload_digest: array32(bytes, 40)?,
        header_digest: array32(bytes, 72)?,
    })
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(contract(
            "scalar snapshot requires a canonical BLAKE3 digest",
        ));
    }
    let mut output = [0_u8; 32];
    for (index, byte) in output.iter_mut().enumerate() {
        let offset = index * 2;
        *byte = u8::from_str_radix(&digest.value[offset..offset + 2], 16)
            .map_err(|_| contract("scalar snapshot BLAKE3 digest is not lowercase hex"))?;
    }
    if digest.value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(contract(
            "scalar snapshot BLAKE3 digest is not lowercase hex",
        ));
    }
    Ok(output)
}

fn read_exact(
    source: &std::sync::Arc<dyn cognivium_index_api::ArtifactByteSource>,
    offset: u64,
    output: &mut [u8],
) -> Result<()> {
    source
        .read_exact_at(offset, output)
        .map_err(|error| StableError::new("SCALAR_SNAPSHOT_IO", error.to_string()))
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|error| StableError::new("SCALAR_SNAPSHOT_IO", error.to_string()))
}

fn take_string(bytes: &[u8], cursor: &mut usize, length: usize) -> Result<String> {
    let end = cursor
        .checked_add(length)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("scalar snapshot string exceeds its record"))?;
    let value = std::str::from_utf8(&bytes[*cursor..end])
        .map_err(|_| corrupt("scalar snapshot string is not UTF-8"))?
        .to_owned();
    *cursor = end;
    Ok(value)
}

fn get_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset + 2)
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("scalar snapshot u16 is truncated"))
}

fn get_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("scalar snapshot u32 is truncated"))
}

fn get_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    bytes
        .get(offset..offset + 8)
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("scalar snapshot u64 is truncated"))
}

fn get_i64(bytes: &[u8], offset: usize) -> Result<i64> {
    bytes
        .get(offset..offset + 8)
        .and_then(|value| value.try_into().ok())
        .map(i64::from_le_bytes)
        .ok_or_else(|| corrupt("scalar snapshot i64 is truncated"))
}

fn array32(bytes: &[u8], offset: usize) -> Result<[u8; 32]> {
    bytes
        .get(offset..offset + 32)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| corrupt("scalar snapshot digest is truncated"))
}

fn invalid_config(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_INDEX_CONFIG", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SCALAR_SNAPSHOT_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("SCALAR_SNAPSHOT_LIMIT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("SCALAR_SNAPSHOT_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    mod window;

    use std::cell::Cell;
    use std::io;
    use std::sync::Arc;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::memory::index_delta_memory_bytes;
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactManifest, ArtifactManifestBody,
        ArtifactManifestSeed, ArtifactRangeSnapshot, IndexQuery, ScratchArtifact, ScratchId,
    };
    use cognivium_index_runtime::{ExternalBuildPublication, IndexMemoryRuntime};
    use cognivium_types::{Generation, IndexId, ResourceId, TenantId};

    use super::*;

    #[derive(Debug)]
    struct BytesSource(Vec<u8>);

    impl ArtifactByteSource for BytesSource {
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
            Err(contract("test workspace does not allow scratch"))
        }

        fn open_scratch(&self, _id: ScratchId) -> Result<ScratchArtifact> {
            Err(contract("test workspace does not allow scratch"))
        }

        fn remove_scratch(&mut self, _id: ScratchId) -> Result<()> {
            Err(contract("test workspace does not allow scratch"))
        }

        fn write_final(
            &mut self,
            name: &str,
            emitter: &mut dyn ArtifactFileEmitter,
        ) -> Result<ArtifactFile> {
            let mut bytes = Vec::new();
            emitter.emit(&mut bytes)?;
            if bytes.len() as u64 > emitter.maximum_bytes() {
                return Err(contract("test emitter exceeded its maximum"));
            }
            let file = ArtifactFile {
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
            };
            self.finals.insert(name.into(), bytes);
            Ok(file)
        }

        fn write_seekable_scratch(
            &mut self,
            _emitter: &mut dyn cognivium_index_api::ArtifactSeekableFileEmitter,
        ) -> Result<ScratchArtifact> {
            Err(contract("test workspace does not allow seekable scratch"))
        }

        fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
            let bytes = self
                .finals
                .get(name)
                .ok_or_else(|| contract("test final file is missing"))?
                .clone();
            let metadata = ArtifactFile {
                bytes: bytes.len() as u64,
                digest: Digest::blake3(&bytes),
            };
            Ok(ArtifactRangeFile::new(
                metadata,
                Arc::new(BytesSource(bytes)),
            ))
        }
    }

    #[derive(Debug)]
    struct DeltaSource {
        shape: ExternalBuildSourceShape,
        deltas: std::vec::IntoIter<IndexDelta>,
    }

    impl DeltaSource {
        fn new(snapshot: u64, deltas: Vec<IndexDelta>) -> Self {
            let bytes = deltas
                .iter()
                .map(index_delta_memory_bytes)
                .collect::<Result<Vec<_>>>()
                .unwrap();
            Self {
                shape: ExternalBuildSourceShape {
                    snapshot: CommitSeq(snapshot),
                    maximum_records: deltas.len() as u64,
                    maximum_input_bytes: bytes.iter().sum(),
                    maximum_record_bytes: bytes.iter().copied().max().unwrap_or(0),
                    maximum_text_bytes: deltas
                        .iter()
                        .filter_map(|delta| delta.text.as_ref())
                        .map(|text| text.len() as u64)
                        .max()
                        .unwrap_or(0),
                },
                deltas: deltas.into_iter(),
            }
        }
    }

    impl IndexDeltaSource for DeltaSource {
        fn shape(&self) -> ExternalBuildSourceShape {
            self.shape
        }

        fn next(&mut self) -> Result<Option<IndexDelta>> {
            Ok(self.deltas.next())
        }
    }

    fn delta(
        snapshot: u64,
        tenant: &str,
        id: &str,
        agent: &str,
        kind: &str,
        event_time: Option<i64>,
    ) -> IndexDelta {
        let valid_from = i64::MIN.to_string();
        let mut ordered_fields = BTreeMap::from([(
            "valid_from".into(),
            OrderedScalar::Number(OrderedNumber::parse(&valid_from).unwrap()),
        )]);
        if let Some(event_time) = event_time {
            ordered_fields.insert(
                "event_time".into(),
                OrderedScalar::Number(OrderedNumber::parse(&event_time.to_string()).unwrap()),
            );
        }
        IndexDelta {
            commit_seq: CommitSeq(snapshot),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::from([
                ("agent_id".into(), agent.into()),
                ("kind".into(), kind.into()),
                ("valid_from".into(), valid_from),
            ]),
            ordered_fields,
            text: Some("not persisted 明文".into()),
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        }
    }

    fn fixture() -> (
        PersistentScalarSnapshotProvider,
        Vec<u8>,
        IndexDescriptor,
        ArtifactRangeSnapshot,
    ) {
        let provider = PersistentScalarSnapshotProvider::default();
        let config = provider.normalize_config(b"{}").unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("memory-temporal").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Memory,
            capabilities: provider.capabilities(),
            format: provider.preferred_format(),
            generation: Generation(2),
            config_digest: provider.validate(&config).unwrap(),
        };
        let mut source = DeltaSource::new(
            5,
            vec![
                delta(5, "tenant-a", "memory-a", "agent-a", "episodic", Some(100)),
                delta(5, "tenant-a", "memory-b", "代理-b", "reflective", Some(200)),
                delta(5, "tenant-b", "memory-c", "agent-a", "working", None),
            ],
        );
        let plan = provider
            .external_build_plan(&descriptor, &config, source.shape())
            .unwrap();
        let mut workspace = MemoryWorkspace::default();
        let watermark = IndexWatermark {
            base_seq: CommitSeq(5),
            delta_seq: CommitSeq(5),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let output = provider
            .create_external(descriptor.clone(), &config, plan)
            .unwrap()
            .build(watermark, &mut source, &mut workspace)
            .unwrap();
        assert_eq!(output.receipt.output_records, 3);
        assert_eq!(output.receipt.spill_runs, 0);
        let bytes = workspace.finals.remove(ARTIFACT_FILE).unwrap();
        assert!(
            !bytes
                .windows("not persisted 明文".len())
                .any(|window| { window == "not persisted 明文".as_bytes() })
        );
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        let seed = ArtifactManifestSeed {
            format: descriptor.format,
            key: cognivium_index_api::ArtifactKey {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
            },
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark,
        };
        let body = ArtifactManifestBody {
            seed,
            files: BTreeMap::from([(ARTIFACT_FILE.into(), file.clone())]),
            total_bytes: file.bytes,
        };
        let manifest = ArtifactManifest {
            manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
            body,
        };
        let artifact = ArtifactRangeSnapshot::new(
            manifest,
            BTreeMap::from([(
                ARTIFACT_FILE.into(),
                ArtifactRangeFile::new(file, Arc::new(BytesSource(bytes))),
            )]),
        );
        (provider, config, descriptor, artifact)
    }

    fn artifact_bytes(artifact: &ArtifactRangeSnapshot) -> Vec<u8> {
        let file = artifact.files.get(ARTIFACT_FILE).unwrap();
        let mut bytes = vec![0_u8; file.source.len() as usize];
        file.source.read_exact_at(0, &mut bytes).unwrap();
        bytes
    }

    fn replace_artifact_bytes(artifact: &mut ArtifactRangeSnapshot, bytes: Vec<u8>) {
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        artifact
            .manifest
            .body
            .files
            .insert(ARTIFACT_FILE.into(), file.clone());
        artifact.manifest.body.total_bytes = file.bytes;
        artifact.files.insert(
            ARTIFACT_FILE.into(),
            ArtifactRangeFile::new(file, Arc::new(BytesSource(bytes))),
        );
        refresh_manifest_digest(artifact);
    }

    fn refresh_manifest_digest(artifact: &mut ArtifactRangeSnapshot) {
        artifact.manifest.manifest_digest =
            Digest::blake3(&serde_json::to_vec(&artifact.manifest.body).unwrap());
    }

    fn budget() -> ResourceBudget {
        ResourceBudget::new(100, 8 * 1024 * 1024, Deadline::unbounded())
    }

    #[test]
    fn external_snapshot_round_trips_queries_and_mutable_suffix() {
        let (provider, config, descriptor, artifact) = fixture();
        let plan = provider
            .open_range_memory(&descriptor, &config, &artifact)
            .unwrap();
        let index = provider.open_range(descriptor, &config, artifact).unwrap();
        assert!(index.resident_memory_bytes().unwrap() <= plan.retained_bytes);
        let exact = index
            .search(
                &IndexQuery::Exact {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "agent_id".into(),
                    value: "代理-b".into(),
                    snapshot: CommitSeq(5),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(exact.ids.len(), 1);
        let range = index
            .search(
                &IndexQuery::Range {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    field: "event_time".into(),
                    lower: Some(OrderedScalar::Number(OrderedNumber::parse("150").unwrap())),
                    upper: Some(OrderedScalar::Number(OrderedNumber::parse("250").unwrap())),
                    include_lower: true,
                    include_upper: false,
                    limit: 10,
                    snapshot: CommitSeq(5),
                },
                &mut budget(),
            )
            .unwrap();
        assert_eq!(range.ids.len(), 1);
        index
            .apply(&[
                delta(
                    6,
                    "tenant-a",
                    "memory-b",
                    "agent-updated",
                    "reflective",
                    Some(300),
                ),
                IndexDelta {
                    operation: DeltaOperation::Delete,
                    commit_seq: CommitSeq(7),
                    ..delta(7, "tenant-a", "memory-a", "agent-a", "episodic", Some(100))
                },
            ])
            .unwrap();
        index.verify().unwrap();
        assert_eq!(index.watermark().delta_seq, CommitSeq(7));
    }

    #[test]
    fn single_record_open_plan_covers_resident_ownership() {
        let record = SnapshotRecord {
            tenant: "t".into(),
            id: "i".into(),
            agent_id: "a".into(),
            kind: "working".into(),
            event_time: Some(1),
        };
        let payload_bytes =
            checked_add(record.encode().unwrap().len() as u64, RECORD_FRAME_BYTES).unwrap();
        let mut data = Data::default();
        record.insert(&mut data).unwrap();
        let actual = memory::resident(&data).unwrap();
        let plan = open_memory_plan(
            SnapshotConfig::default(),
            Footer {
                snapshot: CommitSeq(1),
                records: 1,
                payload_bytes,
                file_bytes: checked_add(
                    checked_add(HEADER_BYTES as u64, payload_bytes).unwrap(),
                    FOOTER_BYTES as u64,
                )
                .unwrap(),
                payload_digest: [0; 32],
                header_digest: [0; 32],
            },
        )
        .unwrap();
        assert!(actual <= plan.retained_bytes);
    }

    #[test]
    fn one_byte_short_build_and_open_fail_before_provider_work() {
        let (provider, config, descriptor, artifact) = fixture();
        let mut source = DeltaSource::new(
            5,
            vec![delta(
                5,
                "tenant-a",
                "memory-a",
                "agent-a",
                "episodic",
                Some(100),
            )],
        );
        let build_plan = provider
            .external_build_plan(&descriptor, &config, source.shape())
            .unwrap();
        let build_limit =
            usize::try_from(build_plan.memory.with_owner_overhead().unwrap().peak_bytes - 1)
                .unwrap();
        let build_runtime = IndexMemoryRuntime::isolated(build_limit);
        let publisher_called = Cell::new(false);
        let result: Result<ExternalBuildPublication<()>> = build_runtime.build_external_with(
            &provider,
            descriptor.clone(),
            &config,
            artifact.manifest.body.seed.clone(),
            &mut source,
            |_seed, _source, _plan, _builder| {
                publisher_called.set(true);
                unreachable!("publisher must not run before build memory admission")
            },
        );
        assert_eq!(result.unwrap_err().code, "INDEX_MEMORY");
        assert!(!publisher_called.get());
        assert_eq!(build_runtime.snapshot().memory.used, 0);

        let open_plan = provider
            .open_range_memory(&descriptor, &config, &artifact)
            .unwrap();
        let open_limit =
            usize::try_from(open_plan.with_owner_overhead().unwrap().peak_bytes - 1).unwrap();
        let open_runtime = IndexMemoryRuntime::isolated(open_limit);
        assert_eq!(
            open_runtime
                .open_range(&provider, descriptor, &config, artifact)
                .unwrap_err()
                .code,
            "INDEX_MEMORY"
        );
        assert_eq!(open_runtime.snapshot().open_admissions, 0);
        assert_eq!(open_runtime.snapshot().memory.used, 0);
    }

    #[test]
    fn config_descriptor_and_artifact_corruption_fail_closed() {
        let provider = PersistentScalarSnapshotProvider::default();
        assert!(provider.normalize_config(br#"{"unknown":true}"#).is_err());
        let (provider, config, descriptor, artifact) = fixture();
        let mut wrong_domain = descriptor.clone();
        wrong_domain.domain = Domain::Resource;
        let mut wrong_id = descriptor.clone();
        wrong_id.id = IndexId::parse("resource-current").unwrap();
        let mut wrong_provider = descriptor.clone();
        wrong_provider.provider = ProviderId::parse("builtin.scalar").unwrap();
        let mut wrong_format = descriptor.clone();
        wrong_format.format.minor += 1;
        let mut wrong_capabilities = descriptor.clone();
        wrong_capabilities
            .capabilities
            .queries
            .remove(&QueryCapability::NumericRange);
        let mut wrong_config = descriptor.clone();
        wrong_config.config_digest = Digest::blake3(b"wrong");
        let mut wrong_generation = descriptor.clone();
        wrong_generation.generation = Generation(3);
        for wrong in [
            wrong_domain,
            wrong_id,
            wrong_provider,
            wrong_format,
            wrong_capabilities,
            wrong_config,
            wrong_generation,
        ] {
            assert!(
                provider
                    .open_range_memory(&wrong, &config, &artifact)
                    .is_err()
            );
        }

        for mutate in [
            |bytes: &mut Vec<u8>| bytes[0] ^= 1,
            |bytes: &mut Vec<u8>| {
                let index = bytes.len() - 1;
                bytes[index] ^= 1;
            },
        ] {
            let mut malformed = artifact.clone();
            let mut bytes = artifact_bytes(&malformed);
            mutate(&mut bytes);
            replace_artifact_bytes(&mut malformed, bytes);
            assert!(
                provider
                    .open_range_memory(&descriptor, &config, &malformed)
                    .is_err()
            );
        }

        let mut truncated = artifact.clone();
        let mut bytes = artifact_bytes(&truncated);
        bytes.truncate(HEADER_BYTES + FOOTER_BYTES - 1);
        replace_artifact_bytes(&mut truncated, bytes);
        assert!(
            provider
                .open_range_memory(&descriptor, &config, &truncated)
                .is_err()
        );

        let mut wrong_snapshot = artifact.clone();
        wrong_snapshot.manifest.body.seed.watermark.base_seq = CommitSeq(6);
        wrong_snapshot.manifest.body.seed.watermark.delta_seq = CommitSeq(6);
        refresh_manifest_digest(&mut wrong_snapshot);
        assert!(
            provider
                .open_range_memory(&descriptor, &config, &wrong_snapshot)
                .is_err()
        );

        let mut extra = artifact.clone();
        let extra_bytes = vec![1_u8];
        let extra_file = ArtifactFile {
            bytes: 1,
            digest: Digest::blake3(&extra_bytes),
        };
        extra
            .manifest
            .body
            .files
            .insert("extra".into(), extra_file.clone());
        extra.manifest.body.total_bytes += 1;
        extra.files.insert(
            "extra".into(),
            ArtifactRangeFile::new(extra_file, Arc::new(BytesSource(extra_bytes))),
        );
        refresh_manifest_digest(&mut extra);
        assert!(
            provider
                .open_range_memory(&descriptor, &config, &extra)
                .is_err()
        );

        let mut missing = artifact.clone();
        missing.manifest.body.files.remove(ARTIFACT_FILE);
        missing.manifest.body.total_bytes = 0;
        missing.files.remove(ARTIFACT_FILE);
        refresh_manifest_digest(&mut missing);
        assert!(
            provider
                .open_range_memory(&descriptor, &config, &missing)
                .is_err()
        );

        let mut bytes = artifact_bytes(&artifact);
        let index = HEADER_BYTES + 8;
        bytes[index] ^= 1;
        let mut corrupt = artifact;
        replace_artifact_bytes(&mut corrupt, bytes);
        assert!(
            provider
                .open_range_memory(&descriptor, &config, &corrupt)
                .is_ok()
        );
        assert!(provider.open_range(descriptor, &config, corrupt).is_err());
    }

    #[test]
    fn source_limits_and_emission_drift_fail_before_receipt() {
        let (provider, _config, descriptor, _artifact) = fixture();
        let cardinality_config = provider
            .normalize_config(br#"{"maximum_documents":1}"#)
            .unwrap();
        let mut cardinality_descriptor = descriptor.clone();
        cardinality_descriptor.config_digest = provider.validate(&cardinality_config).unwrap();
        let cardinality_source = DeltaSource::new(
            5,
            vec![
                delta(5, "tenant-a", "a", "agent", "working", None),
                delta(5, "tenant-a", "b", "agent", "working", None),
            ],
        );
        assert_eq!(
            provider
                .external_build_plan(
                    &cardinality_descriptor,
                    &cardinality_config,
                    cardinality_source.shape(),
                )
                .unwrap_err()
                .code,
            "SCALAR_SNAPSHOT_LIMIT"
        );

        let artifact_config = provider
            .normalize_config(br#"{"maximum_artifact_bytes":256}"#)
            .unwrap();
        let mut artifact_descriptor = descriptor.clone();
        artifact_descriptor.config_digest = provider.validate(&artifact_config).unwrap();
        let artifact_source =
            DeltaSource::new(5, vec![delta(5, "tenant-a", "a", "agent", "working", None)]);
        assert_eq!(
            provider
                .external_build_plan(
                    &artifact_descriptor,
                    &artifact_config,
                    artifact_source.shape(),
                )
                .unwrap_err()
                .code,
            "SCALAR_SNAPSHOT_LIMIT"
        );

        let record_config = provider
            .normalize_config(br#"{"maximum_record_bytes":4096}"#)
            .unwrap();
        let mut record_descriptor = descriptor.clone();
        record_descriptor.config_digest = provider.validate(&record_config).unwrap();
        let mut record_source = DeltaSource::new(
            5,
            vec![delta(5, &"t".repeat(4096), "a", "agent", "working", None)],
        );
        let record_plan = provider
            .external_build_plan(&record_descriptor, &record_config, record_source.shape())
            .unwrap();
        let mut workspace = MemoryWorkspace::default();
        assert_eq!(
            provider
                .create_external(record_descriptor, &record_config, record_plan)
                .unwrap()
                .build(
                    IndexWatermark {
                        base_seq: CommitSeq(5),
                        delta_seq: CommitSeq(5),
                        schema_generation: Generation(0),
                        policy_generation: Generation(0),
                    },
                    &mut record_source,
                    &mut workspace,
                )
                .unwrap_err()
                .code,
            "SCALAR_SNAPSHOT_LIMIT"
        );
        assert!(workspace.finals.is_empty());

        let config = provider.normalize_config(b"{}").unwrap();
        let mut drift_source =
            DeltaSource::new(5, vec![delta(5, "tenant-a", "a", "agent", "working", None)]);
        drift_source.shape.maximum_records = 2;
        drift_source.shape.maximum_input_bytes *= 2;
        let drift_plan = provider
            .external_build_plan(&descriptor, &config, drift_source.shape())
            .unwrap();
        let mut workspace = MemoryWorkspace::default();
        assert_eq!(
            provider
                .create_external(descriptor, &config, drift_plan)
                .unwrap()
                .build(
                    IndexWatermark {
                        base_seq: CommitSeq(5),
                        delta_seq: CommitSeq(5),
                        schema_generation: Generation(0),
                        policy_generation: Generation(0),
                    },
                    &mut drift_source,
                    &mut workspace,
                )
                .unwrap_err()
                .code,
            "SCALAR_SNAPSHOT_CONTRACT"
        );
        assert!(workspace.finals.is_empty());
    }

    #[test]
    fn empty_snapshot_is_a_verified_generation() {
        let provider = PersistentScalarSnapshotProvider::default();
        let config = provider.normalize_config(b"{}").unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("memory-temporal").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Memory,
            capabilities: provider.capabilities(),
            format: provider.preferred_format(),
            generation: Generation(2),
            config_digest: provider.validate(&config).unwrap(),
        };
        let mut source = DeltaSource::new(1, Vec::new());
        let plan = provider
            .external_build_plan(&descriptor, &config, source.shape())
            .unwrap();
        let mut workspace = MemoryWorkspace::default();
        let output = provider
            .create_external(descriptor, &config, plan)
            .unwrap()
            .build(
                IndexWatermark {
                    base_seq: CommitSeq(1),
                    delta_seq: CommitSeq(1),
                    schema_generation: Generation(0),
                    policy_generation: Generation(0),
                },
                &mut source,
                &mut workspace,
            )
            .unwrap();
        assert_eq!(output.receipt.output_records, 0);
        assert_eq!(
            workspace.finals[ARTIFACT_FILE].len(),
            HEADER_BYTES + FOOTER_BYTES
        );
    }
}
