//! Canonical External Sort wire for partition-locality ordered vector authority.

use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_external_sort::{
    DuplicatePolicy, RunCompression, RunReader, SortPlan, SortRecord, SourceShape,
};
use cognivium_index_api::partitioning::{
    LocalityKey, VectorPartitionAssignment, VectorPartitionModel,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactSourceCursor, ScratchArtifact, ScratchId,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};
use serde::Serialize;

use crate::artifact_sort::{
    ArtifactSortErrorDomain, ArtifactSortReceipt, EncodedSortRecordSource, sort_artifact_records,
};

const KEY_MAGIC: &[u8; 8] = b"CGVPLK01";
const VALUE_MAGIC: &[u8; 8] = b"CGVPLV01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const VALUE_HEADER_BYTES: usize = 64;
const VALUE_FIXED_BYTES: u64 = VALUE_HEADER_BYTES as u64 + 4;
const KEY_FIXED_BYTES: u64 = 8 + 1 + 4 + LocalityKey::BYTES as u64 + 1;
const SORT_ERRORS: ArtifactSortErrorDomain = ArtifactSortErrorDomain {
    contract_code: "PAGED_VECTOR_PARTITION_LOCALITY_SORT_CONTRACT",
    corrupt_code: "PAGED_VECTOR_PARTITION_LOCALITY_CORRUPT",
    limit_code: "PAGED_VECTOR_PARTITION_LOCALITY_LIMIT",
    subject: "partition-locality",
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionLocalityIdentity {
    pub dimension: u32,
    pub partition_count: u32,
}

impl PartitionLocalityIdentity {
    pub fn validate(self) -> Result<Self> {
        if self.dimension == 0
            || self.dimension > 65_536
            || self.partition_count == 0
            || self.partition_count > 1_048_576
        {
            return Err(limit("partition-locality identity is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionLocalityKey {
    pub tenant: TenantId,
    pub partition_ordinal: u32,
    pub locality_key: LocalityKey,
    pub resource_id: ResourceId,
}

impl PartitionLocalityKey {
    pub fn new(
        tenant: TenantId,
        partition_ordinal: u32,
        locality_key: LocalityKey,
        resource_id: ResourceId,
    ) -> Self {
        Self {
            tenant,
            partition_ordinal,
            locality_key,
            resource_id,
        }
    }

    fn validate(&self, identity: PartitionLocalityIdentity) -> Result<()> {
        identity.validate()?;
        if self.partition_ordinal >= identity.partition_count
            || self.tenant.as_str().len() > crate::config::MAX_STRING_BYTES
            || self.resource_id.as_str().len() > crate::config::MAX_STRING_BYTES
        {
            return Err(corrupt("partition-locality key is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLocalityRecord {
    pub key: PartitionLocalityKey,
    pub source_commit: CommitSeq,
    pub vector: Vec<f32>,
}

impl PartitionLocalityRecord {
    pub fn assignment(&self) -> VectorPartitionAssignment {
        VectorPartitionAssignment {
            partition_ordinal: self.key.partition_ordinal,
            locality_key: self.key.locality_key,
        }
    }

    fn validate(&self, identity: PartitionLocalityIdentity) -> Result<()> {
        self.key.validate(identity)?;
        if self.vector.len() != identity.dimension as usize
            || self.vector.iter().any(|value| !value.is_finite())
        {
            return Err(corrupt("partition-locality vector is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PartitionLocalityShape {
    pub record_count: u64,
    pub tenant_bytes: u64,
    pub resource_id_bytes: u64,
    pub maximum_tuple_bytes: u32,
    pub dimension: u32,
}

impl PartitionLocalityShape {
    pub fn from_records(
        records: &[PartitionLocalityRecord],
        identity: PartitionLocalityIdentity,
    ) -> Result<Self> {
        let mut accumulator = PartitionLocalityShapeAccumulator::new(identity)?;
        for record in records {
            accumulator.push(record)?;
        }
        accumulator.finish()
    }

    pub fn validate(self) -> Result<Self> {
        if self.record_count == 0 {
            if self.tenant_bytes != 0
                || self.resource_id_bytes != 0
                || self.maximum_tuple_bytes != 0
                || self.dimension == 0
                || self.dimension > 65_536
            {
                return Err(limit("empty partition-locality shape is invalid"));
            }
            return Ok(self);
        }
        let total_tuple = self
            .tenant_bytes
            .checked_add(self.resource_id_bytes)
            .ok_or_else(|| limit("partition-locality tuple total overflows"))?;
        let minimum_tuple = self
            .record_count
            .checked_mul(2)
            .ok_or_else(|| limit("partition-locality minimum tuple bytes overflow"))?;
        let maximum_component_total = self
            .record_count
            .checked_mul(crate::config::MAX_STRING_BYTES as u64)
            .ok_or_else(|| limit("partition-locality component byte limit overflows"))?;
        if self.dimension == 0
            || self.dimension > 65_536
            || self.maximum_tuple_bytes == 0
            || self.maximum_tuple_bytes as usize > crate::config::MAX_STRING_BYTES * 2
            || u64::from(self.maximum_tuple_bytes) > total_tuple
            || total_tuple < minimum_tuple
            || self.tenant_bytes > maximum_component_total
            || self.resource_id_bytes > maximum_component_total
        {
            return Err(limit("partition-locality shape is invalid"));
        }
        Ok(self)
    }

    pub fn sort_source_shape(self) -> Result<SourceShape> {
        let shape = self.validate()?;
        let key_bytes = shape
            .record_count
            .checked_mul(KEY_FIXED_BYTES)
            .and_then(|value| {
                shape
                    .tenant_bytes
                    .checked_add(shape.resource_id_bytes)
                    .and_then(|components| components.checked_mul(2))
                    .and_then(|components| value.checked_add(components))
            })
            .ok_or_else(|| limit("partition-locality sort key bytes overflow"))?;
        let vector_bytes = u64::from(shape.dimension)
            .checked_mul(4)
            .ok_or_else(|| limit("partition-locality vector bytes overflow"))?;
        let value_per_record = VALUE_FIXED_BYTES
            .checked_add(vector_bytes)
            .ok_or_else(|| limit("partition-locality value bytes overflow"))?;
        let maximum_key_bytes = if shape.record_count == 0 {
            0
        } else {
            u64::from(shape.maximum_tuple_bytes)
                .checked_mul(2)
                .and_then(|value| value.checked_add(KEY_FIXED_BYTES))
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| limit("partition-locality maximum key bytes overflow"))?
        };
        SourceShape {
            records: shape.record_count,
            key_bytes,
            value_bytes: shape
                .record_count
                .checked_mul(value_per_record)
                .ok_or_else(|| limit("partition-locality sort value bytes overflow"))?,
            maximum_key_bytes,
            maximum_value_bytes: if shape.record_count == 0 {
                0
            } else {
                u32::try_from(value_per_record)
                    .map_err(|_| limit("partition-locality maximum value exceeds u32"))?
            },
        }
        .validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionLocalityShapeAccumulator {
    identity: PartitionLocalityIdentity,
    shape: PartitionLocalityShape,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLocalityAuthorityRecord {
    pub tenant: TenantId,
    pub resource_id: ResourceId,
    pub source_commit: CommitSeq,
    pub vector: Vec<f32>,
}

impl PartitionLocalityAuthorityRecord {
    fn validate(&self, identity: PartitionLocalityIdentity) -> Result<()> {
        identity.validate()?;
        if self.tenant.as_str().len() > crate::config::MAX_STRING_BYTES
            || self.resource_id.as_str().len() > crate::config::MAX_STRING_BYTES
            || self.vector.len() != identity.dimension as usize
            || self.vector.iter().any(|value| !value.is_finite())
        {
            return Err(corrupt("partition-locality authority record is invalid"));
        }
        Ok(())
    }
}

pub trait PartitionLocalityAuthoritySource: Debug {
    fn next_authority(&mut self) -> Result<Option<PartitionLocalityAuthorityRecord>>;
}

pub fn profile_partition_locality_authority(
    source: &mut dyn PartitionLocalityAuthoritySource,
    identity: PartitionLocalityIdentity,
) -> Result<PartitionLocalityShape> {
    let mut shape = PartitionLocalityShapeAccumulator::new(identity)?;
    let mut previous = None::<(TenantId, ResourceId)>;
    while let Some(record) = source.next_authority()? {
        record.validate(identity)?;
        if previous.as_ref().is_some_and(|(tenant, resource)| {
            (tenant, resource) >= (&record.tenant, &record.resource_id)
        }) {
            return Err(corrupt(
                "partition-locality authority profile source is not strictly ordered",
            ));
        }
        shape.push_key(&record.tenant, &record.resource_id)?;
        previous = Some((record.tenant, record.resource_id));
    }
    shape.finish()
}

pub struct PartitionLocalityAssignmentSource<'a> {
    source: &'a mut dyn PartitionLocalityAuthoritySource,
    model: &'a dyn VectorPartitionModel,
    budget: &'a mut ResourceBudget,
    identity: PartitionLocalityIdentity,
    frozen_shape: PartitionLocalityShape,
    observed: PartitionLocalityShapeAccumulator,
    previous: Option<(TenantId, ResourceId)>,
    finished: bool,
}

impl std::fmt::Debug for PartitionLocalityAssignmentSource<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PartitionLocalityAssignmentSource")
            .field("identity", &self.identity)
            .field("frozen_shape", &self.frozen_shape)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl<'a> PartitionLocalityAssignmentSource<'a> {
    pub fn new(
        source: &'a mut dyn PartitionLocalityAuthoritySource,
        model: &'a dyn VectorPartitionModel,
        budget: &'a mut ResourceBudget,
        shape: PartitionLocalityShape,
        identity: PartitionLocalityIdentity,
    ) -> Result<Self> {
        let identity = identity.validate()?;
        let shape = shape.validate()?;
        model.verify()?;
        let spec = model.spec();
        let model_shape = model.shape();
        if shape.dimension != identity.dimension
            || spec.dimension != identity.dimension
            || spec.partition_count != identity.partition_count
            || model_shape.dimension != identity.dimension
            || model_shape.partition_count != identity.partition_count
            || model_shape.locality_key_bytes != LocalityKey::BYTES as u8
        {
            return Err(contract(
                "partition-locality assignment model, shape, and identity disagree",
            ));
        }
        Ok(Self {
            source,
            model,
            budget,
            identity,
            frozen_shape: shape,
            observed: PartitionLocalityShapeAccumulator::new(identity)?,
            previous: None,
            finished: false,
        })
    }

    fn finish_source(&mut self) -> Result<()> {
        let observed = self.observed.shape.validate()?;
        if observed != self.frozen_shape {
            return Err(contract(
                "partition-locality authority disagrees with its frozen shape",
            ));
        }
        self.finished = true;
        Ok(())
    }
}

impl PartitionLocalityRecordSource for PartitionLocalityAssignmentSource<'_> {
    fn next_record(&mut self) -> Result<Option<PartitionLocalityRecord>> {
        if self.finished {
            return Ok(None);
        }
        let Some(record) = self.source.next_authority()? else {
            self.finish_source()?;
            return Ok(None);
        };
        record.validate(self.identity)?;
        if self.previous.as_ref().is_some_and(|(tenant, resource)| {
            (tenant, resource) >= (&record.tenant, &record.resource_id)
        }) {
            return Err(corrupt(
                "partition-locality authority source is not strictly ordered",
            ));
        }
        let mut observed = self.observed;
        observed.push_key(&record.tenant, &record.resource_id)?;
        if observed.shape.record_count > self.frozen_shape.record_count
            || observed.shape.tenant_bytes > self.frozen_shape.tenant_bytes
            || observed.shape.resource_id_bytes > self.frozen_shape.resource_id_bytes
            || observed.shape.maximum_tuple_bytes > self.frozen_shape.maximum_tuple_bytes
        {
            return Err(contract(
                "partition-locality authority exceeds its frozen shape",
            ));
        }
        let assignment = self.model.assign(&record.vector, self.budget)?;
        if assignment.partition_ordinal >= self.identity.partition_count {
            return Err(corrupt(
                "partition model returned an out-of-range assignment",
            ));
        }
        self.observed = observed;
        self.previous = Some((record.tenant.clone(), record.resource_id.clone()));
        Ok(Some(PartitionLocalityRecord {
            key: PartitionLocalityKey::new(
                record.tenant,
                assignment.partition_ordinal,
                assignment.locality_key,
                record.resource_id,
            ),
            source_commit: record.source_commit,
            vector: record.vector,
        }))
    }
}

impl PartitionLocalityShapeAccumulator {
    pub fn new(identity: PartitionLocalityIdentity) -> Result<Self> {
        let identity = identity.validate()?;
        Ok(Self {
            identity,
            shape: PartitionLocalityShape {
                dimension: identity.dimension,
                ..PartitionLocalityShape::default()
            },
        })
    }

    pub fn push(&mut self, record: &PartitionLocalityRecord) -> Result<()> {
        record.validate(self.identity)?;
        self.push_key(&record.key.tenant, &record.key.resource_id)
    }

    pub fn push_key(&mut self, tenant: &TenantId, resource_id: &ResourceId) -> Result<()> {
        let tenant_bytes = tenant.as_str().len();
        let resource_bytes = resource_id.as_str().len();
        if tenant_bytes > crate::config::MAX_STRING_BYTES
            || resource_bytes > crate::config::MAX_STRING_BYTES
        {
            return Err(limit(
                "partition-locality shape key exceeds the string limit",
            ));
        }
        self.shape.record_count = self
            .shape
            .record_count
            .checked_add(1)
            .ok_or_else(|| limit("partition-locality shape record count overflows"))?;
        self.shape.tenant_bytes = self
            .shape
            .tenant_bytes
            .checked_add(tenant_bytes as u64)
            .ok_or_else(|| limit("partition-locality tenant bytes overflow"))?;
        self.shape.resource_id_bytes = self
            .shape
            .resource_id_bytes
            .checked_add(resource_bytes as u64)
            .ok_or_else(|| limit("partition-locality resource ID bytes overflow"))?;
        let tuple_bytes = tenant_bytes
            .checked_add(resource_bytes)
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| limit("partition-locality tuple bytes exceed u32"))?;
        self.shape.maximum_tuple_bytes = self.shape.maximum_tuple_bytes.max(tuple_bytes);
        Ok(())
    }

    pub fn finish(self) -> Result<PartitionLocalityShape> {
        self.shape.validate()
    }
}

pub fn encode_partition_locality_record(
    record: &PartitionLocalityRecord,
    identity: PartitionLocalityIdentity,
) -> Result<(Vec<u8>, Vec<u8>)> {
    record.validate(identity)?;
    let key = encode_key(&record.key)?;
    let vector_bytes = record
        .vector
        .len()
        .checked_mul(4)
        .ok_or_else(|| limit("partition-locality vector bytes overflow"))?;
    let capacity = VALUE_HEADER_BYTES
        .checked_add(vector_bytes)
        .and_then(|value| value.checked_add(4))
        .ok_or_else(|| limit("partition-locality value length overflows"))?;
    let mut value = Vec::new();
    value
        .try_reserve_exact(capacity)
        .map_err(|_| limit("partition-locality value allocation failed"))?;
    value.extend_from_slice(VALUE_MAGIC);
    value.extend_from_slice(&MAJOR.to_le_bytes());
    value.extend_from_slice(&MINOR.to_le_bytes());
    value.extend_from_slice(&(VALUE_HEADER_BYTES as u32).to_le_bytes());
    value.extend_from_slice(&identity.dimension.to_le_bytes());
    value.extend_from_slice(&0_u32.to_le_bytes());
    value.extend_from_slice(&record.source_commit.0.to_le_bytes());
    value.extend_from_slice(blake3::hash(&key).as_bytes());
    debug_assert_eq!(value.len(), VALUE_HEADER_BYTES);
    for component in &record.vector {
        value.extend_from_slice(&component.to_bits().to_le_bytes());
    }
    let crc = checksum::hash(&value);
    value.extend_from_slice(&crc.to_le_bytes());
    Ok((key, value))
}

pub fn decode_partition_locality_record(
    key: &[u8],
    value: &[u8],
    identity: PartitionLocalityIdentity,
) -> Result<PartitionLocalityRecord> {
    identity.validate()?;
    let key = decode_key(key)?;
    key.validate(identity)?;
    let vector_bytes = usize::try_from(identity.dimension)
        .ok()
        .and_then(|value| value.checked_mul(4))
        .ok_or_else(|| limit("partition-locality vector length exceeds address space"))?;
    let expected = VALUE_HEADER_BYTES
        .checked_add(vector_bytes)
        .and_then(|value| value.checked_add(4))
        .ok_or_else(|| limit("partition-locality value length overflows"))?;
    if value.len() != expected || value[..8] != VALUE_MAGIC[..] {
        return Err(corrupt(
            "partition-locality value length or magic is invalid",
        ));
    }
    let stored_crc = u32::from_le_bytes(value[value.len() - 4..].try_into().unwrap());
    if checksum::hash(&value[..value.len() - 4]) != stored_crc {
        return Err(corrupt("partition-locality value checksum is invalid"));
    }
    let major = u16::from_le_bytes(value[8..10].try_into().unwrap());
    let minor = u16::from_le_bytes(value[10..12].try_into().unwrap());
    let header_bytes = u32::from_le_bytes(value[12..16].try_into().unwrap()) as usize;
    let dimension = u32::from_le_bytes(value[16..20].try_into().unwrap());
    let reserved = u32::from_le_bytes(value[20..24].try_into().unwrap());
    let source_commit = CommitSeq(u64::from_le_bytes(value[24..32].try_into().unwrap()));
    if major != MAJOR || minor != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition-locality value version is unsupported",
        ));
    }
    if header_bytes != VALUE_HEADER_BYTES
        || dimension != identity.dimension
        || reserved != 0
        || value[32..64] != blake3::hash(&encode_key(&key)?).as_bytes()[..]
    {
        return Err(corrupt(
            "partition-locality value identity or key binding is invalid",
        ));
    }
    let mut vector = Vec::new();
    vector
        .try_reserve_exact(identity.dimension as usize)
        .map_err(|_| limit("partition-locality vector allocation failed"))?;
    for chunk in value[VALUE_HEADER_BYTES..value.len() - 4]
        .as_chunks::<4>()
        .0
    {
        let component = f32::from_bits(u32::from_le_bytes(*chunk));
        if !component.is_finite() {
            return Err(corrupt("partition-locality vector is not finite"));
        }
        vector.push(component);
    }
    let record = PartitionLocalityRecord {
        key,
        source_commit,
        vector,
    };
    record.validate(identity)?;
    Ok(record)
}

pub fn validate_partition_locality_sort_plan(
    plan: SortPlan,
    shape: PartitionLocalityShape,
    allow_empty: bool,
) -> Result<SortPlan> {
    let plan = plan.validate()?;
    if plan.shape != shape.sort_source_shape()?
        || plan.policy.duplicate_policy != DuplicatePolicy::Reject
        || plan.policy.run_compression != RunCompression::Raw
        || (!allow_empty && shape.record_count == 0)
    {
        return Err(corrupt(
            "partition-locality external sort plan is incompatible",
        ));
    }
    Ok(plan)
}

pub trait PartitionLocalityRecordSource: Debug {
    fn next_record(&mut self) -> Result<Option<PartitionLocalityRecord>>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionLocalitySortReceipt {
    pub source_records: u64,
    pub source_key_bytes: u64,
    pub source_value_bytes: u64,
    pub initial_runs: u32,
    pub merge_passes: u16,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
    pub final_run_bytes: u64,
}

impl From<ArtifactSortReceipt> for PartitionLocalitySortReceipt {
    fn from(receipt: ArtifactSortReceipt) -> Self {
        Self {
            source_records: receipt.source_records,
            source_key_bytes: receipt.source_key_bytes,
            source_value_bytes: receipt.source_value_bytes,
            initial_runs: receipt.initial_runs,
            merge_passes: receipt.merge_passes,
            scratch_peak_bytes: receipt.scratch_peak_bytes,
            scratch_peak_entries: receipt.scratch_peak_entries,
            final_run_bytes: receipt.final_run_bytes,
        }
    }
}

#[derive(Debug)]
pub struct PartitionLocalitySortedRun {
    artifact: ScratchArtifact,
    plan: SortPlan,
    shape: PartitionLocalityShape,
    identity: PartitionLocalityIdentity,
}

impl PartitionLocalitySortedRun {
    pub const fn scratch_id(&self) -> ScratchId {
        self.artifact.id
    }

    pub fn artifact(&self) -> &ScratchArtifact {
        &self.artifact
    }

    pub fn cursor(&self) -> Result<PartitionLocalityExternalRunCursor> {
        PartitionLocalityExternalRunCursor::open(
            self.artifact.source.clone(),
            self.plan,
            self.shape,
            self.identity,
        )
    }
}

#[derive(Debug)]
pub struct PartitionLocalitySortOutput {
    pub run: Option<PartitionLocalitySortedRun>,
    pub receipt: PartitionLocalitySortReceipt,
}

pub fn sort_partition_locality_records(
    source: &mut dyn PartitionLocalityRecordSource,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: SortPlan,
    shape: PartitionLocalityShape,
    identity: PartitionLocalityIdentity,
) -> Result<PartitionLocalitySortOutput> {
    let identity = identity.validate()?;
    let shape = shape.validate()?;
    if shape.dimension != identity.dimension {
        return Err(corrupt(
            "partition-locality sort shape and identity disagree",
        ));
    }
    let plan = validate_partition_locality_sort_plan(plan, shape, true)?;
    let mut source = PartitionLocalityEncodedSource { source, identity };
    let output = sort_artifact_records(&mut source, workspace, plan, SORT_ERRORS)?;
    Ok(PartitionLocalitySortOutput {
        run: output.run.map(|run| {
            let (artifact, plan) = run.into_parts();
            PartitionLocalitySortedRun {
                artifact,
                plan,
                shape,
                identity,
            }
        }),
        receipt: output.receipt.into(),
    })
}

#[derive(Debug)]
struct PartitionLocalityEncodedSource<'a> {
    source: &'a mut dyn PartitionLocalityRecordSource,
    identity: PartitionLocalityIdentity,
}

impl EncodedSortRecordSource for PartitionLocalityEncodedSource<'_> {
    fn next_sort_record(&mut self) -> Result<Option<SortRecord>> {
        self.source
            .next_record()?
            .map(|record| {
                let (key, value) = encode_partition_locality_record(&record, self.identity)?;
                SortRecord::new(key, value)
            })
            .transpose()
    }
}

#[derive(Debug)]
pub struct PartitionLocalityExternalRunCursor {
    reader: RunReader<ArtifactSourceCursor>,
    identity: PartitionLocalityIdentity,
}

impl PartitionLocalityExternalRunCursor {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        plan: SortPlan,
        shape: PartitionLocalityShape,
        identity: PartitionLocalityIdentity,
    ) -> Result<Self> {
        let plan = validate_partition_locality_sort_plan(plan, shape, false)?;
        if shape.dimension != identity.validate()?.dimension {
            return Err(corrupt(
                "partition-locality run shape and identity disagree",
            ));
        }
        Ok(Self {
            reader: RunReader::open(ArtifactSourceCursor::new(source), plan)?,
            identity,
        })
    }

    pub fn record_count(&self) -> u64 {
        self.reader.record_count()
    }

    pub fn next_record(&mut self) -> Result<Option<PartitionLocalityRecord>> {
        self.reader
            .next_record()?
            .map(|record| {
                decode_partition_locality_record(record.key(), record.value(), self.identity)
            })
            .transpose()
    }
}

fn encode_key(key: &PartitionLocalityKey) -> Result<Vec<u8>> {
    let tenant = key.tenant.as_str().as_bytes();
    let resource = key.resource_id.as_str().as_bytes();
    let capacity = KEY_MAGIC
        .len()
        .checked_add(
            tenant
                .len()
                .checked_mul(2)
                .ok_or_else(|| limit("partition-locality tenant key length overflows"))?,
        )
        .and_then(|value| value.checked_add(1 + 4 + LocalityKey::BYTES))
        .and_then(|value| value.checked_add(resource.len().checked_mul(2)?))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| limit("partition-locality sort key length overflows"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(capacity)
        .map_err(|_| limit("partition-locality sort key allocation failed"))?;
    output.extend_from_slice(KEY_MAGIC);
    encode_component(&mut output, tenant);
    output.extend_from_slice(&key.partition_ordinal.to_be_bytes());
    output.extend_from_slice(&key.locality_key.0);
    encode_component(&mut output, resource);
    Ok(output)
}

fn decode_key(bytes: &[u8]) -> Result<PartitionLocalityKey> {
    if bytes.len() < KEY_FIXED_BYTES as usize || bytes[..8] != KEY_MAGIC[..] {
        return Err(corrupt("partition-locality sort key is invalid"));
    }
    let mut offset = KEY_MAGIC.len();
    let tenant = decode_component(bytes, &mut offset)?;
    let fixed_end = offset
        .checked_add(4 + LocalityKey::BYTES)
        .ok_or_else(|| corrupt("partition-locality key fixed fields overflow"))?;
    if fixed_end >= bytes.len() {
        return Err(corrupt("partition-locality key fixed fields are truncated"));
    }
    let partition_ordinal = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
    offset += 4;
    let locality_key = LocalityKey(
        bytes[offset..offset + LocalityKey::BYTES]
            .try_into()
            .unwrap(),
    );
    offset += LocalityKey::BYTES;
    let resource = decode_component(bytes, &mut offset)?;
    if offset != bytes.len()
        || tenant.len() > crate::config::MAX_STRING_BYTES
        || resource.len() > crate::config::MAX_STRING_BYTES
    {
        return Err(corrupt(
            "partition-locality sort key length is noncanonical",
        ));
    }
    let tenant = std::str::from_utf8(&tenant)
        .map_err(|_| corrupt("partition-locality tenant is not UTF-8"))?;
    let resource = std::str::from_utf8(&resource)
        .map_err(|_| corrupt("partition-locality resource ID is not UTF-8"))?;
    let key = PartitionLocalityKey::new(
        TenantId::parse(tenant).map_err(|_| corrupt("partition-locality tenant is invalid"))?,
        partition_ordinal,
        locality_key,
        ResourceId::parse(resource)
            .map_err(|_| corrupt("partition-locality resource ID is invalid"))?,
    );
    if encode_key(&key)? != bytes {
        return Err(corrupt(
            "partition-locality sort key encoding is noncanonical",
        ));
    }
    Ok(key)
}

fn encode_component(output: &mut Vec<u8>, component: &[u8]) {
    for byte in component {
        output.push(1);
        output.push(*byte);
    }
    output.push(0);
}

fn decode_component(bytes: &[u8], offset: &mut usize) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(crate::config::MAX_STRING_BYTES.min(bytes.len().saturating_sub(*offset)))
        .map_err(|_| limit("partition-locality component allocation failed"))?;
    loop {
        let marker = *bytes
            .get(*offset)
            .ok_or_else(|| corrupt("partition-locality component is unterminated"))?;
        *offset = offset
            .checked_add(1)
            .ok_or_else(|| corrupt("partition-locality component offset overflows"))?;
        if marker == 0 {
            return Ok(output);
        }
        if marker != 1 || output.len() == crate::config::MAX_STRING_BYTES {
            return Err(corrupt(
                "partition-locality component marker or length is invalid",
            ));
        }
        output.push(
            *bytes
                .get(*offset)
                .ok_or_else(|| corrupt("partition-locality component byte is missing"))?,
        );
        *offset = offset
            .checked_add(1)
            .ok_or_else(|| corrupt("partition-locality component offset overflows"))?;
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_LOCALITY_CORRUPT", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_LOCALITY_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_LOCALITY_LIMIT", message)
}

#[cfg(test)]
mod tests;
