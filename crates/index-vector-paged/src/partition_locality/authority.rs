use std::fmt::Debug;

use cognivium_common::{ResourceBudget, Result};
use cognivium_external_sort::{DuplicatePolicy, RunCompression, SortPlan, SortPolicy};
use cognivium_index_api::ArtifactBuildWorkspace;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::partitioning::{
    LocalityKey, VectorPartitionModel, VectorPartitionModelShape, VectorPartitioner,
    VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use super::{
    PartitionLocalityIdentity, PartitionLocalityKey, PartitionLocalityRecord,
    PartitionLocalityRecordSource, PartitionLocalityShape, PartitionLocalityShapeAccumulator,
    PartitionLocalitySortOutput, contract, corrupt, limit, sort_partition_locality_records,
};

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

pub trait PartitionLocalityAuthorityFactory: Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn PartitionLocalityAuthoritySource + '_>>;
}

pub fn profile_partition_locality_authority(
    source: &mut dyn PartitionLocalityAuthoritySource,
    identity: PartitionLocalityIdentity,
) -> Result<PartitionLocalityShape> {
    let mut shape = PartitionLocalityShapeAccumulator::new(identity)?;
    let mut previous = None::<(TenantId, ResourceId)>;
    while let Some(record) = source.next_authority()? {
        record.validate(identity)?;
        validate_order(&previous, &record, "profile")?;
        shape.push_key(&record.tenant, &record.resource_id)?;
        previous = Some((record.tenant, record.resource_id));
    }
    shape.finish()
}

pub fn profile_partition_locality_factory(
    factory: &dyn PartitionLocalityAuthorityFactory,
    identity: PartitionLocalityIdentity,
) -> Result<PartitionLocalityShape> {
    let mut source = factory.open()?;
    profile_partition_locality_authority(source.as_mut(), identity)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionModelTrainingPlan {
    pub identity: VectorPartitionerIdentity,
    pub spec: VectorPartitioningSpec,
    pub input: VectorQuantizationInput,
    pub memory: IndexMemoryEstimate,
}

pub fn plan_partition_model_training(
    partitioner: &dyn VectorPartitioner,
    spec: VectorPartitioningSpec,
    record_count: u64,
) -> Result<PartitionModelTrainingPlan> {
    partitioner.validate(&spec)?;
    let capabilities = partitioner.capabilities().validate()?;
    if !capabilities.supports(spec.metric) {
        return Err(contract(
            "partitioner does not support the requested training metric",
        ));
    }
    let input = VectorQuantizationInput {
        vector_count: record_count,
        vector_elements: record_count
            .checked_mul(u64::from(spec.dimension))
            .ok_or_else(|| limit("partition training vector elements overflow"))?,
    };
    let memory = partitioner.train_memory(&spec, input)?.validate()?;
    Ok(PartitionModelTrainingPlan {
        identity: partitioner.identity().clone(),
        spec,
        input,
        memory,
    })
}

#[derive(Debug)]
pub struct PartitionModelTrainingOutput {
    pub artifact: Vec<u8>,
    pub shape: VectorPartitionModelShape,
}

pub fn train_partition_model_from_authority(
    factory: &dyn PartitionLocalityAuthorityFactory,
    partitioner: &dyn VectorPartitioner,
    plan: &PartitionModelTrainingPlan,
) -> Result<PartitionModelTrainingOutput> {
    let expected =
        plan_partition_model_training(partitioner, plan.spec.clone(), plan.input.vector_count)?;
    if &expected != plan {
        return Err(contract("partition training plan is not canonical"));
    }
    let identity = PartitionLocalityIdentity {
        dimension: plan.spec.dimension,
        partition_count: plan.spec.partition_count,
    }
    .validate()?;
    let mut source = AuthorityReplayVectorSource {
        factory,
        identity,
        input: plan.input,
    };
    let artifact = partitioner.train_model(&plan.spec, &mut source)?;
    let shape = partitioner.inspect_model(&plan.spec, &artifact)?;
    if shape.training_vector_count != plan.input.vector_count
        || shape.dimension != identity.dimension
        || shape.partition_count != identity.partition_count
        || shape.locality_key_bytes != LocalityKey::BYTES as u8
        || shape.artifact_bytes != artifact.len() as u64
    {
        return Err(corrupt(
            "trained partition model disagrees with the authority plan",
        ));
    }
    Ok(PartitionModelTrainingOutput { artifact, shape })
}

#[derive(Debug)]
struct AuthorityReplayVectorSource<'a> {
    factory: &'a dyn PartitionLocalityAuthorityFactory,
    identity: PartitionLocalityIdentity,
    input: VectorQuantizationInput,
}

impl ReplayableVectorSource for AuthorityReplayVectorSource<'_> {
    fn shape(&self) -> VectorQuantizationInput {
        self.input
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        let mut source = self.factory.open()?;
        let mut previous = None::<(TenantId, ResourceId)>;
        let mut ordinal = 0_u64;
        while let Some(record) = source.next_authority()? {
            record.validate(self.identity)?;
            validate_order(&previous, &record, "training replay")?;
            if ordinal >= self.input.vector_count {
                return Err(contract(
                    "partition training authority exceeds its frozen count",
                ));
            }
            visitor(ordinal, &record.vector)?;
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| limit("partition training ordinal overflows"))?;
            previous = Some((record.tenant, record.resource_id));
        }
        if ordinal != self.input.vector_count {
            return Err(contract(
                "partition training authority disagrees with its frozen count",
            ));
        }
        Ok(())
    }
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
        let observed = self.observed.shape().validate()?;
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
        validate_order(&self.previous, &record, "assignment")?;
        let mut observed = self.observed;
        observed.push_key(&record.tenant, &record.resource_id)?;
        let observed_shape = observed.shape();
        if observed_shape.record_count > self.frozen_shape.record_count
            || observed_shape.tenant_bytes > self.frozen_shape.tenant_bytes
            || observed_shape.resource_id_bytes > self.frozen_shape.resource_id_bytes
            || observed_shape.maximum_tuple_bytes > self.frozen_shape.maximum_tuple_bytes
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

#[derive(Debug)]
pub struct PartitionLocalityAssignedSortOutput {
    pub shape: PartitionLocalityShape,
    pub sort: PartitionLocalitySortOutput,
}

pub fn assign_and_sort_partition_locality(
    factory: &dyn PartitionLocalityAuthorityFactory,
    model: &dyn VectorPartitionModel,
    budget: &mut ResourceBudget,
    workspace: &mut dyn ArtifactBuildWorkspace,
    policy: SortPolicy,
) -> Result<PartitionLocalityAssignedSortOutput> {
    let spec = model.spec();
    let identity = PartitionLocalityIdentity {
        dimension: spec.dimension,
        partition_count: spec.partition_count,
    }
    .validate()?;
    let shape = profile_partition_locality_factory(factory, identity)?;
    let policy = SortPolicy {
        duplicate_policy: DuplicatePolicy::Reject,
        run_compression: RunCompression::Raw,
        ..policy
    };
    let plan = SortPlan::build(shape.sort_source_shape()?, policy)?;
    let mut authority = factory.open()?;
    let mut assigned =
        PartitionLocalityAssignmentSource::new(authority.as_mut(), model, budget, shape, identity)?;
    let sort = sort_partition_locality_records(&mut assigned, workspace, plan, shape, identity)?;
    Ok(PartitionLocalityAssignedSortOutput { shape, sort })
}

fn validate_order(
    previous: &Option<(TenantId, ResourceId)>,
    record: &PartitionLocalityAuthorityRecord,
    phase: &str,
) -> Result<()> {
    if previous.as_ref().is_some_and(|(tenant, resource)| {
        (tenant, resource) >= (&record.tenant, &record.resource_id)
    }) {
        return Err(corrupt(format!(
            "partition-locality {phase} source is not strictly ordered"
        )));
    }
    Ok(())
}
