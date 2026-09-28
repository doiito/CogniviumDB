use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator};
use cognivium_index_api::partitioning::{
    LocalityKey, PreparedVectorPartitionQuery, VectorPartitionAssignment, VectorPartitionModel,
    VectorPartitionModelShape, VectorPartitionProbe, VectorPartitionerIdentity,
    VectorPartitioningSpec,
};

use crate::{format, training};

#[derive(Debug, Clone)]
struct PreparedQuery {
    vector: Vec<f32>,
}

#[derive(Debug)]
pub(crate) struct CentroidPartitionModel {
    identity: VectorPartitionerIdentity,
    spec: VectorPartitioningSpec,
    shape: VectorPartitionModelShape,
    artifact: Vec<u8>,
    centroids: Vec<f32>,
}

impl CentroidPartitionModel {
    pub(crate) fn open(
        identity: VectorPartitionerIdentity,
        spec: VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<Self> {
        let (header, shape) = format::inspect(&spec, artifact)?;
        let centroids = format::decode_centroids(artifact, header.payload_bytes)?;
        if header.training_vector_count != shape.training_vector_count
            || header.sampled_vector_count != shape.sampled_vector_count
        {
            return Err(corrupt("centroid artifact counters are inconsistent"));
        }
        let model = Self {
            identity,
            spec,
            shape,
            artifact: artifact.to_vec(),
            centroids,
        };
        model.verify()?;
        Ok(model)
    }

    fn validate_prepared<'a>(
        &self,
        query: &'a PreparedVectorPartitionQuery,
    ) -> Result<&'a PreparedQuery> {
        if query.provider_id != self.identity.provider_id
            || query.format != self.identity.format
            || query.dimension != self.spec.dimension
            || query.metric != self.spec.metric
            || query.curvature_bits != self.spec.curvature_bits
            || query.model_digest != self.shape.model_digest
        {
            return Err(contract(
                "prepared query belongs to another partition model",
            ));
        }
        query
            .state::<PreparedQuery>()
            .ok_or_else(|| contract("prepared query state is incompatible"))
    }

    fn centroid_work(&self) -> Result<usize> {
        usize::try_from(self.spec.partition_count)
            .map_err(|_| limit("partition count exceeds address space"))
    }
}

impl VectorPartitionModel for CentroidPartitionModel {
    fn identity(&self) -> &VectorPartitionerIdentity {
        &self.identity
    }

    fn spec(&self) -> &VectorPartitioningSpec {
        &self.spec
    }

    fn shape(&self) -> &VectorPartitionModelShape {
        &self.shape
    }

    fn prepare_query_memory(&self) -> Result<IndexMemoryEstimate> {
        let mut memory = MemoryEstimator::new();
        memory.add_vec_capacity(self.spec.dimension as usize, 4)?;
        memory.add(256)?;
        Ok(IndexMemoryEstimate::retained(memory.bytes()))
    }

    fn assign(
        &self,
        vector: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<VectorPartitionAssignment> {
        let prepared = training::prepare_vector(&self.spec, vector)?;
        budget.consume_candidates(self.centroid_work()?)?;
        let partition = training::nearest(
            self.spec.metric,
            &prepared,
            &self.centroids,
            self.spec.dimension as usize,
        )?;
        Ok(VectorPartitionAssignment {
            partition_ordinal: partition as u32,
            locality_key: LocalityKey(training::locality_key(self.spec.build_seed, &prepared)),
        })
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedVectorPartitionQuery> {
        budget.check_deadline()?;
        let vector = training::prepare_vector(&self.spec, query)?;
        PreparedVectorPartitionQuery::new(
            &self.identity,
            &self.spec,
            self.shape.model_digest.clone(),
            PreparedQuery { vector },
        )
    }

    fn probe(
        &self,
        query: &PreparedVectorPartitionQuery,
        nprobe: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<VectorPartitionProbe>> {
        if nprobe == 0 || nprobe > self.spec.partition_count {
            return Err(contract("nprobe is outside the partition model range"));
        }
        let prepared = self.validate_prepared(query)?;
        budget.consume_candidates(self.centroid_work()?)?;
        let dimension = self.spec.dimension as usize;
        let mut probes = Vec::new();
        probes
            .try_reserve_exact(self.centroid_work()?)
            .map_err(|_| limit("partition probe allocation failed"))?;
        for (partition, centroid) in self.centroids.chunks_exact(dimension).enumerate() {
            probes.push(VectorPartitionProbe {
                partition_ordinal: partition as u32,
                coarse_distance: training::distance(self.spec.metric, &prepared.vector, centroid)?,
            });
        }
        probes.sort_by(|left, right| {
            left.coarse_distance
                .total_cmp(&right.coarse_distance)
                .then(left.partition_ordinal.cmp(&right.partition_ordinal))
        });
        probes.truncate(nprobe as usize);
        Ok(probes)
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        self.spec.clone().validate()?;
        let (_, shape) = format::inspect(&self.spec, &self.artifact)?;
        if shape != self.shape
            || self.centroids.len()
                != self.spec.dimension as usize * self.spec.partition_count as usize
            || self.centroids.iter().any(|value| !value.is_finite())
        {
            return Err(corrupt("opened centroid model is internally inconsistent"));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        resident_bytes(self.artifact.capacity(), self.centroids.capacity())
    }
}

pub(crate) fn resident_bytes(artifact_capacity: usize, centroid_capacity: usize) -> Result<u64> {
    let mut memory = MemoryEstimator::new();
    memory.add_vec_capacity(artifact_capacity, 1)?;
    memory.add_vec_capacity(centroid_capacity, 4)?;
    Ok(memory.bytes())
}

pub(crate) fn open_memory(
    artifact: &[u8],
    centroid_elements: usize,
) -> Result<IndexMemoryEstimate> {
    let retained = resident_bytes(artifact.len(), centroid_elements)?;
    IndexMemoryEstimate::new(retained, retained)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITIONING_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_MODEL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_MEMORY_LIMIT", message)
}
