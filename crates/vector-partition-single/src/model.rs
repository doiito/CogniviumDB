use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::VectorNormalization;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add};
use cognivium_index_api::partitioning::{
    PreparedVectorPartitionQuery, VectorPartitionAssignment, VectorPartitionModel,
    VectorPartitionModelShape, VectorPartitionProbe, VectorPartitionerIdentity,
    VectorPartitioningSpec,
};
use cognivium_index_api::validate_persisted_vector;

use crate::{format, locality};

#[derive(Debug)]
struct PreparedSingleQuery;

#[derive(Debug)]
pub(crate) struct SinglePartitionModel {
    identity: VectorPartitionerIdentity,
    spec: VectorPartitioningSpec,
    shape: VectorPartitionModelShape,
    artifact: Vec<u8>,
}

impl SinglePartitionModel {
    pub(crate) fn open(
        identity: VectorPartitionerIdentity,
        spec: VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<Self> {
        let shape = format::inspect(&spec, artifact)?;
        let model = Self {
            identity,
            spec,
            shape,
            artifact: artifact.to_vec(),
        };
        model.verify()?;
        Ok(model)
    }

    fn validate_vector(&self, vector: &[f32]) -> Result<()> {
        if vector.len() != self.spec.dimension as usize {
            return Err(contract("vector dimension does not match partition model"));
        }
        validate_persisted_vector(self.spec.metric_spec()?, VectorNormalization::None, vector)
            .map_err(|error| StableError::new(error.code, error.message))
    }

    fn validate_query(&self, query: &PreparedVectorPartitionQuery) -> Result<()> {
        if query.provider_id != self.identity.provider_id
            || query.format != self.identity.format
            || query.dimension != self.spec.dimension
            || query.metric != self.spec.metric
            || query.curvature_bits != self.spec.curvature_bits
            || query.model_digest != self.shape.model_digest
            || query.state::<PreparedSingleQuery>().is_none()
        {
            return Err(contract(
                "prepared query belongs to another single-partition model",
            ));
        }
        Ok(())
    }
}

impl VectorPartitionModel for SinglePartitionModel {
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
        Ok(IndexMemoryEstimate::retained(256))
    }

    fn assign(
        &self,
        vector: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<VectorPartitionAssignment> {
        self.validate_vector(vector)?;
        budget.consume_candidates(1)?;
        Ok(VectorPartitionAssignment {
            partition_ordinal: 0,
            locality_key: locality::projection_key(self.spec.build_seed, vector),
        })
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedVectorPartitionQuery> {
        budget.check_deadline()?;
        self.validate_vector(query)?;
        PreparedVectorPartitionQuery::new(
            &self.identity,
            &self.spec,
            self.shape.model_digest.clone(),
            PreparedSingleQuery,
        )
    }

    fn probe(
        &self,
        query: &PreparedVectorPartitionQuery,
        nprobe: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<VectorPartitionProbe>> {
        self.validate_query(query)?;
        if nprobe != 1 {
            return Err(contract("single-partition provider requires nprobe one"));
        }
        budget.consume_candidates(1)?;
        Ok(vec![VectorPartitionProbe {
            partition_ordinal: 0,
            coarse_distance: 0.0,
        }])
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        let shape = format::inspect(&self.spec, &self.artifact)?;
        if shape != self.shape {
            return Err(corrupt(
                "opened single-partition model disagrees with its artifact",
            ));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        checked_add(self.artifact.capacity() as u64, 256)
    }
}

pub(crate) fn open_memory(artifact: &[u8]) -> Result<IndexMemoryEstimate> {
    let retained = checked_add(artifact.len() as u64, 256)?;
    IndexMemoryEstimate::new(retained, retained)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITIONING_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_SINGLE_PARTITION_MODEL_CORRUPT", message)
}
