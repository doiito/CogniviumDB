use cognivium_common::{Digest, ResourceBudget, Result};
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul};
use cognivium_index_api::quantization::{
    QuantizedDistanceEstimate, VectorQuantizationInput, VectorQuantizationSpec,
    VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::{
    FixedWidthVectorCodeModel, FixedWidthVectorCodeShape, PreparedSegmentedQuantizedQuery,
    QuantizedVectorPageShape, SegmentedQuantizationModelShape, SegmentedQuantizedVectorPage,
    SegmentedVectorQuantizationModel,
};

use crate::config::{
    Algorithm, code_bytes_for, contract, limit, padded_dimension_for, preprocess_vector_for,
};
use crate::{format, kmeans, opq};

#[derive(Debug)]
struct PreparedPqQuery {
    adc_table: Vec<f32>,
}

#[derive(Debug)]
pub(crate) struct ProductQuantizationModel {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: format::ModelLayout,
    codebooks: Vec<f32>,
    rotation: Vec<f32>,
}

impl ProductQuantizationModel {
    pub(crate) fn open(
        identity: VectorQuantizerIdentity,
        algorithm: Algorithm,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Self> {
        let layout = format::inspect_model(spec, algorithm, artifact)?;
        let codebooks = format::decode_f32_section(artifact, layout.codebooks.clone())?;
        let rotation = format::decode_f32_section(artifact, layout.rotation.clone())?;
        kmeans::validate_codebooks(algorithm, spec, &codebooks)?;
        if algorithm == Algorithm::Opq8 {
            opq::verify_rotation(layout.shape.padded_dimension as usize, &rotation)?;
        } else if !rotation.is_empty() {
            return Err(crate::config::corrupt(
                "PQ model unexpectedly contains a rotation",
            ));
        }
        let model = Self {
            identity,
            spec,
            artifact: artifact.to_vec(),
            layout,
            codebooks,
            rotation,
        };
        model.verify()?;
        Ok(model)
    }

    fn estimate_record(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        code: &[u8],
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        estimate_record(
            &self.identity,
            self.layout.algorithm,
            self.spec,
            &self.layout.shape.model_digest,
            query,
            code,
            budget,
        )
    }
}

impl SegmentedVectorQuantizationModel for ProductQuantizationModel {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn shape(&self) -> &SegmentedQuantizationModelShape {
        &self.layout.shape
    }

    fn prepare_query_memory(&self) -> Result<IndexMemoryEstimate> {
        let table_elements = checked_mul(
            u64::from(code_bytes_for(self.layout.algorithm, self.spec)?),
            u64::from(crate::config::CENTROID_COUNT),
        )?;
        let retained = checked_add(checked_mul(table_elements, 4)?, 256)?;
        let transient = checked_add(
            checked_mul(
                u64::from(padded_dimension_for(
                    self.layout.algorithm,
                    self.spec.dimension,
                )?),
                4,
            )?,
            32,
        )?;
        IndexMemoryEstimate::new(checked_add(retained, transient)?, retained)
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedSegmentedQuantizedQuery> {
        budget.check_deadline()?;
        let mut prepared = preprocess_vector_for(self.layout.algorithm, self.spec, query)?;
        if self.layout.algorithm == Algorithm::Opq8 {
            prepared = opq::transform(prepared.len(), &self.rotation, &prepared)?;
        }
        let adc_table =
            kmeans::adc_table(self.layout.algorithm, self.spec, &self.codebooks, &prepared)?;
        PreparedSegmentedQuantizedQuery::new(
            &self.identity,
            self.spec,
            self.layout.shape.model_digest.clone(),
            PreparedPqQuery { adc_table },
        )
    }

    fn page_build_memory(&self, input: VectorQuantizationInput) -> Result<IndexMemoryEstimate> {
        validate_input(self.spec, input)?;
        let records = checked_mul(
            input.vector_count,
            u64::from(code_bytes_for(self.layout.algorithm, self.spec)?),
        )?;
        let artifact = checked_add(format::PAGE_HEADER_BYTES as u64, records)?;
        let transient = checked_add(
            checked_mul(
                u64::from(padded_dimension_for(
                    self.layout.algorithm,
                    self.spec.dimension,
                )?),
                4,
            )?,
            u64::from(code_bytes_for(self.layout.algorithm, self.spec)?),
        )?;
        IndexMemoryEstimate::new(
            checked_add(checked_add(artifact, records)?, transient)?,
            artifact,
        )
    }

    fn encode_page(&self, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
        let record_bytes = code_bytes_for(self.layout.algorithm, self.spec)? as usize;
        let records_bytes = record_bytes
            .checked_mul(vectors.len())
            .ok_or_else(|| limit("PQ page records overflow"))?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(records_bytes)
            .map_err(|_| limit("PQ page records allocation failed"))?;
        let mut code = vec![0_u8; record_bytes];
        for vector in vectors {
            self.encode_code(vector, &mut code)?;
            records.extend_from_slice(&code);
        }
        format::encode_page(
            self.spec,
            self.layout.algorithm,
            &self.layout.shape.model_digest,
            &records,
            u64::try_from(vectors.len()).map_err(|_| limit("PQ page count overflows"))?,
        )
    }

    fn inspect_page(&self, artifact: &[u8]) -> Result<QuantizedVectorPageShape> {
        format::inspect_page(
            self.spec,
            self.layout.algorithm,
            &self.layout.shape.model_digest,
            artifact,
        )
        .map(|layout| layout.shape)
    }

    fn open_page_memory(&self, artifact: &[u8]) -> Result<IndexMemoryEstimate> {
        self.inspect_page(artifact)?;
        let retained = checked_add(artifact.len() as u64, 256)?;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn open_page(&self, artifact: &[u8]) -> Result<Box<dyn SegmentedQuantizedVectorPage>> {
        let layout = format::inspect_page(
            self.spec,
            self.layout.algorithm,
            &self.layout.shape.model_digest,
            artifact,
        )?;
        let page = ProductQuantizationPage {
            identity: self.identity.clone(),
            spec: self.spec,
            artifact: artifact.to_vec(),
            layout,
        };
        page.verify()?;
        Ok(Box::new(page))
    }

    fn fixed_width_codes(&self) -> Option<&dyn FixedWidthVectorCodeModel> {
        Some(self)
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        let layout = format::inspect_model(self.spec, self.layout.algorithm, &self.artifact)?;
        if layout.shape != self.layout.shape
            || layout.algorithm != self.layout.algorithm
            || layout.training_vector_count != self.layout.training_vector_count
            || layout.sampled_vector_count != self.layout.sampled_vector_count
            || layout.sample_digest != self.layout.sample_digest
            || format::decode_f32_section(&self.artifact, layout.codebooks)? != self.codebooks
            || format::decode_f32_section(&self.artifact, layout.rotation)? != self.rotation
        {
            return Err(crate::config::corrupt(
                "opened PQ model disagrees with its artifact",
            ));
        }
        kmeans::validate_codebooks(self.layout.algorithm, self.spec, &self.codebooks)?;
        if self.layout.algorithm == Algorithm::Opq8 {
            opq::verify_rotation(self.layout.shape.padded_dimension as usize, &self.rotation)
        } else if self.rotation.is_empty() {
            Ok(())
        } else {
            Err(crate::config::corrupt(
                "PQ model unexpectedly retains a rotation",
            ))
        }
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        let mut memory = MemoryEstimator::new();
        memory.add_vec_capacity(self.artifact.capacity(), 1)?;
        memory.add_vec_capacity(self.codebooks.capacity(), 4)?;
        memory.add_vec_capacity(self.rotation.capacity(), 4)?;
        memory.add(512)?;
        Ok(memory.bytes())
    }
}

impl FixedWidthVectorCodeModel for ProductQuantizationModel {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn code_shape(&self) -> Result<FixedWidthVectorCodeShape> {
        Ok(FixedWidthVectorCodeShape {
            dimension: self.spec.dimension,
            padded_dimension: padded_dimension_for(self.layout.algorithm, self.spec.dimension)?,
            code_bytes_per_vector: code_bytes_for(self.layout.algorithm, self.spec)?,
            model_digest: self.layout.shape.model_digest.clone(),
        })
    }

    fn encode_memory(&self) -> Result<IndexMemoryEstimate> {
        let transient = checked_add(
            checked_mul(
                u64::from(padded_dimension_for(
                    self.layout.algorithm,
                    self.spec.dimension,
                )?),
                4,
            )?,
            u64::from(code_bytes_for(self.layout.algorithm, self.spec)?),
        )?;
        IndexMemoryEstimate::new(transient, 0)
    }

    fn encode_code(&self, vector: &[f32], output: &mut [u8]) -> Result<()> {
        if output.len() != code_bytes_for(self.layout.algorithm, self.spec)? as usize {
            return Err(contract("PQ output code byte length is invalid"));
        }
        let mut prepared = preprocess_vector_for(self.layout.algorithm, self.spec, vector)?;
        if self.layout.algorithm == Algorithm::Opq8 {
            prepared = opq::transform(prepared.len(), &self.rotation, &prepared)?;
        }
        kmeans::encode(
            self.layout.algorithm,
            self.spec,
            &self.codebooks,
            &prepared,
            output,
        )
    }

    fn validate_code(&self, code: &[u8]) -> Result<()> {
        if code.len() != code_bytes_for(self.layout.algorithm, self.spec)? as usize {
            return Err(contract("PQ code byte length is invalid"));
        }
        Ok(())
    }

    fn estimate_code(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        code: &[u8],
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        self.estimate_record(query, code, budget)
    }
}

#[derive(Debug)]
struct ProductQuantizationPage {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: format::PageLayout,
}

impl SegmentedQuantizedVectorPage for ProductQuantizationPage {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn shape(&self) -> &QuantizedVectorPageShape {
        &self.layout.shape
    }

    fn estimate(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        let index = usize::try_from(vector_index)
            .map_err(|_| contract("PQ vector index exceeds address space"))?;
        let start = self
            .layout
            .records
            .start
            .checked_add(
                index
                    .checked_mul(self.layout.record_bytes)
                    .ok_or_else(|| limit("PQ record offset overflows"))?,
            )
            .ok_or_else(|| limit("PQ record offset overflows"))?;
        let end = start
            .checked_add(self.layout.record_bytes)
            .ok_or_else(|| limit("PQ record end overflows"))?;
        let record = self
            .artifact
            .get(start..end)
            .ok_or_else(|| contract("PQ vector index is out of range"))?;
        estimate_record(
            &self.identity,
            self.layout.algorithm,
            self.spec,
            &self.layout.shape.model_digest,
            query,
            record,
            budget,
        )
    }

    fn verify(&self) -> Result<()> {
        let layout = format::inspect_page(
            self.spec,
            self.layout.algorithm,
            &self.layout.shape.model_digest,
            &self.artifact,
        )?;
        if layout.shape != self.layout.shape
            || layout.algorithm != self.layout.algorithm
            || layout.records != self.layout.records
            || layout.record_bytes != self.layout.record_bytes
        {
            return Err(crate::config::corrupt(
                "opened PQ page disagrees with its artifact",
            ));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        checked_add(self.artifact.capacity() as u64, 256)
    }
}

pub(crate) fn open_memory(
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    artifact: &[u8],
) -> Result<IndexMemoryEstimate> {
    let layout = format::inspect_model(spec, algorithm, artifact)?;
    let mut memory = MemoryEstimator::new();
    memory.add_vec_capacity(artifact.len(), 1)?;
    memory.add_vec_capacity(layout.codebooks.len() / 4, 4)?;
    memory.add_vec_capacity(layout.rotation.len() / 4, 4)?;
    memory.add(512)?;
    let retained = memory.bytes();
    IndexMemoryEstimate::new(retained, retained)
}

pub(crate) fn validate_input(
    spec: VectorQuantizationSpec,
    input: VectorQuantizationInput,
) -> Result<()> {
    if input.vector_count.checked_mul(u64::from(spec.dimension)) != Some(input.vector_elements) {
        return Err(contract("PQ input shape does not match its dimension"));
    }
    Ok(())
}

fn validate_prepared<'a>(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    query: &'a PreparedSegmentedQuantizedQuery,
) -> Result<&'a PreparedPqQuery> {
    if query.provider_id != identity.provider_id
        || query.format != identity.format
        || query.dimension != spec.dimension
        || query.metric != spec.metric
        || query.curvature_bits != spec.curvature_bits
        || &query.model_digest != model_digest
    {
        return Err(contract("prepared PQ query belongs to another model"));
    }
    query
        .state::<PreparedPqQuery>()
        .ok_or_else(|| contract("prepared PQ query state is incompatible"))
}

fn estimate_record(
    identity: &VectorQuantizerIdentity,
    algorithm: Algorithm,
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    query: &PreparedSegmentedQuantizedQuery,
    code: &[u8],
    budget: &mut ResourceBudget,
) -> Result<QuantizedDistanceEstimate> {
    if code.len() != code_bytes_for(algorithm, spec)? as usize {
        return Err(contract("PQ code byte length is invalid"));
    }
    let query = validate_prepared(identity, spec, model_digest, query)?;
    budget.consume_candidates(1)?;
    QuantizedDistanceEstimate {
        estimate: kmeans::estimate(algorithm, spec, &query.adc_table, code)?,
        estimated_absolute_error: None,
        proven_lower_bound: None,
    }
    .validate()
}
