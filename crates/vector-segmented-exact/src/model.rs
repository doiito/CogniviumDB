use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::VectorNormalization;
use cognivium_index_api::exact_distance_le_bytes;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::quantization::{
    QuantizedDistanceEstimate, VectorQuantizationInput, VectorQuantizationSpec,
    VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::{
    FixedWidthVectorCodeModel, FixedWidthVectorCodeShape, PreparedSegmentedQuantizedQuery,
    QuantizedVectorPageShape, SegmentedQuantizationModelShape, SegmentedQuantizedVectorPage,
    SegmentedVectorQuantizationModel,
};
use cognivium_index_api::{validate_persisted_vector, validate_persisted_vector_le_bytes};

use crate::format;

#[derive(Debug)]
struct PreparedExactQuery {
    vector: Vec<f32>,
}

#[derive(Debug)]
pub(crate) struct ExactFp32Model {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    shape: SegmentedQuantizationModelShape,
}

impl ExactFp32Model {
    pub(crate) fn open(
        identity: VectorQuantizerIdentity,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Self> {
        let shape = format::inspect_model(spec, artifact)?;
        let model = Self {
            identity,
            spec,
            artifact: artifact.to_vec(),
            shape,
        };
        model.verify()?;
        Ok(model)
    }

    fn validate_vector(&self, vector: &[f32]) -> Result<()> {
        validate_vector(self.spec, vector)
    }

    fn validate_code(&self, code: &[u8]) -> Result<()> {
        validate_code(self.spec, code)
    }

    fn estimate_record(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        record: &[u8],
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        estimate_record(
            &self.identity,
            self.spec,
            &self.shape.model_digest,
            query,
            record,
            budget,
        )
    }
}

impl SegmentedVectorQuantizationModel for ExactFp32Model {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn shape(&self) -> &SegmentedQuantizationModelShape {
        &self.shape
    }

    fn prepare_query_memory(&self) -> Result<IndexMemoryEstimate> {
        let retained = checked_add(checked_mul(u64::from(self.spec.dimension), 4)?, 256)?;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedSegmentedQuantizedQuery> {
        budget.check_deadline()?;
        self.validate_vector(query)?;
        PreparedSegmentedQuantizedQuery::new(
            &self.identity,
            self.spec,
            self.shape.model_digest.clone(),
            PreparedExactQuery {
                vector: query.to_vec(),
            },
        )
    }

    fn page_build_memory(&self, input: VectorQuantizationInput) -> Result<IndexMemoryEstimate> {
        validate_input(self.spec, input)?;
        let bytes = checked_add(
            format::PAGE_HEADER_BYTES as u64,
            checked_mul(
                input.vector_count,
                u64::from(format::code_bytes(self.spec)?),
            )?,
        )?;
        IndexMemoryEstimate::new(bytes, bytes)
    }

    fn encode_page(&self, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
        let record_bytes = format::code_bytes(self.spec)? as usize;
        let mut records = Vec::new();
        records
            .try_reserve_exact(
                record_bytes
                    .checked_mul(vectors.len())
                    .ok_or_else(memory_limit)?,
            )
            .map_err(|_| memory_limit())?;
        for vector in vectors {
            self.validate_vector(vector)?;
            for value in vector {
                records.extend_from_slice(&value.to_bits().to_le_bytes());
            }
        }
        format::encode_page(
            self.spec,
            &self.shape.model_digest,
            &records,
            vectors.len() as u64,
        )
    }

    fn inspect_page(&self, artifact: &[u8]) -> Result<QuantizedVectorPageShape> {
        let layout = format::inspect_page(self.spec, &self.shape.model_digest, artifact)?;
        for record in artifact[layout.records.clone()].chunks_exact(layout.record_bytes) {
            self.validate_code(record)?;
        }
        Ok(layout.shape)
    }

    fn open_page_memory(&self, artifact: &[u8]) -> Result<IndexMemoryEstimate> {
        self.inspect_page(artifact)?;
        let retained = artifact.len() as u64;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn open_page(&self, artifact: &[u8]) -> Result<Box<dyn SegmentedQuantizedVectorPage>> {
        let layout = format::inspect_page(self.spec, &self.shape.model_digest, artifact)?;
        for record in artifact[layout.records.clone()].chunks_exact(layout.record_bytes) {
            self.validate_code(record)?;
        }
        let page = ExactFp32Page {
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
        if format::inspect_model(self.spec, &self.artifact)? != self.shape {
            return Err(corrupt(
                "opened exact FP32 model disagrees with its artifact",
            ));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        checked_add(self.artifact.capacity() as u64, 256)
    }
}

impl FixedWidthVectorCodeModel for ExactFp32Model {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn code_shape(&self) -> Result<FixedWidthVectorCodeShape> {
        Ok(FixedWidthVectorCodeShape {
            dimension: self.spec.dimension,
            padded_dimension: self.spec.dimension,
            code_bytes_per_vector: format::code_bytes(self.spec)?,
            model_digest: self.shape.model_digest.clone(),
        })
    }

    fn encode_memory(&self) -> Result<IndexMemoryEstimate> {
        IndexMemoryEstimate::new(u64::from(format::code_bytes(self.spec)?), 0)
    }

    fn encode_code(&self, vector: &[f32], output: &mut [u8]) -> Result<()> {
        self.validate_vector(vector)?;
        if output.len() != format::code_bytes(self.spec)? as usize {
            return Err(contract("exact FP32 output byte length is invalid"));
        }
        for (bytes, value) in output.as_chunks_mut::<4>().0.iter_mut().zip(vector) {
            bytes.copy_from_slice(&value.to_bits().to_le_bytes());
        }
        Ok(())
    }

    fn validate_code(&self, code: &[u8]) -> Result<()> {
        if code.len() != format::code_bytes(self.spec)? as usize {
            return Err(contract("exact vector code length is invalid"));
        }
        for value in code.as_chunks::<4>().0 {
            let value = f32::from_bits(u32::from_le_bytes(*value));
            if !value.is_finite() {
                return Err(contract("exact vector code contains a non-finite value"));
            }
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
struct ExactFp32Page {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: format::PageLayout,
}

impl SegmentedQuantizedVectorPage for ExactFp32Page {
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
        let index =
            usize::try_from(vector_index).map_err(|_| contract("vector index overflows"))?;
        let start = self
            .layout
            .records
            .start
            .checked_add(
                index
                    .checked_mul(self.layout.record_bytes)
                    .ok_or_else(memory_limit)?,
            )
            .ok_or_else(memory_limit)?;
        let end = start
            .checked_add(self.layout.record_bytes)
            .ok_or_else(memory_limit)?;
        let record = self
            .artifact
            .get(start..end)
            .ok_or_else(|| contract("exact FP32 vector index is out of range"))?;
        estimate_record(
            &self.identity,
            self.spec,
            &self.layout.shape.model_digest,
            query,
            record,
            budget,
        )
    }

    fn verify(&self) -> Result<()> {
        let layout =
            format::inspect_page(self.spec, &self.layout.shape.model_digest, &self.artifact)?;
        if layout.shape != self.layout.shape {
            return Err(corrupt(
                "opened exact FP32 page disagrees with its artifact",
            ));
        }
        for record in self.artifact[layout.records].chunks_exact(layout.record_bytes) {
            validate_persisted_vector_le_bytes(
                self.spec.metric_spec()?,
                VectorNormalization::None,
                record,
            )
            .map_err(|error| StableError::new(error.code, error.message))?;
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.artifact.capacity() as u64)
    }
}

pub(crate) fn open_memory(artifact: &[u8]) -> Result<IndexMemoryEstimate> {
    let retained = checked_add(artifact.len() as u64, 256)?;
    IndexMemoryEstimate::new(retained, retained)
}

pub(crate) fn validate_input(
    spec: VectorQuantizationSpec,
    input: VectorQuantizationInput,
) -> Result<()> {
    if input.vector_count.checked_mul(u64::from(spec.dimension)) != Some(input.vector_elements) {
        return Err(contract(
            "exact FP32 input shape does not match its dimension",
        ));
    }
    Ok(())
}

fn validate_vector(spec: VectorQuantizationSpec, vector: &[f32]) -> Result<()> {
    if vector.len() != spec.dimension as usize {
        return Err(contract("exact FP32 vector dimension is invalid"));
    }
    validate_persisted_vector(spec.metric_spec()?, VectorNormalization::None, vector)
        .map_err(|error| StableError::new(error.code, error.message))
}

fn validate_code(spec: VectorQuantizationSpec, code: &[u8]) -> Result<()> {
    if code.len() != format::code_bytes(spec)? as usize {
        return Err(contract("exact FP32 code byte length is invalid"));
    }
    validate_persisted_vector_le_bytes(spec.metric_spec()?, VectorNormalization::None, code)
        .map_err(|error| StableError::new(error.code, error.message))
}

fn validate_query<'a>(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    model_digest: &cognivium_common::Digest,
    query: &'a PreparedSegmentedQuantizedQuery,
) -> Result<&'a PreparedExactQuery> {
    if query.provider_id != identity.provider_id
        || query.format != identity.format
        || query.dimension != spec.dimension
        || query.metric != spec.metric
        || query.curvature_bits != spec.curvature_bits
        || &query.model_digest != model_digest
    {
        return Err(contract(
            "prepared exact FP32 query belongs to another model",
        ));
    }
    query
        .state::<PreparedExactQuery>()
        .ok_or_else(|| contract("prepared exact FP32 query state is incompatible"))
}

fn estimate_record(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    model_digest: &cognivium_common::Digest,
    query: &PreparedSegmentedQuantizedQuery,
    record: &[u8],
    budget: &mut ResourceBudget,
) -> Result<QuantizedDistanceEstimate> {
    let query = validate_query(identity, spec, model_digest, query)?;
    budget.consume_candidates(1)?;
    let distance = exact_distance_le_bytes(spec.metric_spec()?, &query.vector, record)
        .map_err(|error| StableError::new(error.code, error.message))?;
    let estimate = distance as f32;
    if !estimate.is_finite() {
        return Err(numeric("exact FP32 distance exceeds the f32 score range"));
    }
    QuantizedDistanceEstimate {
        estimate,
        estimated_absolute_error: Some(0.0),
        proven_lower_bound: Some(estimate),
    }
    .validate()
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_EXACT_FP32_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_EXACT_FP32_ARTIFACT_CORRUPT", message)
}

fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_EXACT_FP32_NUMERIC", message)
}

fn memory_limit() -> StableError {
    StableError::new("VECTOR_EXACT_FP32_MEMORY_LIMIT", "memory size overflows")
}
