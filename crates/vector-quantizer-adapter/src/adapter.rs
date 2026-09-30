use std::sync::Arc;

use cognivium_common::Result;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::quantization::{
    QuantizedArtifactShape, QuantizedVectorSet, VectorQuantizationInput, VectorQuantizationSpec,
    VectorQuantizer, VectorQuantizerCapabilities, VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::SegmentedVectorQuantizer;

use crate::format::{self, Encoding, HEADER_BYTES};
use crate::set::WholeQuantizedSet;
use crate::source::BorrowedVectors;

pub struct SegmentedWholeVectorQuantizer {
    identity: VectorQuantizerIdentity,
    segmented: Arc<dyn SegmentedVectorQuantizer>,
}

impl std::fmt::Debug for SegmentedWholeVectorQuantizer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SegmentedWholeVectorQuantizer")
            .field("identity", &self.identity)
            .field("segmented_identity", self.segmented.identity())
            .finish()
    }
}

impl SegmentedWholeVectorQuantizer {
    pub fn new(
        identity: VectorQuantizerIdentity,
        segmented: Arc<dyn SegmentedVectorQuantizer>,
    ) -> Result<Self> {
        let adapter = Self {
            identity,
            segmented,
        };
        adapter.identity.validate()?;
        adapter.segmented.identity().validate()?;
        if adapter.identity.provider_id == adapter.segmented.identity().provider_id {
            return Err(format::contract(
                "whole and segmented provider IDs must be distinct",
            ));
        }
        Ok(adapter)
    }

    pub fn segmented(&self) -> &Arc<dyn SegmentedVectorQuantizer> {
        &self.segmented
    }

    fn artifact_bound(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
        model_bytes: u64,
    ) -> Result<(u64, u64)> {
        let code_bytes = checked_mul(
            input.vector_count,
            u64::from(self.segmented.fixed_width_code_bytes_bound(spec)?),
        )?;
        let artifact = checked_add(HEADER_BYTES as u64, checked_add(model_bytes, code_bytes)?)?;
        Ok((artifact, code_bytes))
    }

    fn provider_working_bound(
        &self,
        spec: VectorQuantizationSpec,
        training: IndexMemoryEstimate,
    ) -> Result<u64> {
        let decoded_envelope = checked_add(
            checked_mul(training.retained_bytes, 4)?,
            checked_add(checked_mul(u64::from(spec.dimension), 16)?, 4_096)?,
        )?;
        Ok(training.peak_bytes.max(decoded_envelope))
    }
}

impl VectorQuantizer for SegmentedWholeVectorQuantizer {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn capabilities(&self) -> VectorQuantizerCapabilities {
        self.segmented.capabilities()
    }

    fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
        format::validate_identities(&self.identity, self.segmented.as_ref(), spec)
    }

    fn build_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let training = self.segmented.train_memory(spec, input)?;
        let (artifact, codes) = self.artifact_bound(spec, input, training.retained_bytes)?;
        let provider_working = self.provider_working_bound(spec, training)?;
        let retained = checked_add(artifact, checked_add(provider_working, 512)?)?;
        let live_build = checked_add(
            training.retained_bytes,
            checked_add(provider_working, checked_add(codes, artifact)?)?,
        )?;
        IndexMemoryEstimate::new(training.peak_bytes.max(live_build).max(retained), retained)
    }

    fn build(&self, spec: VectorQuantizationSpec, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
        self.validate(spec)?;
        let input = VectorQuantizationInput::from_vectors(vectors)?;
        let declared = self.build_memory(spec, input)?;
        let training = self.segmented.train_memory(spec, input)?;
        let mut source = BorrowedVectors::new(vectors, input);
        let model_artifact = self.segmented.train_model(spec, &mut source)?;
        if model_artifact.len() as u64 > training.retained_bytes {
            return Err(format::contract(
                "segmented model exceeds its declared retained memory",
            ));
        }
        let open_memory = self.segmented.open_model_memory(spec, &model_artifact)?;
        let provider_working = self.provider_working_bound(spec, training)?;
        if open_memory.peak_bytes > provider_working {
            return Err(format::contract(
                "segmented model open peak exceeds the adapter build bound",
            ));
        }
        let model = self.segmented.open_model(spec, &model_artifact)?;
        if model.resident_memory_bytes()? > open_memory.retained_bytes {
            return Err(format::contract(
                "segmented model exceeds its declared open retained memory",
            ));
        }
        let fixed = model.fixed_width_codes().ok_or_else(|| {
            format::contract("segmented provider does not expose fixed-width codes")
        })?;
        let code_shape = fixed.code_shape()?.validate(spec)?;
        if code_shape.model_digest != model.shape().model_digest
            || code_shape.padded_dimension != model.shape().padded_dimension
            || code_shape.code_bytes_per_vector
                > self.segmented.fixed_width_code_bytes_bound(spec)?
        {
            return Err(format::contract(
                "segmented fixed-width code shape is inconsistent",
            ));
        }
        if fixed.encode_memory()?.peak_bytes > provider_working {
            return Err(format::contract(
                "segmented code encoder peak exceeds the adapter build bound",
            ));
        }
        let code_bytes = (vectors.len())
            .checked_mul(code_shape.code_bytes_per_vector as usize)
            .ok_or_else(format::memory_limit)?;
        let mut codes = Vec::new();
        codes
            .try_reserve_exact(code_bytes)
            .map_err(|_| format::memory_limit())?;
        codes.resize(code_bytes, 0);
        for (vector, code) in vectors
            .iter()
            .zip(codes.chunks_exact_mut(code_shape.code_bytes_per_vector as usize))
        {
            fixed.encode_code(vector, code)?;
            fixed.validate_code(code)?;
        }
        let artifact = format::encode(
            &self.identity,
            self.segmented.as_ref(),
            spec,
            Encoding {
                vector_count: input.vector_count,
                padded_dimension: code_shape.padded_dimension,
                code_bytes_per_vector: code_shape.code_bytes_per_vector,
                model: &model_artifact,
                codes: &codes,
            },
        )?;
        if artifact.len() as u64 > declared.retained_bytes {
            return Err(format::contract(
                "whole artifact exceeds its pre-build retained bound",
            ));
        }
        Ok(artifact)
    }

    fn inspect(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<QuantizedArtifactShape> {
        format::inspect(&self.identity, self.segmented.as_ref(), spec, artifact)
            .map(|layout| layout.shape)
    }

    fn open_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        let layout = format::inspect(&self.identity, self.segmented.as_ref(), spec, artifact)?;
        let nested = self
            .segmented
            .open_model_memory(spec, &artifact[layout.model])?;
        let retained = checked_add(
            artifact.len() as u64,
            checked_add(nested.retained_bytes, 512)?,
        )?;
        let peak = checked_add(artifact.len() as u64, checked_add(nested.peak_bytes, 512)?)?;
        IndexMemoryEstimate::new(peak, retained)
    }

    fn open(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn QuantizedVectorSet>> {
        WholeQuantizedSet::open(
            self.identity.clone(),
            self.segmented.clone(),
            spec,
            artifact,
        )
        .map(|set| Box::new(set) as Box<dyn QuantizedVectorSet>)
    }
}
