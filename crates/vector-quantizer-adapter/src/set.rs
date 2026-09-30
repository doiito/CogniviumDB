use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::memory::checked_add;
use cognivium_index_api::quantization::{
    PreparedQuantizedQuery, QuantizedArtifactShape, QuantizedDistanceEstimate, QuantizedVectorSet,
    VectorQuantizationSpec, VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::{
    PreparedSegmentedQuantizedQuery, SegmentedVectorQuantizationModel, SegmentedVectorQuantizer,
};

use crate::format::{self, Layout};

#[derive(Debug)]
pub(crate) struct WholeQuantizedSet {
    identity: VectorQuantizerIdentity,
    segmented: Arc<dyn SegmentedVectorQuantizer>,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: Layout,
    model: Box<dyn SegmentedVectorQuantizationModel>,
}

impl WholeQuantizedSet {
    pub(crate) fn open(
        identity: VectorQuantizerIdentity,
        segmented: Arc<dyn SegmentedVectorQuantizer>,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Self> {
        let layout = format::inspect(&identity, segmented.as_ref(), spec, artifact)?;
        let model = segmented.open_model(spec, &artifact[layout.model.clone()])?;
        validate_model(&layout, model.as_ref())?;
        validate_codes(&layout, artifact, model.as_ref())?;
        let set = Self {
            identity,
            segmented,
            spec,
            artifact: artifact.to_vec(),
            layout,
            model,
        };
        set.verify()?;
        Ok(set)
    }

    fn fixed(
        &self,
    ) -> Result<&dyn cognivium_index_api::segmented_quantization::FixedWidthVectorCodeModel> {
        self.model
            .fixed_width_codes()
            .ok_or_else(|| format::corrupt("opened segmented model has no fixed-width code port"))
    }

    fn prepared<'a>(
        &self,
        query: &'a PreparedQuantizedQuery,
    ) -> Result<&'a PreparedSegmentedQuantizedQuery> {
        if query.provider_id != self.identity.provider_id
            || query.format != self.identity.format
            || query.dimension != self.spec.dimension
        {
            return Err(format::contract(
                "prepared whole quantizer query belongs to another provider",
            ));
        }
        query
            .typed_state::<PreparedSegmentedQuantizedQuery>()
            .ok_or_else(|| format::contract("prepared whole quantizer state is incompatible"))
    }

    fn code(&self, vector_index: u64) -> Result<&[u8]> {
        let index = usize::try_from(vector_index)
            .map_err(|_| format::contract("whole quantizer index exceeds address space"))?;
        let width = self.layout.shape.code_bytes_per_vector as usize;
        let start = self
            .layout
            .codes
            .start
            .checked_add(index.checked_mul(width).ok_or_else(format::memory_limit)?)
            .ok_or_else(format::memory_limit)?;
        let end = start.checked_add(width).ok_or_else(format::memory_limit)?;
        self.artifact
            .get(start..end)
            .ok_or_else(|| format::contract("whole quantizer index is out of range"))
    }
}

impl QuantizedVectorSet for WholeQuantizedSet {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn shape(&self) -> QuantizedArtifactShape {
        self.layout.shape
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedQuantizedQuery> {
        let inner = self.model.prepare_query(query, budget)?;
        PreparedQuantizedQuery::new_typed(&self.identity, self.spec.dimension, inner)
    }

    fn estimate(
        &self,
        query: &PreparedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        let inner = self.prepared(query)?;
        self.fixed()?
            .estimate_code(inner, self.code(vector_index)?, budget)
    }

    fn verify(&self) -> Result<()> {
        let layout = format::inspect(
            &self.identity,
            self.segmented.as_ref(),
            self.spec,
            &self.artifact,
        )?;
        if layout != self.layout {
            return Err(format::corrupt(
                "opened whole quantizer layout disagrees with its artifact",
            ));
        }
        self.model.verify()?;
        validate_model(&layout, self.model.as_ref())?;
        validate_codes(&layout, &self.artifact, self.model.as_ref())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        checked_add(
            self.artifact.capacity() as u64,
            checked_add(self.model.resident_memory_bytes()?, 512)?,
        )
    }
}

fn validate_model(layout: &Layout, model: &dyn SegmentedVectorQuantizationModel) -> Result<()> {
    let fixed = model
        .fixed_width_codes()
        .ok_or_else(|| format::corrupt("segmented model has no fixed-width code port"))?;
    let shape = fixed.code_shape()?.validate(model.spec())?;
    if shape.code_bytes_per_vector != layout.shape.code_bytes_per_vector
        || shape.padded_dimension != layout.shape.padded_dimension
        || shape.model_digest != layout.model_digest
        || model.shape().training_vector_count != layout.shape.vector_count
        || model.shape().model_digest != layout.model_digest
    {
        return Err(format::corrupt(
            "segmented model or fixed-width code shape disagrees with container",
        ));
    }
    Ok(())
}

fn validate_codes(
    layout: &Layout,
    artifact: &[u8],
    model: &dyn SegmentedVectorQuantizationModel,
) -> Result<()> {
    let fixed = model
        .fixed_width_codes()
        .ok_or_else(|| format::corrupt("segmented model has no fixed-width code port"))?;
    let width = layout.shape.code_bytes_per_vector as usize;
    let codes = artifact
        .get(layout.codes.clone())
        .ok_or_else(|| format::corrupt("whole quantizer code section is out of bounds"))?;
    for code in codes.chunks_exact(width) {
        fixed
            .validate_code(code)
            .map_err(|_| format::corrupt("whole quantizer code is not canonical"))?;
    }
    Ok(())
}
