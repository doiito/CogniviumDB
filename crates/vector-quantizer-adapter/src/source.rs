use cognivium_common::Result;
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;

#[derive(Debug, Clone, Copy)]
pub(crate) struct BorrowedVectors<'a> {
    vectors: &'a [Vec<f32>],
    shape: VectorQuantizationInput,
}

impl<'a> BorrowedVectors<'a> {
    pub(crate) fn new(vectors: &'a [Vec<f32>], shape: VectorQuantizationInput) -> Self {
        Self { vectors, shape }
    }
}

impl ReplayableVectorSource for BorrowedVectors<'_> {
    fn shape(&self) -> VectorQuantizationInput {
        self.shape
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.vectors.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}
