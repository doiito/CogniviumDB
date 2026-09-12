// This design-first slice is consumed by tests now and by the final artifact
// producer in the next slice.
#[allow(dead_code)]
pub(crate) mod external;
mod producer;

pub(crate) use producer::PagedArtifactProducer;
