mod contract;
mod encoding;
mod format;
mod read;
mod registry;

pub(crate) use contract::{
    MAX_TYPED_FIELDS, MAX_TYPED_PROJECTED_ROW_BYTES, MAX_TYPED_PROJECTOR_SCRATCH_BYTES,
};
pub(crate) use format::{
    DecodedProjectionPack, decode_projection_pack, encode_projection_pack,
    projection_pack_decode_memory_bound,
};
pub(crate) use read::read_physical_column;

pub use contract::{
    FiniteF64, ProjectedTypedRow, TypedColumnProjector, TypedColumnValue, TypedField,
    TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};
pub use encoding::{
    EncodedTypedColumn, TypedColumnEncodingLimits, decode_typed_column, encode_typed_column,
};
pub use read::{
    TypedColumnGroup, TypedColumnGroupState, TypedColumnReadReceipt, TypedColumnReadResult,
    TypedColumnSelection,
};
pub use registry::TypedProjectionRegistry;
