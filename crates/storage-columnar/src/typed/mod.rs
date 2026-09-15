mod candidate;
mod candidate_range;
mod contract;
mod encoding;
mod format;
mod predicate;
mod read;
mod read_strategy;
mod registry;
mod scan;
mod statistics;

pub(crate) use candidate::{
    scan_physical_candidates, visit_all_physical_resource_ids, visit_schema_physical_resource_ids,
    visit_typed_physical_candidates,
};
pub(crate) use candidate_range::{
    visit_schema_physical_resource_ids_after, visit_typed_physical_candidates_after,
};
pub(crate) use contract::{
    MAX_TYPED_FIELDS, MAX_TYPED_PROJECTED_ROW_BYTES, MAX_TYPED_PROJECTOR_SCRATCH_BYTES,
};
pub(crate) use format::{
    DecodedProjectionPack, HEADER_BYTES, MIN_PACK_BYTES, ProjectionPackVersion,
    decode_projection_column, decode_projection_directory, decode_projection_pack,
    encode_projection_artifacts, projection_column_decode_memory_bound,
    projection_directory_prefix_len, projection_pack_decode_memory_bound,
};
pub(crate) use read::{read_physical_column, validate_selection};
#[cfg(test)]
pub(crate) use read_strategy::MAX_COALESCED_TYPED_PACK_BYTES;
pub(crate) use scan::scan_physical_predicate;
pub(crate) use statistics::{
    ProjectionStatisticsSource, decode_projection_statistics, encode_projection_statistics,
    projection_statistics_decode_memory_bound, validate_statistics_against_pack,
};

pub use candidate::{
    PhysicalCandidateKind, PhysicalIdVisitReceipt, TypedPhysicalCandidateReceipt,
    TypedPhysicalCandidateResult,
};
pub use candidate_range::{
    CandidateVisitControl, PhysicalIdRangeVisitReceipt, TypedPhysicalCandidateRangeReceipt,
};
pub use contract::{
    FiniteF64, ProjectedTypedRow, TypedColumnProjector, TypedColumnValue, TypedField,
    TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};
pub use encoding::{
    EncodedTypedColumn, TypedColumnEncodingLimits, TypedIntegerEncoding, decode_typed_column,
    encode_typed_column,
};
pub use predicate::{
    TypedPredicate, TypedPredicateAlgorithm, TypedPredicateAlgorithmKey, TypedPredicateBound,
    TypedPredicateOperator, TypedPredicateRegistry,
};
pub use read::{
    TypedColumnGroup, TypedColumnGroupState, TypedColumnReadReceipt, TypedColumnReadResult,
    TypedColumnSelection, TypedSourceFilter,
};
pub use registry::TypedProjectionRegistry;
pub use scan::{
    TypedPredicateGroup, TypedPredicateGroupState, TypedPredicateScanReceipt,
    TypedPredicateScanRequest, TypedPredicateScanResult,
};
pub use statistics::TypedColumnStatistics;
