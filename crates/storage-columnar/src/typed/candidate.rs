use cognivium_common::{Deadline, MemoryReservation, Result, StableError};
use cognivium_types::ResourceId;

use crate::{LazyReadOperationObserver, LazyReadOperationReceipt, SegmentReader};

use super::{
    TypedPredicateGroupState, TypedPredicateScanReceipt, TypedPredicateScanRequest,
    TypedPredicateScanResult,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypedPhysicalCandidateReceipt {
    pub predicate: TypedPredicateScanReceipt,
    pub authority: LazyReadOperationReceipt,
    pub matched_candidates: u64,
    pub fallback_candidates: u64,
    pub physical_candidates: u64,
    pub maximum_candidate_admitted_bytes: u64,
    pub retained_candidate_bytes: u64,
}

#[derive(Debug)]
pub struct TypedPhysicalCandidateResult {
    pub resource_ids: Vec<ResourceId>,
    pub receipt: TypedPhysicalCandidateReceipt,
    _predicate: TypedPredicateScanResult,
    _candidate_memory: MemoryReservation,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhysicalIdVisitReceipt {
    pub authority: LazyReadOperationReceipt,
    pub physical_candidates: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalCandidateKind {
    TypedMatch,
    Fallback,
}

pub(crate) fn scan_physical_candidates(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
) -> Result<TypedPhysicalCandidateResult> {
    let predicate = reader.scan_typed_physical_predicate(request)?;
    let physical_candidates =
        physical_candidate_count(reader, &predicate, request.max_candidate_rows)?;
    let bytes_per_candidate = std::mem::size_of::<ResourceId>()
        .checked_add(reader.limits.max_resource_id_bytes)
        .ok_or_else(|| limit("typed physical candidate size overflows"))?;
    let admitted_bytes = physical_candidates
        .checked_mul(bytes_per_candidate)
        .ok_or_else(|| limit("typed physical candidate memory overflows"))?;
    let mut candidate_memory = reader
        .decoded_groups
        .read_memory()
        .reserve_lazy_decode(admitted_bytes)?;
    let mut resource_ids = Vec::new();
    resource_ids
        .try_reserve_exact(physical_candidates)
        .map_err(|_| limit("typed physical candidate allocation failed"))?;
    let (predicate, mut receipt) = visit_typed_candidates(reader, request, predicate, |id, _| {
        resource_ids.push(id.clone());
        Ok(())
    })?;
    if resource_ids.len() != physical_candidates {
        return Err(corrupt("typed physical candidate mapping lost rows"));
    }
    let retained_bytes = resource_ids.iter().try_fold(
        resource_ids
            .capacity()
            .checked_mul(std::mem::size_of::<ResourceId>())
            .ok_or_else(|| limit("typed candidate retained capacity overflows"))?,
        |total, id| {
            total
                .checked_add(id.as_str().len())
                .ok_or_else(|| limit("typed candidate retained bytes overflow"))
        },
    )?;
    if retained_bytes > admitted_bytes {
        return Err(corrupt(
            "typed candidate allocation exceeded its admitted memory",
        ));
    }
    candidate_memory
        .shrink(admitted_bytes - retained_bytes)
        .map_err(|error| corrupt(error.message))?;
    receipt.maximum_candidate_admitted_bytes = to_u64(admitted_bytes)?;
    receipt.retained_candidate_bytes = to_u64(retained_bytes)?;
    Ok(TypedPhysicalCandidateResult {
        resource_ids,
        receipt,
        _predicate: predicate,
        _candidate_memory: candidate_memory,
    })
}

pub(crate) fn visit_typed_physical_candidates(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
    visitor: &mut dyn FnMut(&ResourceId, PhysicalCandidateKind) -> Result<()>,
) -> Result<TypedPhysicalCandidateReceipt> {
    let predicate = reader.scan_typed_physical_predicate(request)?;
    let (_, receipt) = visit_typed_candidates(reader, request, predicate, visitor)?;
    Ok(receipt)
}

pub(crate) fn visit_all_physical_resource_ids(
    reader: &SegmentReader,
    max_candidate_rows: usize,
    deadline: Option<Deadline>,
    visitor: &mut dyn FnMut(&ResourceId, PhysicalCandidateKind) -> Result<()>,
) -> Result<PhysicalIdVisitReceipt> {
    if max_candidate_rows == 0 || reader.row_count() > max_candidate_rows {
        return Err(limit("physical ResourceID visit exceeds its row limit"));
    }
    let authority = LazyReadOperationObserver::new();
    let mut candidates = 0usize;
    for group in reader.groups.iter() {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let rows = reader.lazy_group(group, Some(&authority))?;
        if rows.len() != group.row_count {
            return Err(corrupt("authority metadata row count changed"));
        }
        for row in rows.iter() {
            visitor(&row.header().resource_id, PhysicalCandidateKind::Fallback)?;
            candidates = candidates
                .checked_add(1)
                .ok_or_else(|| limit("physical ResourceID count overflows"))?;
        }
    }
    Ok(PhysicalIdVisitReceipt {
        authority: authority.receipt(),
        physical_candidates: to_u64(candidates)?,
    })
}

fn visit_typed_candidates(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
    predicate: TypedPredicateScanResult,
    mut visitor: impl FnMut(&ResourceId, PhysicalCandidateKind) -> Result<()>,
) -> Result<(TypedPredicateScanResult, TypedPhysicalCandidateReceipt)> {
    let physical_candidates =
        physical_candidate_count(reader, &predicate, request.max_candidate_rows)?;
    let authority = LazyReadOperationObserver::new();
    let mut matched_candidates = 0usize;
    let mut fallback_candidates = 0usize;
    for (group, mapped) in reader.groups.iter().zip(&predicate.groups) {
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        if mapped.first_row != group.first_row || mapped.row_count != group.row_count {
            return Err(corrupt("typed predicate group identity changed"));
        }
        let selected = match &mapped.state {
            TypedPredicateGroupState::MatchedOrdinals(ordinals) if ordinals.is_empty() => continue,
            TypedPredicateGroupState::PrunedByStatistics => continue,
            TypedPredicateGroupState::MatchedOrdinals(ordinals) => Some(ordinals.as_slice()),
            TypedPredicateGroupState::FallbackRequired => None,
        };
        let rows = reader.lazy_group(group, Some(&authority))?;
        if rows.len() != group.row_count {
            return Err(corrupt("authority metadata row count changed"));
        }
        match selected {
            Some(ordinals) => {
                let mut previous = None;
                for &ordinal in ordinals {
                    let ordinal = usize::try_from(ordinal)
                        .map_err(|_| corrupt("typed physical ordinal exceeds address space"))?;
                    if previous.is_some_and(|value| value >= ordinal) {
                        return Err(corrupt("typed physical ordinals are not strictly ordered"));
                    }
                    let row = rows
                        .get(ordinal)
                        .ok_or_else(|| corrupt("typed physical ordinal is outside its group"))?;
                    visitor(&row.header().resource_id, PhysicalCandidateKind::TypedMatch)?;
                    previous = Some(ordinal);
                    matched_candidates += 1;
                }
            }
            None => {
                for row in rows.iter() {
                    visitor(&row.header().resource_id, PhysicalCandidateKind::Fallback)?;
                }
                fallback_candidates = fallback_candidates
                    .checked_add(rows.len())
                    .ok_or_else(|| limit("typed fallback candidate count overflows"))?;
            }
        }
    }
    if matched_candidates
        .checked_add(fallback_candidates)
        .is_none_or(|count| count != physical_candidates)
    {
        return Err(corrupt("typed physical candidate mapping lost rows"));
    }
    let receipt = TypedPhysicalCandidateReceipt {
        predicate: predicate.receipt,
        authority: authority.receipt(),
        matched_candidates: to_u64(matched_candidates)?,
        fallback_candidates: to_u64(fallback_candidates)?,
        physical_candidates: to_u64(physical_candidates)?,
        maximum_candidate_admitted_bytes: 0,
        retained_candidate_bytes: 0,
    };
    Ok((predicate, receipt))
}

fn physical_candidate_count(
    reader: &SegmentReader,
    predicate: &TypedPredicateScanResult,
    max_candidate_rows: usize,
) -> Result<usize> {
    if predicate.groups.len() != reader.groups.len() {
        return Err(corrupt("typed predicate group mapping is incomplete"));
    }
    let physical_candidates = predicate.groups.iter().try_fold(0usize, |total, group| {
        let rows = match &group.state {
            TypedPredicateGroupState::MatchedOrdinals(ordinals) => ordinals.len(),
            TypedPredicateGroupState::FallbackRequired => group.row_count,
            TypedPredicateGroupState::PrunedByStatistics => 0,
        };
        total
            .checked_add(rows)
            .ok_or_else(|| limit("typed physical candidate count overflows"))
    })?;
    if physical_candidates > max_candidate_rows {
        return Err(limit(
            "typed physical candidate and fallback limit exceeded",
        ));
    }
    Ok(physical_candidates)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_PREDICATE_LIMIT", message)
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed candidate count exceeds u64"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::{
        ColumnCodecRegistry, ColumnarLimits, PhysicalRow, RowOperation, SortedSegmentEncoder,
        TypedColumnProjector, TypedColumnSelection, TypedColumnValue, TypedField, TypedPredicate,
        TypedPredicateAlgorithmKey, TypedPredicateOperator, TypedProjectionSchema,
        TypedProjectionSource, TypedProjectorKey, TypedValueKind,
    };

    #[derive(Debug)]
    struct LengthProjector;

    impl TypedColumnProjector for LengthProjector {
        fn key(&self) -> TypedProjectorKey {
            TypedProjectorKey::new(801, 1)
        }

        fn project(
            &self,
            source: TypedProjectionSource<'_>,
            _: &TypedProjectionSchema,
            output: &mut Vec<Option<TypedColumnValue>>,
        ) -> Result<()> {
            output.push(Some(TypedColumnValue::UnsignedInteger(
                source.payload.len() as u64,
            )));
            Ok(())
        }
    }

    fn codecs() -> Arc<ColumnCodecRegistry> {
        let mut codecs = ColumnCodecRegistry::with_builtins();
        codecs
            .typed_projections_mut()
            .register_projector(Arc::new(LengthProjector))
            .unwrap();
        codecs
            .typed_projections_mut()
            .register_schema(
                TypedProjectionSchema::new(
                    802,
                    1,
                    3,
                    TypedProjectorKey::new(801, 1),
                    "candidate.typed",
                    1,
                    1,
                    vec![TypedField {
                        field_id: 1,
                        name: "payload_bytes".into(),
                        kind: TypedValueKind::UnsignedInteger,
                        nullable: false,
                        max_value_bytes: 8,
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        Arc::new(codecs)
    }

    fn row(id: &str, sequence: u64, type_url: &str, payload_bytes: usize) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(sequence),
            type_url: type_url.into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![sequence as u8; payload_bytes],
        }
    }

    fn reader() -> (SegmentReader, Arc<ColumnCodecRegistry>) {
        let codecs = codecs();
        let limits = ColumnarLimits {
            row_group_rows: 2,
            ..ColumnarLimits::default()
        };
        let mut encoder =
            SortedSegmentEncoder::new_with_codecs(limits.clone(), codecs.clone()).unwrap();
        for row in [
            row("a", 1, "candidate.typed", 1),
            row("b", 1, "candidate.typed", 2),
            row("c", 1, "candidate.typed", 12),
            row("d", 1, "candidate.typed", 3),
            row("e", 1, "candidate.other", 30),
            row("f", 1, "candidate.other", 30),
        ] {
            encoder.push(row).unwrap();
        }
        let (bytes, _) = encoder.finish().unwrap();
        (
            SegmentReader::open_with_codec_registry(bytes, limits, codecs.clone()).unwrap(),
            codecs,
        )
    }

    fn request(codecs: &ColumnCodecRegistry, maximum: usize) -> TypedPredicateScanRequest {
        let selection = TypedColumnSelection::from_schema(
            codecs.typed_projections().schema(802, 1).unwrap(),
            1,
        )
        .unwrap();
        TypedPredicateScanRequest::new(
            selection,
            TypedPredicate::compare(
                TypedPredicateAlgorithmKey::scalar_v1(),
                TypedPredicateOperator::GreaterOrEqual,
                TypedColumnValue::UnsignedInteger(10),
            )
            .unwrap(),
            maximum,
        )
        .unwrap()
    }

    #[test]
    fn candidate_mapping_skips_pruned_headers_and_completes_fallback_groups() {
        let (reader, codecs) = reader();
        let result = reader
            .scan_typed_physical_candidates(&request(&codecs, 3))
            .unwrap();
        assert_eq!(
            result
                .resource_ids
                .iter()
                .map(ResourceId::as_str)
                .collect::<Vec<_>>(),
            vec!["c", "e", "f"]
        );
        assert_eq!(result.receipt.predicate.groups_pruned_by_statistics, 1);
        assert_eq!(result.receipt.predicate.groups_evaluated, 1);
        assert_eq!(result.receipt.predicate.groups_requiring_fallback, 1);
        assert_eq!(result.receipt.matched_candidates, 1);
        assert_eq!(result.receipt.fallback_candidates, 2);
        assert_eq!(result.receipt.physical_candidates, 3);
        assert_eq!(result.receipt.authority.lazy.metadata_read_calls, 2);
        assert_eq!(result.receipt.authority.lazy.payload_read_bytes, 0);
        drop(result);
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
    }

    #[test]
    fn fallback_candidates_share_the_atomic_limit_before_header_io() {
        let (reader, codecs) = reader();
        let before = reader.lazy_usage();
        assert_eq!(
            reader
                .scan_typed_physical_candidates(&request(&codecs, 2))
                .unwrap_err()
                .code,
            "TYPED_PREDICATE_LIMIT"
        );
        assert_eq!(
            reader.lazy_usage().metadata_read_calls,
            before.metadata_read_calls
        );
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
    }

    #[test]
    fn visitors_preserve_candidate_origin_and_all_id_limits_and_deadline() {
        let (reader, codecs) = reader();
        let mut candidates = Vec::new();
        let receipt = reader
            .visit_typed_physical_candidates(&request(&codecs, 3), &mut |id, kind| {
                candidates.push((id.as_str().to_owned(), kind));
                Ok(())
            })
            .unwrap();
        assert_eq!(
            candidates,
            vec![
                ("c".into(), PhysicalCandidateKind::TypedMatch),
                ("e".into(), PhysicalCandidateKind::Fallback),
                ("f".into(), PhysicalCandidateKind::Fallback),
            ]
        );
        assert_eq!(receipt.physical_candidates, 3);

        let before = reader.lazy_usage().metadata_read_calls;
        assert_eq!(
            reader
                .visit_all_physical_resource_ids(5, None, &mut |_, _| Ok(()))
                .unwrap_err()
                .code,
            "TYPED_PREDICATE_LIMIT"
        );
        assert_eq!(reader.lazy_usage().metadata_read_calls, before);
        let mut all = Vec::new();
        let receipt = reader
            .visit_all_physical_resource_ids(6, None, &mut |id, kind| {
                all.push((id.as_str().to_owned(), kind));
                Ok(())
            })
            .unwrap();
        assert_eq!(receipt.physical_candidates, 6);
        assert!(
            all.iter()
                .all(|(_, kind)| *kind == PhysicalCandidateKind::Fallback)
        );
        assert_eq!(reader.lazy_usage().payload_read_bytes, 0);

        let expired = request(&codecs, 3).with_deadline(Some(Deadline::after(Duration::ZERO)));
        assert_eq!(
            reader
                .visit_typed_physical_candidates(&expired, &mut |_, _| Ok(()))
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
    }
}
