//! Shared ordinary/encrypted retrieval from a fixed durable authority snapshot.
use std::collections::{BTreeMap, HashSet};
use std::time::Instant;

use super::{Error, Result, authority::AuthorityReadSnapshot, now_millis};
use crate::model::{ContradictionStatus, EvidenceBundle, QueryResultLease, RetrievalRequest};
use crate::retrieval::{self, IndexWorkBudget, RetrievalIndexes, SparseRetrievalChannel};
use cognivium_common::{
    Deadline, MemoryReservation, ResourceBudget, SharedMemoryBudget, SharedResourceBudget,
};

mod claims;
mod ranking_memory;
mod source;
#[cfg(test)]
pub(super) mod source_probe;
pub(in crate::engine) use source::AdmittedSources;

pub(super) struct RetrievalAuthority<'a> {
    pub head: u64,
    pub requested: u64,
    pub authority: &'a dyn AuthorityReadSnapshot,
    pub indexes: RetrievalIndexes<'a>,
    pub sparse: Option<&'a SparseRetrievalChannel>,
    pub memory: &'a SharedMemoryBudget,
    pub deadline: Deadline,
    pub started: Instant,
    pub diagnostics: bool,
}

impl RetrievalAuthority<'_> {
    pub(super) fn retrieve(
        &self,
        tenant: &str,
        request: &RetrievalRequest,
        index_work: &mut IndexWorkBudget,
    ) -> Result<EvidenceBundle> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        // Pay request cloning/tokenization before allocating. Per-row decoder
        // envelopes also fund ranking maps, copied facts and owner vectors.
        let input_bytes = request
            .query
            .len()
            .checked_mul(256)
            .and_then(|n| {
                request
                    .query_vector
                    .len()
                    .checked_mul(32)
                    .and_then(|v| n.checked_add(v))
            })
            .and_then(|n| n.checked_add(16 * 1024))
            .ok_or_else(memory_overflow)?;
        let _input = self.memory.reserve(input_bytes).map_err(memory_error)?;
        let mut result_owner = self.memory.reserve(16 * 1024).map_err(memory_error)?;
        let bytes = u64::try_from(request.max_materialized_bytes)
            .map_err(|_| Error::InvalidInput("retrieval byte budget exceeds u64".into()))?;
        let work = SharedResourceBudget::new(
            ResourceBudget::new(request.max_scan_work, bytes, self.deadline),
            self.memory,
        )
        .map_err(resource_error)?;
        let options = cognivium_storage_api::TypeScanOptions {
            deadline: self.deadline,
            work,
        };
        let valid_time = request.valid_time.unwrap_or_else(now_millis);
        let mut source = claims::Sources {
            claims: AdmittedSources::new(self.memory)?,
            ranking: ranking_memory::RankingMemory::new(self.memory, request.max_candidates)?,
            reader: self,
            tenant,
            valid_time,
            options: &options,
            limit: request.max_candidates,
        };
        #[cfg(test)]
        before_reads();
        let mut contradiction_memory = Vec::new();
        let mut load_conflicts = |ids: &HashSet<&str>, maximum: usize| {
            if ids.is_empty() {
                return Ok((Vec::new(), false));
            }
            let mut retained = BTreeMap::new();
            let mut truncated = false;
            self.authority.visit_retrieval_contradictions(
                tenant,
                &options,
                self.memory,
                &mut |relation, owner| {
                    // The tuple always destroys the data before its fee, even
                    // when a filtered row or a duplicate exits this callback.
                    let owned = (relation, owner);
                    let relation = &owned.0;
                    if relation.status != ContradictionStatus::Open
                        || (!ids.contains(relation.left_claim_id.as_str())
                            && !ids.contains(relation.right_claim_id.as_str()))
                    {
                        return Ok(true);
                    }
                    if retained.insert(relation.id.clone(), owned).is_some() {
                        return Err(Error::Corruption {
                            offset: 0,
                            reason: "retrieval authority contains duplicate contradiction IDs"
                                .into(),
                        });
                    }
                    if retained.len() > maximum {
                        retained.pop_last();
                        truncated = true;
                    }
                    Ok(true)
                },
            )?;
            let mut relations = Vec::with_capacity(retained.len());
            for (relation, owner) in retained.into_values() {
                contradiction_memory.push(owner);
                relations.push(relation);
            }
            Ok((relations, truncated))
        };
        let mut evidence_memory = Vec::new();
        let mut load_evidence = |ids: &[String]| {
            let metadata = ids
                .len()
                .checked_mul(1024)
                .and_then(|n| n.checked_add(4096))
                .ok_or_else(memory_overflow)?;
            evidence_memory.push(self.memory.reserve(metadata).map_err(memory_error)?);
            let mut evidence = Vec::with_capacity(ids.len());
            self.authority.visit_retrieval_evidence(
                tenant,
                ids,
                request.max_materialized_bytes,
                &options,
                self.memory,
                &mut |item, owner| {
                    evidence_memory.push(owner);
                    evidence.push(item);
                    Ok(true)
                },
            )?;
            Ok(evidence)
        };
        let mut frozen = request.clone();
        frozen.snapshot_seq = Some(self.requested);
        frozen.valid_time = Some(valid_time);
        let mut result = retrieval::retrieve_visible(
            self.head,
            &mut source,
            self.indexes,
            self.sparse,
            tenant,
            &frozen,
            index_work,
            self.deadline,
            self.started,
            &mut load_conflicts,
            &mut load_evidence,
        )?;
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        // Transfer already-paid source envelopes, rather than admitting an
        // encoded result after its business objects have been constructed.
        let mut selected = result
            .facts
            .iter()
            .map(|fact| (fact.claim.id.as_str(), fact.claim.system_from))
            .collect::<Vec<_>>();
        selected.sort_unstable();
        let claims::Sources {
            claims, ranking, ..
        } = source;
        let is_selected = |(claim, _): &(crate::model::Claim, usize)| {
            selected
                .binary_search(&(claim.id.as_str(), claim.system_from))
                .is_ok()
        };
        ranking.transfer(
            claims
                .values()
                .filter(|row| is_selected(row))
                .map(|row| row.1),
            &mut result_owner,
        )?;
        claims.release_to(is_selected, &mut result_owner)?;
        for mut owner in contradiction_memory.into_iter().chain(evidence_memory) {
            result_owner.absorb_from(&mut owner).map_err(memory_error)?;
        }
        result._result_memory = Some(QueryResultLease::new(result_owner));
        Ok(result)
    }

    fn probe(&self, stage: &str) {
        #[cfg(test)]
        if self.diagnostics {
            eprintln!(
                "online_query_probe stage={stage} elapsed_us={}",
                self.started.elapsed().as_micros()
            );
        }
        #[cfg(not(test))]
        let _ = (stage, self.diagnostics);
    }
}

fn memory_overflow() -> Error {
    Error::Backpressure {
        code: "RETRIEVAL_QUERY_MEMORY".into(),
        message: "retrieval memory bound overflows".into(),
    }
}
fn memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "RETRIEVAL_QUERY_MEMORY".into(),
        message: error.message,
    }
}
fn resource_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    }
}

#[cfg(test)]
thread_local! { static BEFORE_READS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) }; }
#[cfg(test)]
fn before_reads() {
    if let Some(probe) = BEFORE_READS.with(|p| p.borrow_mut().take()) {
        probe();
    }
}
#[cfg(test)]
pub(super) fn with_before_reads<T>(
    probe: impl FnOnce() + 'static,
    operation: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BEFORE_READS.with(|p| {
                p.borrow_mut().take();
            });
        }
    }
    BEFORE_READS.with(|p| {
        assert!(p.borrow_mut().replace(Box::new(probe)).is_none());
    });
    let _reset = Reset;
    operation()
}
