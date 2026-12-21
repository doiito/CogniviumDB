//! A paid, resumable prefix of the existing append-only Claim version log.
use super::*;
use cognivium_common::{MemoryReservation, StableError};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::TryLockError;

type Key = ([u8; 32], String, u64);
#[derive(Default)]
pub(in crate::engine) struct Directory {
    entries: BTreeMap<Key, bool>,
    covered: usize,
    owner: Option<MemoryReservation>,
}

impl std::fmt::Debug for Directory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Directory")
            .field("covered", &self.covered)
            .field("entries", &self.entries.len())
            .finish()
    }
}

fn digest(tenant: &str, field: &str, value: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    for part in [tenant, field, value] {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    *hash.finalize().as_bytes()
}

fn cost(claim: &Claim) -> usize {
    2 * (256 + claim.id.len()) + claim.tenant_id.len() + claim.subject.len() + claim.predicate.len()
}

/// No I/O and no wait for a competing reader. A missed or partial update is
/// covered by the paid, resumable ensure() before any subsequent selection.
pub(in crate::engine) fn warm(db: &Database, state: &State) {
    let mut remaining = db.config.claim_field_warmup_bytes;
    if remaining == 0 {
        return;
    }
    let Ok(mut directory) = db.claim_fields.try_write() else {
        return;
    };
    let Some(pending) = state.knowledge.claim_versions.get(directory.covered..) else {
        return;
    };
    for claim in pending.iter().take(512) {
        let charge = cost(claim);
        if charge > remaining || directory.append(db, claim, charge).is_err() {
            break;
        }
        remaining -= charge;
    }
}

impl Directory {
    fn append(&mut self, db: &Database, claim: &Claim, bytes: usize) -> Result<()> {
        // Include node slack and owned ID allocations. No payload is retained.
        let ticket = db
            .index_memory
            .source_memory_budget()
            .reserve(bytes)
            .map_err(|_| Error::Backpressure {
                code: "INDEX_MEMORY_CONTRACT".into(),
                message: "Claim field directory exceeds index memory".into(),
            })?;
        if let Some(owner) = &mut self.owner {
            owner.absorb(ticket).map_err(candidate_error)?;
        } else {
            self.owner = Some(ticket);
        }
        let visible = matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested);
        for (field, value) in [("subject", &claim.subject), ("predicate", &claim.predicate)] {
            let key = (
                digest(&claim.tenant_id, field, value),
                claim.id.clone(),
                claim.system_from,
            );
            self.entries.insert(key, visible);
        }
        self.covered += 1;
        Ok(())
    }

    pub(super) fn select(
        &self,
        session: &FrozenClaimFields,
        field: &str,
        value: &str,
        after: Option<&str>,
        limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Selection> {
        if self.covered < session.end {
            return Err(corrupt_message("incomplete field directory"));
        }
        let hash = digest(session.tenant.as_str(), field, value);
        let mut cursor = after.unwrap_or("").to_owned();
        let mut result = Selection {
            ids: Vec::with_capacity(limit),
            visited: 0,
            exhausted: false,
        };
        while result.ids.len() < limit {
            budget.check_deadline().map_err(candidate_error)?;
            let next = self
                .entries
                .range((Excluded((hash, cursor, u64::MAX)), Unbounded))
                .next();
            let Some(((key, id, _), _)) = next.filter(|((key, _, _), _)| *key == hash) else {
                result.exhausted = true;
                break;
            };
            budget.consume_candidates(1).map_err(candidate_error)?;
            result.visited += 1;
            cursor = id.clone();
            let latest = self
                .entries
                .range(..=(*key, cursor.clone(), session.snapshot))
                .next_back();
            if let Some(((scope, found, version), true)) = latest
                && scope == key
                && found == id
            {
                result.ids.push((cursor.clone(), *version));
            }
        }
        Ok(result)
    }
}

pub(super) struct Selection {
    pub ids: Vec<(String, u64)>,
    pub visited: usize,
    pub exhausted: bool,
}

pub(super) fn check(budget: &ResourceBudget, cancelled: &AtomicBool) -> Result<()> {
    if cancelled.load(Ordering::Acquire) {
        return Err(candidate_error(StableError::new(
            "OPERATION_CANCELLED",
            "field maintenance cancelled",
        )));
    }
    budget.check_deadline().map_err(candidate_error)
}

/// Release the State read lock between batches. A concurrent reader may have
/// completed the prefix while we waited, so recheck under the writer lock.
pub(super) fn ensure(
    db: &Database,
    end: usize,
    budget: &mut ResourceBudget,
    cancelled: &AtomicBool,
    rows: usize,
    bytes: usize,
) -> Result<bool> {
    let mut attempted = false;
    loop {
        check(budget, cancelled)?;
        if read_before(&db.claim_fields, budget.deadline())?.covered >= end {
            return Ok(attempted);
        }
        let state = read_before(&db.state, budget.deadline())?;
        let mut directory = match db.claim_fields.try_write() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(_)) => {
                return Err(corrupt_message("Claim directory poisoned"));
            }
            Err(TryLockError::WouldBlock) => {
                drop(state);
                std::thread::park_timeout(
                    Duration::from_millis(1).min(budget.deadline().remaining()),
                );
                continue;
            }
        };
        if directory.covered >= end {
            return Ok(attempted);
        }
        let slice = state
            .knowledge
            .claim_versions
            .get(directory.covered..end)
            .ok_or_else(|| corrupt_message("Claim log prefix changed"))?;
        let mut remaining = bytes;
        for claim in slice.iter().take(rows) {
            check(budget, cancelled)?;
            let charge = cost(claim);
            if charge > remaining {
                if remaining == bytes {
                    return Err(Error::Backpressure {
                        code: "BUDGET_EXCEEDED".into(),
                        message: "Claim field row exceeds materialization bound".into(),
                    });
                }
                break;
            }
            remaining -= charge;
            budget.consume_candidates(1).map_err(candidate_error)?;
            budget.consume_io(charge as u64).map_err(candidate_error)?;
            directory.append(db, claim, charge)?;
            attempted = true;
        }
    }
}
