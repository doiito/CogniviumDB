use super::*;
use cognivium_storage_columnar::PhysicalRow;

#[derive(Debug, Clone, Copy)]
struct Plan {
    transitions: usize,
    rows: usize,
    payload: usize,
    pending_vec: usize,
    bytes: usize,
}
impl Plan {
    fn for_record(record: &DurableRecord, has_coverage: bool) -> Result<Option<Self>> {
        let mut transitions = 0usize;
        let mut payload = 0usize;
        let mut add = |id: &str| -> Result<()> {
            let bytes = format::payload_bytes(id.len()).map_err(|_| plan_error())?;
            transitions = transitions.checked_add(1).ok_or_else(plan_error)?;
            payload = payload.checked_add(bytes).ok_or_else(plan_error)?;
            Ok(())
        };
        match record {
            DurableRecord::Knowledge(record) => add(&record.observation.id)?,
            DurableRecord::Management(record) => match &record.operation {
                ManagementOperation::ExpireObservation { observation_id, .. } => {
                    add(observation_id)?
                }
                ManagementOperation::ExpireObservationBatch { transitions, .. } => {
                    for transition in transitions {
                        add(&transition.observation_id)?;
                    }
                }
                _ => {}
            },
            DurableRecord::Integration(_) => {
                for child in record.knowledge_entries() {
                    add(&child.observation.id)?;
                }
            }
        }
        Self::from_totals(transitions, payload, has_coverage)
    }
    fn from_totals(transitions: usize, payload: usize, has_coverage: bool) -> Result<Option<Self>> {
        if transitions == 0 && !has_coverage {
            return Ok(None);
        }
        let locator_rows = transitions.checked_mul(2).ok_or_else(plan_error)?;
        let rows = locator_rows
            .checked_add(usize::from(has_coverage))
            .ok_or_else(plan_error)?;
        let pending_vec = rows
            .checked_mul(size_of::<Mutation>())
            .and_then(|n| n.checked_add(64))
            .ok_or_else(plan_error)?;
        let bytes = locator_rows
            .checked_mul(format::KEY_BYTES + format::TYPE_URL.len() + 3 * 16)
            .and_then(|n| {
                n.checked_add(usize::from(has_coverage) * coverage::MUTATION_FIELDS_BYTES)
            })
            .and_then(|n| n.checked_add(payload))
            .and_then(|n| n.checked_add(pending_vec))
            .and_then(|n| n.checked_add(size_of::<WriteProjection>() + 256))
            .ok_or_else(plan_error)?;
        Ok(Some(Self {
            transitions,
            rows,
            payload,
            pending_vec,
            bytes,
        }))
    }
}

/// Holds new fields and the original batch/prepare-clone overlap until the
/// provider's independently-owned prepared Delta candidate takes over.
pub(in crate::engine) struct WriteProjection {
    pending: Vec<Mutation>,
    remaining: usize,
    remaining_payload: usize,
    plan: Plan,
    coverage: Option<VerifiedReviewDirectoryPrefix>,
    owner: MemoryReservation,
}
impl std::fmt::Debug for WriteProjection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReviewDirectoryWriteProjection")
            .field("rows", &self.pending.len())
            .finish_non_exhaustive()
    }
}
impl WriteProjection {
    pub(in crate::engine::authority) fn new(
        record: &DurableRecord,
        memory: Option<&SharedMemoryBudget>,
        coverage: Option<VerifiedReviewDirectoryPrefix>,
    ) -> Result<Option<Self>> {
        let Some(plan) = Plan::for_record(record, coverage.is_some())? else {
            return Ok(None);
        };
        let memory = memory
            .ok_or_else(|| corrupt_message("review projection requires a parent memory account"))?;
        let owner = memory.reserve(plan.bytes).map_err(|_| memory_error())?;
        let mut pending = Vec::new();
        pending
            .try_reserve_exact(plan.rows)
            .map_err(|_| memory_error())?;
        Ok(Some(Self {
            pending,
            remaining: plan.transitions,
            remaining_payload: plan.payload,
            plan,
            coverage,
            owner,
        }))
    }

    pub(in crate::engine::authority) fn transition(
        &mut self,
        previous: Option<&Observation>,
        next: &Observation,
    ) -> Result<()> {
        let next_stamp = stamp(next)?;
        let next_key = format::Key::for_entry(
            next_stamp.bindings,
            next_stamp.status,
            next_stamp.created_at,
        );
        let previous_key = previous
            .map(|previous| -> Result<_> {
                if previous.tenant_id != next.tenant_id
                    || previous.id != next.id
                    || previous.created_at != next.created_at
                    || previous.commit_seq >= next.commit_seq
                {
                    return Err(corrupt_message(
                        "review locator transition identity, timestamp or predecessor differs",
                    ));
                }
                let previous = stamp(previous)?;
                Ok(format::Key::for_entry(
                    previous.bindings,
                    previous.status,
                    previous.created_at,
                ))
            })
            .transpose()?
            .filter(|key| key != &next_key);
        let payload_bytes = format::payload_bytes(next.id.len()).map_err(|_| plan_error())?;
        let rows = 1 + usize::from(previous_key.is_some());
        if self.remaining == 0
            || payload_bytes > self.remaining_payload
            || self
                .pending
                .len()
                .checked_add(rows)
                .is_none_or(|n| n > self.plan.rows)
        {
            return Err(plan_error());
        }
        let put = locator_put(next_key, next_stamp, &next.id, payload_bytes)?;
        let delete = previous_key.map(locator_delete).transpose()?;
        // Complete both fallible builds before publishing either pending row.
        if let Some(delete) = delete {
            self.pending.push(delete);
        }
        self.pending.push(put);
        self.remaining -= 1;
        self.remaining_payload -= payload_bytes;
        Ok(())
    }

    pub(in crate::engine) fn finish(
        mut self,
        mutations: &mut Vec<Mutation>,
    ) -> Result<MemoryReservation> {
        if self.remaining != 0 {
            return Err(plan_error());
        }
        if let Some(coverage) = self.coverage {
            self.pending.push(coverage.mutation()?);
        }
        let count = mutations
            .len()
            .checked_add(self.pending.len())
            .ok_or_else(plan_error)?;
        let target_capacity = mutations.capacity().max(count);
        let target_vec = target_capacity
            .checked_mul(size_of::<Mutation>())
            .and_then(|n| n.checked_add(64))
            .ok_or_else(plan_error)?;
        let clone_bytes = clone_plan(mutations.iter().chain(self.pending.iter()), count)?;
        self.owner
            .grow(target_vec.checked_add(clone_bytes).ok_or_else(plan_error)?)
            .map_err(|_| memory_error())?;
        mutations
            .try_reserve_exact(self.pending.len())
            .map_err(|_| memory_error())?;
        mutations.append(&mut self.pending);
        drop(self.pending);
        self.owner
            .shrink(self.plan.pending_vec)
            .map_err(|_| plan_error())?;
        Ok(self.owner)
    }
}

pub(super) fn locator_put(
    key: format::Key,
    stamp: format::Stamp,
    id: &str,
    payload_bytes: usize,
) -> Result<Mutation> {
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(payload_bytes)
        .map_err(|_| memory_error())?;
    payload.resize(payload_bytes, 0);
    format::encode(stamp, id, &mut payload).map_err(|_| plan_error())?;
    locator_mutation(key, MutationOperation::Put, payload)
}

pub(super) fn locator_delete(key: format::Key) -> Result<Mutation> {
    locator_mutation(key, MutationOperation::Delete, Vec::new())
}

fn locator_mutation(
    key: format::Key,
    operation: MutationOperation,
    payload: Vec<u8>,
) -> Result<Mutation> {
    Ok(Mutation {
        resource_id: ResourceId::parse(key.as_str().to_owned()).map_err(storage_error)?,
        type_url: format::TYPE_URL.into(),
        schema_version: format::SCHEMA_VERSION,
        operation,
        payload,
    })
}

/// LocalStorage's TrustedLen collect and exact String/Vec clones allocate this
/// transient complete batch before Delta reserves its separate retained rows.
fn clone_plan<'a>(mut rows: impl Iterator<Item = &'a Mutation>, count: usize) -> Result<usize> {
    let frame = count
        .checked_mul(size_of::<PhysicalRow>())
        .and_then(|n| n.checked_add(256))
        .ok_or_else(plan_error)?;
    rows.try_fold(frame, |sum, row| {
        row.resource_id
            .as_str()
            .len()
            .checked_add(row.type_url.len())
            .and_then(|n| n.checked_add(row.payload.len()))
            .and_then(|n| n.checked_add(3 * 16))
            .and_then(|n| sum.checked_add(n))
            .ok_or_else(plan_error)
    })
}

#[cfg(test)]
mod tests;
