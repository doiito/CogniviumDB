//! Typed ownership for one retained or cloned Claim and its working slots.
use super::*;
use std::mem::size_of;

// Includes pinned Vec growth, a sorted reference slot, and allocator overhead.
const ROW_SCRATCH: usize = 1024;
const ALLOCATION_OVERHEAD: usize = 64;

pub(super) fn claim_bytes(claim: &Claim) -> Result<usize> {
    measure_claim(claim, false)
}

pub(in crate::engine) fn retained_claim_bytes(claim: &Claim) -> Result<usize> {
    // The source also holds a residual size per row. Include the ranking
    // heap's Vec growth, visible references, ID maps, and graph adjacency
    // slots. The text/vector/entity lists and graph frontiers can carry ID
    // copies for rows outside the final K, even on exact fallback.
    let per_row = add(3072, mul(8, claim.id.len())?)?;
    add(measure_claim(claim, true)?, per_row)
}

fn measure_claim(claim: &Claim, retained: bool) -> Result<usize> {
    let length = |len, capacity| if retained { capacity } else { len };
    let string = |s: &String| string_bytes(length(s.len(), s.capacity()));
    let json = |value: &serde_json::Value| {
        if retained {
            cognivium_semantic::json_value_retained_bytes(value)
        } else {
            cognivium_semantic::json_value_cloned_retained_bytes(value)
        }
        .map_err(indexes::semantic_error)
    };
    let mut bytes = add(4 * size_of::<(Claim, usize)>(), ROW_SCRATCH)?;
    for value in [
        &claim.id,
        &claim.tenant_id,
        &claim.subject,
        &claim.predicate,
        &claim.text,
        &claim.observation_id,
    ] {
        bytes = add(bytes, string(value)?)?;
    }
    if let Some(value) = &claim.superseded_by {
        bytes = add(bytes, string(value)?)?;
    }
    bytes = add(
        bytes,
        match &claim.object {
            TypedValue::String(value) | TypedValue::Resource(value) => string(value)?,
            TypedValue::Json(value) => json(value)?,
            TypedValue::Integer(_) | TypedValue::Float(_) | TypedValue::Boolean(_) => 0,
        },
    )?;
    bytes = add(
        bytes,
        allocation(mul(
            length(claim.embedding.len(), claim.embedding.capacity()),
            2 * size_of::<f32>(),
        )?)?,
    )?;
    // Both cloned String slots and the later sort/dedup reference buffer.
    bytes = add(
        bytes,
        allocation(mul(
            length(claim.evidence_ids.len(), claim.evidence_ids.capacity()),
            2 * size_of::<String>() + 2 * size_of::<&str>(),
        )?)?,
    )?;
    for id in &claim.evidence_ids {
        bytes = add(bytes, string(id)?)?;
    }
    for (key, value) in &claim.attributes {
        // A partially filled BTree node can allocate a full node per entry.
        bytes = add(bytes, add(2048, add(string(key)?, json(value)?)?)?)?;
    }
    Ok(bytes)
}

pub(super) fn candidate_bytes(id: &str) -> Result<usize> {
    // Captured ID, transient batch ID clone, aggregate Vec and borrowed join map.
    add(
        4 * size_of::<((String, u64), usize)>() + 2048,
        mul(2, string_bytes(id.len())?)?,
    )
}

fn string_bytes(length: usize) -> Result<usize> {
    allocation(mul(length, 2)?)
}

fn allocation(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(bytes, ALLOCATION_OVERHEAD)
    }
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(query_budget_exceeded)
}

fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(query_budget_exceeded)
}
