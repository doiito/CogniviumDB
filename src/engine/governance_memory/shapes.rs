//! Borrowed shapes of the actual native builders and their scratch data.
use super::*;

pub(super) fn input_bytes(state: &State, tenant: &str, input: Input<'_>) -> Result<usize> {
    match input {
        Input::Claim(id, request) => {
            let mut bytes = mul(string(id.len())?, 6)?;
            bytes = add(bytes, allocation(size_of::<String>())?)?;
            if let Some(id) = &request.superseded_by {
                bytes = add(bytes, string(id.len())?)?;
            }
            add(
                bytes,
                transition_text(&request.actor, &request.reason, request.new_status)?,
            )
        }
        Input::Batch(request) => {
            let mut bytes = mul(
                allocation(mul(
                    request.items.len(),
                    size_of::<ClaimBatchTransitionItem>(),
                )?)?,
                2,
            )?;
            bytes = add(
                bytes,
                mul(
                    allocation(mul(request.items.len(), size_of::<String>())?)?,
                    2,
                )?,
            )?;
            for item in &request.items {
                bytes = add(bytes, mul(string(item.claim_id.len())?, 3)?)?;
            }
            bytes = add(
                bytes,
                json_scratch(&(tenant, &request.items, request.new_status))?,
            )?;
            add(
                bytes,
                transition_text(&request.actor, &request.reason, request.new_status)?,
            )
        }
        Input::Open(request) => {
            let id = contradiction::format::relation_id(
                tenant,
                &request.claims[0].claim_id,
                &request.claims[1].claim_id,
            );
            let mut bytes = endpoints(state, tenant, &request.claims)?;
            bytes = add(bytes, allocation(size_of::<ContradictionRelation>())?)?;
            bytes = add(bytes, links(&request.evidence_links, true)?)?;
            for text in [&request.actor, &request.reason_code, &request.reason] {
                bytes = add(bytes, mul(string(text.len())?, 2)?)?;
            }
            // apply_durable retains a transient predecessor while validating
            // both reopen and resolution. It can be larger than this request.
            if let Some(previous) = state
                .knowledge
                .contradictions
                .get(&id)
                .filter(|v| v.tenant_id == tenant)
            {
                bytes = add(bytes, relation(previous)?)?;
            }
            Ok(bytes)
        }
        Input::Resolve(id, request) => {
            let mut bytes = endpoints(state, tenant, &request.claims)?;
            if let Some(previous) = state
                .knowledge
                .contradictions
                .get(id)
                .filter(|v| v.tenant_id == tenant)
            {
                // Original builder's new relation and apply's old relation.
                bytes = add(bytes, mul(relation(previous)?, 2)?)?;
            }
            bytes = add(bytes, resolution(&request.resolution)?)?;
            bytes = add(bytes, string(request.resolution.resolver.id.len())?)?;
            add(bytes, string(request.resolution.reason_code.len())?)
        }
        Input::Expiry(cutoff, transitions) => {
            let mut bytes = allocation(mul(
                transitions.len(),
                size_of::<ObservationExpiryTransition>(),
            )?)?;
            bytes = add(
                bytes,
                mul(allocation(mul(transitions.len(), size_of::<String>())?)?, 2)?,
            )?;
            for item in transitions {
                bytes = add(bytes, mul(string(item.observation_id.len())?, 3)?)?;
            }
            // Original builder and envelope use an actual serialization Vec,
            // independently from the record's retained in-memory allocations.
            add(bytes, json_scratch(&(tenant, cutoff, transitions))?)
        }
    }
}

fn transition_text(actor: &str, reason: &str, status: ClaimStatus) -> Result<usize> {
    let status_len = match status {
        ClaimStatus::Proposed => 8,
        ClaimStatus::Verified => 8,
        ClaimStatus::Contested => 9,
        ClaimStatus::Rejected => 8,
        ClaimStatus::Superseded => 10,
        ClaimStatus::Expired => 7,
    };
    let mut lower_len = add(status_len, 1)?;
    for c in reason.chars().flat_map(char::to_lowercase) {
        lower_len = add(lower_len, c.len_utf8())?;
    }
    let mut bytes = add(string(actor.len())?, mul(string(reason.len())?, 2)?)?;
    bytes = add(bytes, string(add(add(status_len, 1)?, reason.len())?)?)?;
    add(bytes, mul(string(lower_len)?, 2)?)
}

fn endpoints(state: &State, tenant: &str, claims: &[ContradictionClaimRef; 2]) -> Result<usize> {
    // Original transitions Vec::new can reserve capacity four for two rows.
    let mut bytes = allocation(mul(4, size_of::<ContradictionClaimTransition>())?)?;
    bytes = add(bytes, allocation(mul(3, size_of::<String>())?)?)?;
    for claim in claims {
        bytes = add(bytes, mul(string(claim.claim_id.len())?, 5)?)?;
        if let Some(source) = state
            .knowledge
            .claims
            .get(&claim.claim_id)
            .filter(|v| v.tenant_id == tenant)
        {
            bytes = add(bytes, string(source.id.len())?)?;
        }
    }
    Ok(bytes)
}

fn links(items: &[ContradictionEvidenceLink], sorting: bool) -> Result<usize> {
    let mut bytes = allocation(mul(items.len(), size_of::<ContradictionEvidenceLink>())?)?;
    if sorting {
        bytes = mul(bytes, 2)?;
    }
    for item in items {
        bytes = add(
            bytes,
            add(
                string(item.claim_id.len())?,
                string(item.evidence_id.len())?,
            )?,
        )?;
    }
    Ok(bytes)
}

fn relation(value: &ContradictionRelation) -> Result<usize> {
    let mut bytes = allocation(size_of::<ContradictionRelation>())?;
    for text in [
        &value.id,
        &value.tenant_id,
        &value.left_claim_id,
        &value.right_claim_id,
        &value.reason_code,
        &value.reason,
    ] {
        bytes = add(bytes, string(text.len())?)?;
    }
    bytes = add(bytes, links(&value.evidence_links, false)?)?;
    if let Some(value) = &value.resolution {
        bytes = add(bytes, resolution(value)?)?;
    }
    Ok(bytes)
}

fn resolution(value: &ContradictionResolution) -> Result<usize> {
    let mut bytes = 0;
    for text in [
        Some(&value.resolver.id),
        value.resolver.version.as_ref(),
        value.dominant_claim_id.as_ref(),
        Some(&value.reason_code),
        Some(&value.reason),
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(bytes, string(text.len())?)?;
    }
    Ok(bytes)
}

fn json_scratch(value: &impl Serialize) -> Result<usize> {
    let mut counter = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut counter, value)?;
    let bytes = usize::try_from(counter.finish().1).map_err(|_| overflow())?;
    allocation(mul(bytes.max(128), 2)?)
}
