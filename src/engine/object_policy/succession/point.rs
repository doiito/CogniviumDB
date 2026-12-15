use super::*;

pub(super) struct Node {
    pub previous: Option<SecurityChainState>,
    pub step: SecurityChainStep,
    pub policy_generation: u64,
    pub neutral: bool,
}
pub(super) fn read(
    source: &mut HistoryReaders<'_, '_>,
    tenant: &str,
    expected: SecurityChainState,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<Node> {
    work.consume_candidates(1).map_err(work_error)?;
    work.ensure_io(MAXIMUM_DURABLE_POINT_BYTES as u64)
        .map_err(work_error)?;
    let owner = memory
        .reserve(crate::security_wire::HEADER_OWNER_BYTES)
        .map_err(crate::wal::map_error)?;
    let mut owner = Some(owner);
    let mut result = None;
    let deadline = work.deadline();
    let links = &mut source.links;
    (source.records)(
        CommitSeq(expected.commit_seq),
        MAXIMUM_DURABLE_POINT_BYTES,
        deadline,
        &mut |bytes| {
            let owner = owner
                .take()
                .ok_or_else(|| rejected("duplicate security point"))?;
            if bytes.len() > MAXIMUM_DURABLE_POINT_BYTES {
                return Err(rejected("security point exceeds its payload bound"));
            }
            work.consume_io(bytes.len() as u64).map_err(work_error)?;
            let fingerprint = *blake3::hash(bytes).as_bytes();
            result = Some(crate::security_wire::visit_security_history(
                bytes,
                owner,
                |record| {
                    if record.tenant_id != tenant
                        || record.commit_seq != expected.commit_seq
                        || !record.supported_format_pair()
                    {
                        return Err(rejected("security point tenant, format or commit differs"));
                    }
                    let neutral = matches!(
                        &record.operation,
                        IntegrationOperation::CreateLabeledResource { .. }
                    );
                    let (previous, policy_generation, policy_digest, preserve_root) = match &record
                        .operation
                    {
                        IntegrationOperation::PublishLinkedObjectPolicy { publication: p } => (
                            Some(wire_state(p.predecessor)),
                            p.policy.generation,
                            policy_digest(&p.policy.digest)?,
                            true,
                        ),
                        IntegrationOperation::BindObjectSecurityAnchor { binding: b } => (
                            Some(wire_state(b.predecessor)),
                            b.policy_generation,
                            b.policy_digest,
                            true,
                        ),
                        IntegrationOperation::UpdateObjectLabels { application: a } => (
                            Some(wire_state(a.predecessor)),
                            a.policy_generation,
                            a.policy_digest,
                            false,
                        ),
                        IntegrationOperation::CreateLabeledResource { application: a, .. } => (
                            Some(wire_state(a.predecessor)),
                            a.policy_generation,
                            a.policy_digest,
                            false,
                        ),
                        IntegrationOperation::PublishObjectPolicy { publication: p } => {
                            let digest = policy_digest(&p.digest)?;
                            let previous = if expected.generation == 1 {
                                if p.expected_generation.is_some() {
                                    return Err(rejected(
                                        "initial policy has an expected generation",
                                    ));
                                }
                                None
                            } else {
                                let reader = links.as_mut().ok_or_else(|| {
                                    maintenance("legacy policy has no authenticated predecessor")
                                })?;
                                work.consume_candidates(1).map_err(work_error)?;
                                work.consume_io(276).map_err(work_error)?;
                                let _owner = memory.reserve(4096).map_err(crate::wal::map_error)?;
                                let link = reader(tenant, expected.generation, deadline)?
                                    .ok_or_else(|| {
                                        maintenance("legacy predecessor index is missing")
                                    })?;
                                if link.current != expected
                                    || link.record_fingerprint != fingerprint
                                    || link.policy_digest != digest
                                {
                                    return Err(rejected(
                                        "legacy index differs from the actual security record",
                                    ));
                                }
                                Some(link.previous.ok_or_else(|| {
                                    rejected("legacy index predecessor is absent")
                                })?)
                            };
                            (previous, p.generation, digest, true)
                        }
                        _ => return Err(rejected("point is not a security transaction")),
                    };
                    if policy_generation == 0
                        || preserve_root
                            && expected.labels_root
                                != previous.map_or(cognivium_authenticated_map::empty_root(), |p| {
                                    p.labels_root
                                })
                    {
                        return Err(rejected("security point policy or label root differs"));
                    }
                    let step = SecurityChainStep {
                        commit_seq: record.commit_seq,
                        policy_digest,
                        labels_root: expected.labels_root,
                        record_fingerprint: fingerprint,
                    };
                    if advance_security_chain(previous, tenant, step).map_err(succession_error)?
                        != expected
                    {
                        return Err(rejected(
                            "security point canonical fingerprint or predecessor differs",
                        ));
                    }
                    Ok(Node {
                        previous,
                        step,
                        policy_generation,
                        neutral,
                    })
                },
            )?);
            Ok(())
        },
    )?;
    work.check_deadline().map_err(work_error)?;
    result.ok_or_else(|| rejected("security point is missing"))
}
fn policy_digest(digest: &Digest) -> Result<[u8; 32]> {
    if !validation::valid_digest(digest) {
        return Err(rejected("security point policy digest is invalid"));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|hash| *hash.as_bytes())
        .map_err(|_| rejected("security point policy digest is invalid"))
}
