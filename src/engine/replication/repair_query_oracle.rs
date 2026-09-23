use std::io::{self, Write};

use cognivium_common::stream_io::DigestWriter;
use cognivium_types::CandidateSet;
use serde::Serialize;

use super::super::authority::AuthorityRepository;
use super::*;

/// Explicit limits for the fixed version-one repair oracle. These limits are
/// additional to the caller's prepaid memory and observed device I/O scope.
#[derive(Debug, Clone, Copy)]
pub struct RepairQueryOracleLimits {
    pub maximum_index_candidates: usize,
    pub maximum_index_io_bytes: u64,
    pub maximum_witness_bytes: u64,
}

impl RepairQueryOracleLimits {
    pub(super) fn validate(self) -> Result<()> {
        if self.maximum_index_candidates == 0
            || self.maximum_index_io_bytes == 0
            || self.maximum_witness_bytes == 0
        {
            return Err(Error::InvalidInput(
                "repair query oracle limits must be nonzero".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RepairQueryWitness {
    pub tenant_id: String,
    pub id: String,
    pub content_digest: Digest,
    pub serialized_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RepairQueryOracleProof {
    pub version: u16,
    pub head: u64,
    pub resource: Option<RepairQueryWitness>,
    pub claim: Option<RepairQueryWitness>,
    pub resource_index_descriptor: Digest,
    pub resource_index_watermark: cognivium_index_api::IndexWatermark,
    pub resource_index_candidate_count: usize,
    pub digest: Digest,
}

struct BoundedDigestWriter {
    inner: DigestWriter,
    maximum: u64,
    used: u64,
}

impl Write for BoundedDigestWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .used
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("repair witness length overflow"))?;
        if next > self.maximum {
            return Err(io::Error::other("repair witness byte limit exceeded"));
        }
        let written = self.inner.write(bytes)?;
        self.used += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn witness_digest<T: Serialize>(object: &T, maximum: u64) -> Result<(Digest, u64)> {
    let mut sink = BoundedDigestWriter {
        inner: DigestWriter::default(),
        maximum,
        used: 0,
    };
    serde_json::to_writer(&mut sink, object)
        .map_err(|error| Error::InvalidInput(format!("repair witness serialization: {error}")))?;
    let (digest, bytes) = sink.inner.finish();
    Ok((Digest::from_blake3_bytes(digest), bytes))
}

fn checked_witness<T: Serialize>(
    tenant: &str,
    id: &str,
    resident_digest: (Digest, u64),
    authoritative: &T,
    maximum: u64,
) -> Result<RepairQueryWitness> {
    let (content_digest, serialized_bytes) = resident_digest;
    let (authority_digest, authority_bytes) = witness_digest(authoritative, maximum)?;
    if content_digest != authority_digest || serialized_bytes != authority_bytes {
        return Err(corrupt_message(
            "repair query oracle resident and authority witness differ",
        ));
    }
    Ok(RepairQueryWitness {
        tenant_id: tenant.into(),
        id: id.into(),
        content_digest,
        serialized_bytes,
    })
}

fn reject_nonempty_resource_domain(
    authority: &dyn super::super::authority::AuthorityReadSnapshot,
    deadline: Deadline,
) -> Result<()> {
    authority.visit_current_resources(deadline, &mut |resource| {
        if !resource.deleted && resource.system_to.is_none() {
            return Err(corrupt_message(
                "repair query oracle resident resource domain is empty but authority is not",
            ));
        }
        Ok(true)
    })
}

fn reject_nonempty_claim_domain(
    authority: &dyn super::super::authority::AuthorityReadSnapshot,
    deadline: Deadline,
) -> Result<()> {
    authority.visit_current_claims(deadline, &mut |claim| {
        if claim.system_to.is_none() {
            return Err(corrupt_message(
                "repair query oracle resident claim domain is empty but authority is not",
            ));
        }
        Ok(true)
    })
}

fn verify_candidates(
    candidates: &CandidateSet,
    head: u64,
    selected: Option<&RepairQueryWitness>,
    maximum: usize,
) -> Result<()> {
    candidates.validate().map_err(index_error)?;
    if candidates.domain != Domain::Resource
        || candidates.snapshot.0 != head
        || candidates.ids.len() > maximum
        || candidates.scores.len() > maximum
    {
        return Err(corrupt_message(
            "repair query oracle index candidate envelope is invalid",
        ));
    }
    match selected {
        Some(witness) => {
            let id = ResourceId::parse(witness.id.clone()).map_err(index_error)?;
            if candidates.ids.len() != 1 || !candidates.ids.contains(&id) {
                return Err(corrupt_message(
                    "repair query oracle index omitted or added a resource candidate",
                ));
            }
        }
        None if !candidates.ids.is_empty() => {
            return Err(corrupt_message(
                "repair query oracle empty resource domain returned candidates",
            ));
        }
        None => {}
    }
    Ok(())
}

pub(super) fn verify_repair_query_oracle(
    database: &Database,
    limits: RepairQueryOracleLimits,
    deadline: Deadline,
) -> Result<RepairQueryOracleProof> {
    limits.validate()?;
    deadline.check().map_err(replication_error)?;
    let state = database.state.read().map_err(lock_error)?;
    let head = state.commit_seq;
    let resource = state
        .resource
        .resources
        .values()
        .filter(|resource| !resource.deleted && resource.system_to.is_none())
        .min_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)))
        .map(|resource| {
            (
                resource.tenant_id.clone(),
                resource.id.clone(),
                witness_digest(resource, limits.maximum_witness_bytes),
            )
        });
    let claim = state
        .knowledge
        .claims
        .values()
        .filter(|claim| claim.system_to.is_none())
        .min_by(|left, right| (&left.tenant_id, &left.id).cmp(&(&right.tenant_id, &right.id)))
        .map(|claim| {
            (
                claim.tenant_id.clone(),
                claim.id.clone(),
                witness_digest(claim, limits.maximum_witness_bytes),
            )
        });
    drop(state);
    let authority = AuthorityRepository::capture_authority(&database.storage, head, head)?;
    let resource = match resource {
        Some((tenant, id, resident_digest)) => {
            deadline.check().map_err(replication_error)?;
            let authority_object = authority.resource(&tenant, &id)?;
            let witness = checked_witness(
                &tenant,
                &id,
                resident_digest?,
                &authority_object,
                limits.maximum_witness_bytes,
            )?;
            Some(witness)
        }
        None => {
            reject_nonempty_resource_domain(authority.as_ref(), deadline)?;
            None
        }
    };
    let claim = match claim {
        Some((tenant, id, resident_digest)) => {
            deadline.check().map_err(replication_error)?;
            let authority_object = authority.claim(&tenant, &id)?;
            let witness = checked_witness(
                &tenant,
                &id,
                resident_digest?,
                &authority_object,
                limits.maximum_witness_bytes,
            )?;
            Some(witness)
        }
        None => {
            reject_nonempty_claim_domain(authority.as_ref(), deadline)?;
            None
        }
    };
    deadline.check().map_err(replication_error)?;
    let index = database.resource_index.read().map_err(lock_error)?.clone();
    let descriptor = index.descriptor();
    let watermark = index.watermark();
    if descriptor.domain != Domain::Resource
        || !descriptor
            .capabilities
            .queries
            .contains(&QueryCapability::Exact)
        || watermark.delta_seq.0 < head
    {
        return Err(corrupt_message(
            "repair query oracle resource index cannot prove Exact(id) at head",
        ));
    }
    let resource_index_descriptor = descriptor_digest(descriptor).map_err(index_error)?;
    let tenant = resource
        .as_ref()
        .map_or("repair-oracle-empty-tenant", |witness| &witness.tenant_id);
    let id = resource
        .as_ref()
        .map_or("repair-oracle-empty-id", |witness| &witness.id);
    let query = IndexQuery::Exact {
        tenant: TenantId::parse(tenant).map_err(index_error)?,
        field: "id".into(),
        value: id.into(),
        snapshot: CommitSeq(head),
    };
    let mut budget = ResourceBudget::new(
        limits.maximum_index_candidates,
        limits.maximum_index_io_bytes,
        deadline,
    );
    let candidates = index.search(&query, &mut budget).map_err(index_error)?;
    deadline.check().map_err(replication_error)?;
    verify_candidates(
        &candidates,
        head,
        resource.as_ref(),
        limits.maximum_index_candidates,
    )?;
    let mut proof = RepairQueryOracleProof {
        version: 1,
        head,
        resource,
        claim,
        resource_index_descriptor,
        resource_index_watermark: watermark,
        resource_index_candidate_count: candidates.ids.len(),
        digest: Digest::blake3(b"unsealed"),
    };
    let encoded = serde_json::to_vec(&(
        "cognivium.repair.query-oracle.v1",
        proof.version,
        proof.head,
        &proof.resource,
        &proof.claim,
        &proof.resource_index_descriptor,
        proof.resource_index_watermark,
        proof.resource_index_candidate_count,
    ))
    .map_err(|error| Error::InvalidInput(format!("repair oracle digest: {error}")))?;
    proof.digest = Digest::blake3(&encoded);
    Ok(proof)
}

#[cfg(test)]
mod tests {
    use cognivium_types::{FilterProvenance, IdSet};

    use super::*;

    fn witness() -> RepairQueryWitness {
        RepairQueryWitness {
            tenant_id: "tenant".into(),
            id: "expected".into(),
            content_digest: Digest::blake3(b"value"),
            serialized_bytes: 5,
        }
    }

    fn candidates(ids: &[&str]) -> CandidateSet {
        let mut set = IdSet::default();
        for id in ids {
            set.insert(ResourceId::parse(*id).unwrap());
        }
        CandidateSet {
            domain: Domain::Resource,
            snapshot: CommitSeq(7),
            ids: set,
            scores: Vec::new(),
            filter_provenance: FilterProvenance::default(),
            authoritative_acl_checked: false,
        }
    }

    #[test]
    fn candidate_oracle_rejects_missing_extra_and_wrong_snapshot() {
        let selected = witness();
        assert!(verify_candidates(&candidates(&["expected"]), 7, Some(&selected), 2).is_ok());
        assert!(verify_candidates(&candidates(&[]), 7, Some(&selected), 2).is_err());
        assert!(verify_candidates(&candidates(&["other"]), 7, Some(&selected), 2).is_err());
        assert!(
            verify_candidates(&candidates(&["expected", "other"]), 7, Some(&selected), 2).is_err()
        );
        assert!(verify_candidates(&candidates(&["expected"]), 8, Some(&selected), 2).is_err());
        assert!(verify_candidates(&candidates(&["other"]), 7, None, 2).is_err());
        assert!(verify_candidates(&candidates(&[]), 7, None, 2).is_ok());
    }

    #[test]
    fn witness_serialization_is_stream_bounded() {
        let object = witness();
        let (_, bytes) = witness_digest(&object, 1024).unwrap();
        assert!(bytes > 1);
        assert!(witness_digest(&object, bytes - 1).is_err());
        assert!(witness_digest(&object, bytes).is_ok());
    }
}
