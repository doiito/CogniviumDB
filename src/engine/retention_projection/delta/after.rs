//! Compact post-publication authority proof, never an owned durable-record copy.
use super::*;
use crate::engine::retention_runtime::runtime_error;
use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use std::{io::Write, mem::size_of};

#[derive(Debug, Clone, Copy)]
enum Kind {
    Resource,
    Evidence,
    Claim,
}

struct Point {
    kind: Kind,
    tenant: String,
    id: String,
}

pub(in crate::engine) struct AfterProjectionProof {
    seq: u64,
    expected_records: usize,
    digest: [u8; 32],
    points: Vec<Point>,
    // The actual point strings and array leave before their sponsor.
    _memory: MemoryReservation,
}

impl std::fmt::Debug for AfterProjectionProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AfterProjectionProof")
            .field("points", &self.points.len())
            .field("records", &self.expected_records)
            .finish_non_exhaustive()
    }
}

pub(in crate::engine) fn project_expected_with_after_proof(
    record: &DurableRecord,
    before: &dyn AuthorityReadSnapshot,
    maximum: usize,
    read: &mut ProjectionRead<'_, '_>,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<(RetentionDeltaBatch, AfterProjectionProof)> {
    deadline.check().map_err(runtime_error)?;
    // All envelope/operation checks and business projections remain shared with
    // the original expected and verified record paths.
    let (seq, old, new) = project_images(record, before, None, maximum, read)?;
    let mut count = 0usize;
    let mut bytes = size_of::<AfterProjectionProof>() + 128;
    visit_points(record, |_, tenant, id| {
        deadline.check().map_err(runtime_error)?;
        count = add(count, 1)?;
        bytes = add(bytes, size_of::<Point>())?;
        bytes = add(bytes, add(tenant.len(), id.len())?)?;
        bytes = add(bytes, size_of::<[usize; 8]>())?;
        Ok(())
    })?;
    let retained = memory.reserve(bytes).map_err(runtime_error)?;
    let mut points = Vec::new();
    points
        .try_reserve_exact(count)
        .map_err(|_| allocation_error())?;
    if points.capacity() != count {
        return Err(allocation_error());
    }
    visit_points(record, |kind, tenant, id| {
        deadline.check().map_err(runtime_error)?;
        points.push(Point {
            kind,
            tenant: tenant.to_owned(),
            id: id.to_owned(),
        });
        Ok(())
    })?;
    // Reuse the caller's original projection workspace. Move records into one
    // canonical map, hash borrowed values and move them back before diff; no
    // payload clone or additional maximum-sized workspace is required.
    let expected_records = new.len();
    let (digest, new) = image_digest_and_restore(seq, new)?;
    deadline.check().map_err(runtime_error)?;
    let batch = RetentionDeltaBatch {
        expected_previous: CommitSeq(seq - 1),
        commit_seq: CommitSeq(seq),
        mutations: diff(old, new, maximum)?,
    };
    Ok((
        batch,
        AfterProjectionProof {
            seq,
            expected_records,
            digest,
            points,
            _memory: retained,
        },
    ))
}

impl AfterProjectionProof {
    #[cfg(test)]
    pub(in crate::engine) fn retained_bytes(&self) -> usize {
        self._memory.bytes()
    }

    /// The caller supplies the same prepaid transaction ledger and actual
    /// published authority snapshot. This proves projection equality only;
    /// Runtime instance, record, source/head and publication ownership are
    /// separately required by the enclosing commit protocol.
    pub(in crate::engine) fn verify(
        &self,
        after: &dyn AuthorityReadSnapshot,
        maximum: usize,
        read: &mut ProjectionRead<'_, '_>,
    ) -> Result<()> {
        let mut actual = Vec::new();
        // Resources can have two unchanged projected records even if a caller
        // permits only one *changed* delta mutation. Preserve that distinction.
        let record_bound = maximum.max(self.expected_records);
        for point in &self.points {
            let rows = match point.kind {
                Kind::Resource => read
                    .resource(after, &point.tenant, &point.id, self.seq)?
                    .ok_or(Error::NotFound)?,
                Kind::Claim => read.claim(after, &point.tenant, &point.id, self.seq, maximum)?,
                Kind::Evidence => {
                    let mut rows = Vec::new();
                    read.point
                        .require(after, &point.tenant, &point.id, &mut |evidence| {
                            if let Some(record) =
                                project_evidence(self.seq, evidence).map_err(projection_error)?
                            {
                                rows.push(record);
                            }
                            Ok(true)
                        })?;
                    rows
                }
            };
            append_bounded(&mut actual, rows, record_bound)?;
        }
        if actual.len() != self.expected_records || image_digest(self.seq, actual)? != self.digest {
            return Err(corrupt_message(
                "retention prepared after projection differs from published authority",
            ));
        }
        Ok(())
    }
}

fn image_digest(seq: u64, records: Vec<RetentionRecord>) -> Result<[u8; 32]> {
    let image = canonical_map(records)?;
    digest_image(seq, &image)
}

fn image_digest_and_restore(
    seq: u64,
    records: Vec<RetentionRecord>,
) -> Result<([u8; 32], Vec<RetentionRecord>)> {
    let image = canonical_map(records)?;
    let digest = digest_image(seq, &image)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(image.len())
        .map_err(|_| allocation_error())?;
    if records.capacity() != image.len() {
        return Err(allocation_error());
    }
    records.extend(image.into_values());
    Ok((digest, records))
}

fn digest_image(seq: u64, image: &BTreeMap<CanonicalKey, RetentionRecord>) -> Result<[u8; 32]> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    writer.write_all(b"cognivium-retention-after-projection-v1\0")?;
    writer.write_all(&seq.to_be_bytes())?;
    writer.write_all(&(image.len() as u64).to_be_bytes())?;
    for ((table, key), record) in image {
        // A sequence of independently delimited canonical tuples. No aggregate
        // serialization buffer or clone of unrelated durable payloads.
        serde_json::to_writer(
            &mut writer,
            &(table, key, record.encode_value().map_err(projection_error)?),
        )?;
    }
    Ok(writer.finish().0)
}

fn visit_points(
    record: &DurableRecord,
    mut visit: impl FnMut(Kind, &str, &str) -> Result<()>,
) -> Result<()> {
    for record in record.knowledge_entries() {
        if let Some(evidence) = &record.evidence {
            visit(Kind::Evidence, &evidence.tenant_id, &evidence.id)?;
        }
        if let Some(claim) = &record.claim {
            visit(Kind::Claim, &claim.tenant_id, &claim.id)?;
        }
    }
    match record {
        DurableRecord::Knowledge(_) => (),
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ApplyContradiction {
                claim_transitions, ..
            } => {
                for transition in claim_transitions {
                    visit(Kind::Claim, &record.tenant_id, &transition.claim_id)?;
                }
            }
            ManagementOperation::ClaimTransition { claim_id, .. } => {
                visit(Kind::Claim, &record.tenant_id, claim_id)?
            }
            ManagementOperation::ClaimBatchTransition { transitions, .. } => {
                for transition in transitions {
                    visit(Kind::Claim, &record.tenant_id, &transition.claim_id)?;
                }
            }
            _ => {}
        },
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::IngestObservationBatch { publication } => {
                for object in publication.writes() {
                    visit(Kind::Resource, &object.tenant_id, &object.id)?;
                }
            }
            IntegrationOperation::CreateLabeledResource { object, .. }
            | IntegrationOperation::UpsertResource { object }
            | IntegrationOperation::DeleteResource { object }
            | IntegrationOperation::WriteAuthorizedResource { object, .. } => {
                visit(Kind::Resource, &object.tenant_id, &object.id)?
            }
            IntegrationOperation::ApplyArtifactRetention { application } => {
                for object in std::iter::once(&application.artifact).chain(&application.chunks) {
                    visit(Kind::Resource, &object.tenant_id, &object.id)?;
                }
                for dependency in &application.claims {
                    visit(
                        Kind::Claim,
                        &dependency.claim.tenant_id,
                        &dependency.claim.id,
                    )?;
                }
            }
            _ => {}
        },
    }
    Ok(())
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(allocation_error)
}
fn allocation_error() -> Error {
    Error::Backpressure {
        code: "RETENTION_AFTER_PROOF_MEMORY".into(),
        message: "retention after proof exceeds its original memory admission".into(),
    }
}

#[cfg(test)]
mod tests;
