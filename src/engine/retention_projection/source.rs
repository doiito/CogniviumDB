use std::fmt;
use std::sync::Arc;

use cognivium_common::{Deadline, Result as CommonResult, SharedResourceBudget, StableError};
use cognivium_retention_api::source::{RetentionExternalRecordSink, RetentionExternalRecordSource};
use cognivium_retention_api::{
    ChunkValue, ClaimValue, EvidenceValue, RetentionKey, RetentionRecord, RetentionTable,
    ScheduleValue,
};
use cognivium_storage_api::TypeScanOptions;

use crate::engine::authority::AuthorityReadSnapshot;
use crate::model::{Claim, ClaimStatus, Evidence, ResourceObject, ResourcePayload};

pub(super) struct AuthorityRetentionRecordSource {
    authority: Arc<dyn AuthorityReadSnapshot>,
    table: RetentionTable,
    snapshot: u64,
    work: SharedResourceBudget,
}

/// Schedule and Chunk are disjoint projections of Resource payload kinds.
/// False means the downstream sink stopped the complete generation traversal.
pub(super) fn scan_resources_fused(
    authority: &dyn AuthorityReadSnapshot,
    snapshot: u64,
    deadline: Deadline,
    work: &SharedResourceBudget,
    sink: &mut RetentionExternalRecordSink<'_>,
) -> CommonResult<bool> {
    deadline.check()?;
    let options = scan_options(deadline, work)?;
    let mut downstream = None;
    let mut continuing = true;
    let result = authority.visit_current_resources_with_budget(&options, &mut |resource| {
        let projected = (|| {
            deadline.check()?;
            let table = if matches!(&resource.payload, ResourcePayload::Chunk { .. }) {
                RetentionTable::Chunk
            } else {
                RetentionTable::Schedule
            };
            let record = project_resource(table, snapshot, resource)?;
            continuing = emit(record, sink)?;
            Ok(continuing)
        })();
        bridge(projected, &mut downstream)
    });
    finish_bridge(result, downstream)?;
    deadline.check()?;
    Ok(continuing)
}

impl AuthorityRetentionRecordSource {
    pub(super) fn new(
        authority: Arc<dyn AuthorityReadSnapshot>,
        table: RetentionTable,
        snapshot: u64,
        work: SharedResourceBudget,
    ) -> Self {
        Self {
            authority,
            table,
            snapshot,
            work,
        }
    }

    fn scan_resources(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> CommonResult<()> {
        let mut downstream = None;
        let options = scan_options(deadline, &self.work)?;
        let result =
            self.authority
                .visit_current_resources_with_budget(&options, &mut |resource| {
                    let projected = project_resource(self.table, self.snapshot, resource)
                        .and_then(|record| emit(record, sink));
                    bridge(projected, &mut downstream)
                });
        finish_bridge(result, downstream)
    }

    fn scan_evidence(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> CommonResult<()> {
        let mut downstream = None;
        let options = scan_options(deadline, &self.work)?;
        let result = self
            .authority
            .visit_current_evidence_with_budget(&options, &mut |evidence| {
                let projected =
                    project_evidence(self.snapshot, evidence).and_then(|record| emit(record, sink));
                bridge(projected, &mut downstream)
            });
        finish_bridge(result, downstream)
    }

    fn scan_claims(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> CommonResult<()> {
        let mut downstream = None;
        let options = scan_options(deadline, &self.work)?;
        let result = self
            .authority
            .visit_current_claims_with_budget(&options, &mut |claim| {
                bridge(project_claim(self.snapshot, claim, sink), &mut downstream)
            });
        finish_bridge(result, downstream)
    }
}

fn scan_options(deadline: Deadline, work: &SharedResourceBudget) -> CommonResult<TypeScanOptions> {
    let deadline = deadline.min(work.snapshot()?.deadline);
    deadline.check()?;
    Ok(TypeScanOptions {
        deadline,
        work: work.clone(),
    })
}

impl fmt::Debug for AuthorityRetentionRecordSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AuthorityRetentionRecordSource")
            .field("table", &self.table)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl RetentionExternalRecordSource for AuthorityRetentionRecordSource {
    fn scan(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> CommonResult<()> {
        deadline.check()?;
        match self.table {
            RetentionTable::Schedule | RetentionTable::Chunk => self.scan_resources(deadline, sink),
            RetentionTable::Evidence => self.scan_evidence(deadline, sink),
            RetentionTable::Claim => self.scan_claims(deadline, sink),
        }
    }
}

pub(super) fn project_resource(
    table: RetentionTable,
    snapshot: u64,
    resource: &ResourceObject,
) -> CommonResult<Option<RetentionRecord>> {
    validate_current(
        snapshot,
        resource.system_from,
        resource.system_to,
        "resource",
    )?;
    resource.payload.validate_persisted()?;
    if resource.deleted {
        return Ok(None);
    }
    match (table, &resource.payload) {
        (
            RetentionTable::Schedule,
            ResourcePayload::Artifact {
                retention_class,
                retention_until,
                legal_hold,
                ..
            },
        ) => match (retention_class, retention_until) {
            (Some(retention_class), Some(retention_until)) => Ok(Some(RetentionRecord::Schedule {
                key: RetentionKey::Schedule {
                    tenant: resource.tenant_id.clone(),
                    retention_until: *retention_until,
                    artifact_id: resource.id.clone(),
                },
                value: ScheduleValue {
                    artifact_version: resource.version,
                    artifact_system_from: resource.system_from,
                    retention_class: retention_class.clone(),
                    legal_hold: *legal_hold,
                },
            })),
            (None, None) | (Some(_), None) => Ok(None),
            (None, Some(_)) => Err(contract(
                "artifact retention deadline has no retention class",
            )),
        },
        (RetentionTable::Chunk, ResourcePayload::Chunk { artifact_id, .. }) => {
            Ok(Some(RetentionRecord::Chunk {
                key: RetentionKey::Chunk {
                    tenant: resource.tenant_id.clone(),
                    artifact_id: artifact_id.clone(),
                    chunk_id: resource.id.clone(),
                },
                value: ChunkValue {
                    chunk_version: resource.version,
                    chunk_system_from: resource.system_from,
                },
            }))
        }
        (RetentionTable::Schedule | RetentionTable::Chunk, _) => Ok(None),
        _ => Err(contract(
            "resource projection received a non-resource table",
        )),
    }
}

pub(super) fn project_evidence(
    snapshot: u64,
    evidence: &Evidence,
) -> CommonResult<Option<RetentionRecord>> {
    validate_current(snapshot, evidence.commit_seq, None, "evidence")?;
    let Some(binding) = &evidence.artifact_ref else {
        return Ok(None);
    };
    Ok(Some(RetentionRecord::Evidence {
        key: RetentionKey::Evidence {
            tenant: evidence.tenant_id.clone(),
            artifact_id: binding.artifact_id.clone(),
            evidence_id: evidence.id.clone(),
        },
        value: EvidenceValue {
            artifact_version: binding.artifact_version,
            artifact_system_from: binding.artifact_system_from,
            evidence_system_from: evidence.commit_seq,
        },
    }))
}

pub(super) fn project_claim(
    snapshot: u64,
    claim: &Claim,
    sink: &mut RetentionExternalRecordSink<'_>,
) -> CommonResult<bool> {
    validate_current(snapshot, claim.system_from, claim.system_to, "claim")?;
    let eligible_for_expiry =
        matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested);
    for evidence_id in &claim.evidence_ids {
        if !sink(RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: claim.tenant_id.clone(),
                evidence_id: evidence_id.clone(),
                claim_id: claim.id.clone(),
            },
            value: ClaimValue {
                claim_system_from: claim.system_from,
                eligible_for_expiry,
            },
        })? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn validate_current(
    snapshot: u64,
    system_from: u64,
    system_to: Option<u64>,
    domain: &'static str,
) -> CommonResult<()> {
    if snapshot == 0
        || system_from == 0
        || system_from > snapshot
        || system_to.is_some_and(|end| end <= system_from || snapshot >= end)
    {
        return Err(contract(format!(
            "current {domain} authority interval is invalid"
        )));
    }
    Ok(())
}

fn emit(
    record: Option<RetentionRecord>,
    sink: &mut RetentionExternalRecordSink<'_>,
) -> CommonResult<bool> {
    record.map_or(Ok(true), sink)
}

fn bridge(result: CommonResult<bool>, downstream: &mut Option<StableError>) -> crate::Result<bool> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => {
            *downstream = Some(error);
            Ok(false)
        }
    }
}

fn finish_bridge(
    authority: crate::Result<()>,
    downstream: Option<StableError>,
) -> CommonResult<()> {
    if let Some(error) = downstream {
        Err(error)
    } else {
        authority.map_err(authority_error)
    }
}

pub(super) fn authority_error(error: crate::Error) -> StableError {
    match error {
        crate::Error::DeadlineExceeded => {
            StableError::new("DEADLINE_EXCEEDED", "request deadline exceeded")
        }
        crate::Error::Backpressure { code, message } => StableError::new(code, message),
        crate::Error::Corruption { offset, reason } => StableError::new(
            "RETENTION_AUTHORITY_CORRUPTION",
            format!("authority corruption at byte {offset}: {reason}"),
        ),
        other => StableError::new("RETENTION_AUTHORITY_SOURCE", other.to_string()),
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("RETENTION_AUTHORITY_CONTRACT", message)
}
