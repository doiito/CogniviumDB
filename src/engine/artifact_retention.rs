use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_retention_api::{
    ArtifactRetentionCandidate, RetentionDependency, RetentionDependencyLimits,
    validate_dependency_stream, validate_due_page,
};
use cognivium_types::{CommitSeq, TenantId};

use super::*;

const INTERNAL_RETENTION_IDEMPOTENCY_PREFIX: &str = "__cognivium_internal/artifact_retention/v1/";

#[cfg(test)]
mod points_tests;

enum CandidateOutcome {
    Reaped {
        response: ManagedWriteResponse,
        chunks: usize,
        claims: usize,
        deletion_id: String,
    },
    Concurrent,
    LegalHold,
    DependencyLimit,
}

impl Database {
    pub fn reap_retained_artifacts(
        &self,
        tenant: &str,
        request: &ArtifactRetentionReapRequest,
    ) -> Result<ArtifactRetentionReapResponse> {
        increment(&self.metrics.artifact_retention_runs, 1);
        let result = self.reap_retained_artifacts_inner(tenant, request);
        match &result {
            Ok(response) => {
                increment(
                    &self.metrics.artifact_retention_candidates,
                    response.scanned as u64,
                );
                increment(
                    &self.metrics.artifact_retention_reaped,
                    response.reaped as u64,
                );
                increment(
                    &self.metrics.artifact_retention_concurrent_skips,
                    response.concurrent_skips as u64,
                );
                increment(
                    &self.metrics.artifact_retention_legal_hold_skips,
                    response.legal_hold_skips as u64,
                );
                increment(
                    &self.metrics.artifact_retention_dependency_limit_skips,
                    response.dependency_limit_skips as u64,
                );
                increment(
                    &self.metrics.artifact_retention_expired_claims,
                    response.expired_claims as u64,
                );
                increment(
                    &self.metrics.artifact_retention_deleted_chunks,
                    response.deleted_chunks as u64,
                );
                if response.deadline_exhausted {
                    increment(&self.metrics.artifact_retention_deadline_exhausted, 1);
                }
                self.metrics
                    .artifact_retention_last_cutoff
                    .store(response.cutoff, Ordering::Relaxed);
                if let Some(seq) = response.last_commit_seq {
                    self.metrics
                        .artifact_retention_last_commit_seq
                        .store(seq, Ordering::Relaxed);
                }
            }
            Err(_) => increment(&self.metrics.artifact_retention_failures, 1),
        }
        result
    }

    fn reap_retained_artifacts_inner(
        &self,
        tenant: &str,
        request: &ArtifactRetentionReapRequest,
    ) -> Result<ArtifactRetentionReapResponse> {
        let now = now_millis();
        request.validate(now).map_err(resource_error)?;
        validate_integration_identity(tenant, "artifact-retention-request")?;
        let started = Instant::now();
        let timeout = Duration::from_millis(request.deadline_ms);
        let tenant_id = TenantId::parse(tenant).map_err(retention_error)?;

        let candidates = {
            let _commit_guard = self.lock_commit()?;
            let state = self.state.read().map_err(lock_error)?;
            let head = CommitSeq(state.commit_seq);
            let provider = self.retention_runtime.active_provider_at(head)?;
            drop(state);
            let mut budget = ResourceBudget::new(
                request.max_artifacts,
                self.config.retention_runtime.worker_io_budget_bytes,
                Deadline::after(timeout),
            );
            let candidates = provider
                .due_artifacts(
                    &tenant_id,
                    request.cutoff,
                    request.after.as_ref(),
                    request.max_artifacts,
                    &mut budget,
                )
                .map_err(retention_error)?;
            validate_due_page(
                &tenant_id,
                request.cutoff,
                request.after.as_ref(),
                request.max_artifacts,
                &candidates,
            )
            .map_err(retention_error)?;
            candidates
        };

        let page_may_continue = candidates.len() == request.max_artifacts;
        let mut scanned = 0_usize;
        let mut reaped = 0_usize;
        let mut concurrent_skips = 0_usize;
        let mut legal_hold_skips = 0_usize;
        let mut dependency_limit_skips = 0_usize;
        let mut expired_claims = 0_usize;
        let mut deleted_chunks = 0_usize;
        let mut deletion_ids = Vec::new();
        deletion_ids
            .try_reserve_exact(candidates.len())
            .map_err(|_| Error::Backpressure {
                code: "RETENTION_WORKER_MEMORY".into(),
                message: "retention deletion ID allocation failed".into(),
            })?;
        let mut last_commit_seq = None;
        let mut last_processed = None;
        let mut deadline_exhausted = false;

        for candidate in &candidates {
            if started.elapsed() >= timeout {
                deadline_exhausted = true;
                break;
            }
            scanned = scanned.saturating_add(1);
            match self.reap_retained_artifact_candidate(
                tenant,
                request,
                candidate,
                timeout.saturating_sub(started.elapsed()),
            )? {
                CandidateOutcome::Reaped {
                    response,
                    chunks,
                    claims,
                    deletion_id,
                } => {
                    reaped = reaped.saturating_add(1);
                    deleted_chunks = deleted_chunks.saturating_add(chunks);
                    expired_claims = expired_claims.saturating_add(claims);
                    deletion_ids.push(deletion_id);
                    last_commit_seq = Some(response.commit_seq);
                }
                CandidateOutcome::Concurrent => {
                    concurrent_skips = concurrent_skips.saturating_add(1);
                }
                CandidateOutcome::LegalHold => {
                    legal_hold_skips = legal_hold_skips.saturating_add(1);
                }
                CandidateOutcome::DependencyLimit => {
                    dependency_limit_skips = dependency_limit_skips.saturating_add(1);
                }
            }
            last_processed = Some(candidate.cursor());
        }

        let next_after = if deadline_exhausted {
            last_processed.or_else(|| request.after.clone())
        } else if page_may_continue {
            candidates.last().map(ArtifactRetentionCandidate::cursor)
        } else {
            None
        };
        Ok(ArtifactRetentionReapResponse {
            cutoff: request.cutoff,
            scanned,
            reaped,
            concurrent_skips,
            legal_hold_skips,
            dependency_limit_skips,
            expired_claims,
            deleted_chunks,
            deletion_ids,
            last_commit_seq,
            next_after,
            deadline_exhausted,
        })
    }

    fn reap_retained_artifact_candidate(
        &self,
        tenant: &str,
        request: &ArtifactRetentionReapRequest,
        candidate: &ArtifactRetentionCandidate,
        remaining: Duration,
    ) -> Result<CandidateOutcome> {
        let operation_deadline = Deadline::after(remaining);
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        let head = CommitSeq(state.commit_seq);
        let provider = self.retention_runtime.active_provider_at(head)?;
        drop(state);
        if provider.watermark().delta_seq != head {
            return Err(Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_SEQUENCE".into(),
                message: "retention provider changed while selecting a candidate".into(),
            });
        }

        let authority =
            authority::AuthorityRepository::capture_authority(&self.storage, head.0, head.0)?;
        let current = match authority.resource_version(tenant, candidate.artifact_id.as_str()) {
            Ok(current) => current,
            Err(Error::NotFound) => return Ok(CandidateOutcome::Concurrent),
            Err(error) => return Err(error),
        };
        if artifact_has_legal_hold(&current) {
            return Ok(CandidateOutcome::LegalHold);
        }
        if !candidate_matches(&current, candidate, request.cutoff) {
            return Ok(CandidateOutcome::Concurrent);
        }

        let _memory = self
            .resource_governor
            .retained_memory()
            .reserve(
                self.config
                    .retention_runtime
                    .worker_operation_memory_hard_bytes,
            )
            .map_err(retention_error)?;
        let memory = _memory.into_prepaid_budget();
        let dependency_bytes = request
            .max_dependencies_per_artifact
            .checked_mul(
                std::mem::size_of::<RetentionDependency>()
                    + 3 * cognivium_retention_api::canonical::MAX_STRING_BYTES,
            )
            .and_then(|n| {
                n.checked_add(
                    retention_projection::delta::projection_scratch_bytes(
                        self.config
                            .retention_runtime
                            .maximum_delta_mutations_per_commit,
                    )
                    .ok()?,
                )
            })
            .ok_or_else(|| Error::InvalidInput("retention worker workspace overflows".into()))?;
        let _workspace_owner =
            memory
                .reserve(dependency_bytes)
                .map_err(|_| Error::Backpressure {
                    code: "RETENTION_WORKER_MEMORY".into(),
                    message: "retention workspace exceeds its original operation allowance".into(),
                })?;
        let mut dependencies = Vec::new();
        dependencies
            .try_reserve_exact(request.max_dependencies_per_artifact)
            .map_err(|_| Error::Backpressure {
                code: "RETENTION_WORKER_MEMORY".into(),
                message: "retention dependency allocation failed".into(),
            })?;
        let mut budget = ResourceBudget::new(
            request.max_dependencies_per_artifact,
            self.config.retention_runtime.worker_io_budget_bytes,
            operation_deadline,
        );
        let summary = match provider.dependencies(
            &candidate.tenant,
            &candidate.artifact_id,
            head,
            RetentionDependencyLimits {
                max_dependencies: request.max_dependencies_per_artifact,
            },
            &mut budget,
            &mut |dependency| {
                dependencies.push(dependency);
                Ok(())
            },
        ) {
            Ok(summary) => summary,
            Err(error) if error.code == "RETENTION_DEPENDENCY_LIMIT" => {
                return Ok(CandidateOutcome::DependencyLimit);
            }
            Err(error) => return Err(retention_error(error)),
        };
        let validated = validate_dependency_stream(
            RetentionDependencyLimits {
                max_dependencies: request.max_dependencies_per_artifact,
            },
            &dependencies,
        )
        .map_err(retention_error)?;
        if summary != validated || summary.total().map_err(retention_error)? != dependencies.len() {
            return Err(Error::Corruption {
                offset: 0,
                reason: "retention dependency summary disagrees with emitted stream".into(),
            });
        }

        let application = match self.plan_retention_application(
            tenant,
            request.cutoff,
            head,
            candidate,
            &dependencies,
            authority.as_ref(),
            &memory,
            &mut budget,
        )? {
            Some(application) => application,
            None => return Ok(CandidateOutcome::Concurrent),
        };
        let projected_mutations = retention_projection_entries(&application)?;
        if projected_mutations
            > self
                .config
                .retention_runtime
                .maximum_delta_mutations_per_commit
        {
            return Ok(CandidateOutcome::DependencyLimit);
        }
        let encoded = serde_json::to_vec(&application)?;
        if !retention_record_fits_recovery(
            encoded.len(),
            self.config.retention_runtime.worker_max_encoded_bytes,
            self.config.wal.recovery_memory_hard_bytes,
        ) {
            return Ok(CandidateOutcome::DependencyLimit);
        }
        let chunk_count = application.chunks.len();
        let claim_count = application.claims.len();
        let deletion_id = application
            .deletion
            .as_ref()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "new retention transaction has no deletion ledger record".into(),
            })?
            .deletion_id
            .clone();
        let idempotency_key = retention_idempotency_key(tenant, candidate, request.cutoff);
        let response = self.commit_integration(
            tenant,
            &idempotency_key,
            IntegrationOperation::ApplyArtifactRetention {
                application: Box::new(application),
            },
            "artifact.retention_reap",
            "artifact.retained",
            candidate.artifact_id.as_str(),
            candidate.artifact_version.saturating_add(1),
        )?;
        Ok(CandidateOutcome::Reaped {
            response,
            chunks: chunk_count,
            claims: claim_count,
            deletion_id,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_retention_application(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        head: CommitSeq,
        candidate: &ArtifactRetentionCandidate,
        dependencies: &[RetentionDependency],
        authority: &dyn authority::AuthorityReadSnapshot,
        memory: &cognivium_common::SharedMemoryBudget,
        budget: &mut ResourceBudget,
    ) -> Result<Option<ArtifactRetentionApplication>> {
        let artifact = authority.resource_version(tenant, candidate.artifact_id.as_str())?;
        if !candidate_matches(&artifact, candidate, cutoff) {
            return Ok(None);
        }
        let seq = head
            .0
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let identity = ArtifactRetentionIdentity {
            artifact_id: candidate.artifact_id.as_str().into(),
            artifact_version: candidate.artifact_version,
            artifact_system_from: candidate.artifact_system_from.0,
            retention_until: candidate.retention_until,
            retention_class: candidate.retention_class.clone(),
        };
        let mut deletion = super::deletion_ledger::retention::InitialRetentionBuilder::new(
            tenant, seq, &identity, &artifact,
        )
        .map_err(retention_error)?;
        let artifact_tombstone = resource_tombstone(&artifact, seq)?;
        let mut chunks = Vec::new();
        let mut claims = Vec::new();
        let mut verified_history = BTreeMap::new();
        for dependency in dependencies {
            match dependency {
                RetentionDependency::Chunk(item) => {
                    let chunk = authority.resource_version(tenant, item.chunk_id.as_str())?;
                    if chunk.deleted
                        || chunk.version != item.chunk_version
                        || chunk.system_from != item.chunk_system_from.0
                        || chunk.system_to.is_some()
                        || !matches!(
                            &chunk.payload,
                            ResourcePayload::Chunk { artifact_id, .. }
                                if artifact_id == candidate.artifact_id.as_str()
                        )
                    {
                        return Ok(None);
                    }
                    deletion.push_chunk(&chunk).map_err(retention_error)?;
                    chunks.push(resource_tombstone(&chunk, seq)?);
                }
                RetentionDependency::Claim(item) => {
                    let claim = authority.claim(tenant, item.claim_id.as_str())?;
                    if claim.system_from != item.claim_system_from.0
                        || claim.system_to.is_some()
                        || !matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
                        || !claim
                            .evidence_ids
                            .iter()
                            .any(|id| id == item.evidence_id.as_str())
                    {
                        return Ok(None);
                    }
                    let mut proof = None;
                    let mut read = authority::EvidencePointRead {
                        memory,
                        maximum_payload_bytes: self
                            .config
                            .retention_runtime
                            .worker_max_encoded_bytes,
                        deadline: Some(budget.deadline()),
                        work: budget,
                    };
                    read.require(authority, tenant, item.evidence_id.as_str(), &mut |evidence| {
                        if evidence.commit_seq != item.evidence_system_from.0 { return Ok(false); }
                        let Some(reference) = evidence.artifact_ref.as_ref().filter(|r| r.artifact_id == candidate.artifact_id.as_str()) else { return Ok(false); };
                        let history_key = (reference.artifact_version, reference.artifact_system_from);
                        let binding = match verified_history.get(&history_key) {
                            Some(binding) => *binding,
                            None => {
                                let historical = authority::AuthorityRepository::capture_authority(&self.storage, head.0, reference.artifact_system_from)?.resource(tenant, &reference.artifact_id)?;
                                if historical.version != reference.artifact_version || historical.system_from != reference.artifact_system_from {
                                    return Err(corrupt_message("retention Evidence historical Artifact version is invalid"));
                                }
                                let ResourcePayload::Artifact { uri, content_digest, .. } = &historical.payload else { return Err(corrupt_message("retention Evidence historical object is not an Artifact")); };
                                let binding = state::evidence_artifact_binding(uri, content_digest);
                                verified_history.insert(history_key, binding);
                                binding
                            }
                        };
                        if binding != state::evidence_artifact_binding(&evidence.artifact_uri, &evidence.content_hash) {
                            return Err(corrupt_message("retention Evidence historical Artifact proof is invalid"));
                        }
                        proof = Some((evidence.id.clone(), evidence.commit_seq));
                        Ok(true)
                    })?;
                    let Some((evidence_id, evidence_commit_seq)) = proof else {
                        return Ok(None);
                    };
                    deletion.push_claim(&claim).map_err(retention_error)?;
                    let mut expired = claim;
                    expired.status = ClaimStatus::Expired;
                    expired.system_from = seq;
                    expired.system_to = None;
                    claims.push(ArtifactRetentionClaim {
                        claim: expired,
                        evidence_id,
                        evidence_commit_seq,
                    });
                }
            }
        }
        let deletion = deletion.finish().map_err(retention_error)?;
        Ok(Some(ArtifactRetentionApplication {
            candidate: identity,
            cutoff,
            artifact: artifact_tombstone,
            chunks,
            claims,
            deletion: Some(deletion),
            reason: "policy_expired".into(),
        }))
    }
}

fn resource_tombstone(current: &ResourceObject, seq: u64) -> Result<ResourceObject> {
    Ok(ResourceObject {
        version: current
            .version
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("retention resource version exhausted".into()))?,
        system_from: seq,
        system_to: None,
        deleted: true,
        ..current.clone()
    })
}

fn candidate_matches(
    current: &ResourceObject,
    candidate: &ArtifactRetentionCandidate,
    cutoff: TimestampMillis,
) -> bool {
    current.id == candidate.artifact_id.as_str()
        && current.tenant_id == candidate.tenant.as_str()
        && current.version == candidate.artifact_version
        && current.system_from == candidate.artifact_system_from.0
        && current.system_to.is_none()
        && !current.deleted
        && candidate.retention_until <= cutoff
        && matches!(
            &current.payload,
            ResourcePayload::Artifact {
                retention_class: Some(class),
                retention_until: Some(until),
                legal_hold: false,
                ..
            } if class == &candidate.retention_class && *until == candidate.retention_until
        )
}

fn artifact_has_legal_hold(current: &ResourceObject) -> bool {
    !current.deleted
        && matches!(
            current.payload,
            ResourcePayload::Artifact {
                legal_hold: true,
                ..
            }
        )
}

fn retention_projection_entries(application: &ArtifactRetentionApplication) -> Result<usize> {
    application.claims.iter().try_fold(
        1_usize.saturating_add(application.chunks.len()),
        |total, dependency| {
            total
                .checked_add(dependency.claim.evidence_ids.len())
                .ok_or_else(|| Error::Backpressure {
                    code: "RETENTION_DEPENDENCY_LIMIT".into(),
                    message: "retention projection mutation count overflow".into(),
                })
        },
    )
}

fn retention_record_fits_recovery(
    encoded_bytes: usize,
    worker_max_encoded_bytes: usize,
    wal_recovery_memory_hard_bytes: usize,
) -> bool {
    encoded_bytes <= worker_max_encoded_bytes
        && encoded_bytes
            .checked_mul(2)
            .is_some_and(|required| required <= wal_recovery_memory_hard_bytes)
}

fn retention_idempotency_key(
    tenant: &str,
    candidate: &ArtifactRetentionCandidate,
    cutoff: TimestampMillis,
) -> String {
    let identity = format!(
        "{tenant}\0{}\0{}\0{}\0{cutoff}",
        candidate.artifact_id.as_str(),
        candidate.artifact_version,
        candidate.artifact_system_from.0
    );
    format!(
        "{INTERNAL_RETENTION_IDEMPOTENCY_PREFIX}{}",
        Digest::blake3(identity.as_bytes()).value
    )
}

pub(super) fn internal_retention_idempotency_prefix() -> &'static str {
    INTERNAL_RETENTION_IDEMPOTENCY_PREFIX
}

fn retention_error(error: cognivium_common::StableError) -> Error {
    retention_runtime::runtime_error(error)
}

fn increment(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

#[cfg(test)]
mod tests {
    use super::retention_record_fits_recovery;

    #[test]
    fn encoded_record_admission_binds_worker_and_wal_recovery_limits() {
        assert!(retention_record_fits_recovery(32, 32, 64));
        assert!(!retention_record_fits_recovery(33, 32, 128));
        assert!(!retention_record_fits_recovery(33, 64, 65));
        assert!(!retention_record_fits_recovery(
            usize::MAX,
            usize::MAX,
            usize::MAX
        ));
    }
}
