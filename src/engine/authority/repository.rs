use super::*;

pub(in crate::engine) type AuthorityResourceVisitor<'a> =
    dyn FnMut(&ResourceObject) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityEvidenceVisitor<'a> = dyn FnMut(&Evidence) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityEvidenceBatchVisitor<'a> =
    dyn FnMut(usize, Option<&Evidence>) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityClaimVisitor<'a> = dyn FnMut(&Claim) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityRetrievalClaimVisitor<'a> =
    dyn FnMut(Claim, cognivium_common::MemoryReservation) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityRetrievalContradictionVisitor<'a> =
    dyn FnMut(ContradictionRelation, cognivium_common::MemoryReservation) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityRetrievalEvidenceVisitor<'a> =
    dyn FnMut(Evidence, cognivium_common::MemoryReservation) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityIndexClaimVisitor<'a> =
    dyn FnMut(Claim, cognivium_common::MemoryReservation) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityIndexResourceVisitor<'a> =
    dyn FnMut(ResourceObject, cognivium_common::MemoryReservation) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityIndexMemoryVisitor<'a> =
    dyn FnMut(MemoryRecord, cognivium_common::MemoryReservation) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityDurableRecordVisitor<'a> =
    dyn FnMut(&DurableRecord) -> Result<()> + 'a;
pub(in crate::engine) type AuthorityDurableBytesVisitor<'a> = dyn FnMut(&[u8]) -> Result<()> + 'a;

/// Engine-facing, provider-neutral view of one durable authority snapshot.
///
/// Methods either return one object or a caller-bounded result. Implementations
/// must not retain the filter or expose provider layout details.
pub(in crate::engine) trait AuthorityReadSnapshot: Send + Sync {
    /// Same bounded point, borrowing an original caller's admitted charge.
    /// `admit` runs before recursive decoding; an unbounded fallback is invalid.
    fn observation_admitted(
        &self,
        _tenant: &str,
        _id: &str,
        _maximum_payload_bytes: usize,
        _work: &mut ResourceBudget,
        _admit: &mut dyn FnMut(usize) -> Result<cognivium_common::MemoryReservation>,
    ) -> Result<(Observation, cognivium_common::MemoryReservation)> {
        Err(Error::Conflict(
            "authority provider lacks admitted Observation points".into(),
        ))
    }

    /// A current Observation point with payload admission before decoding.
    /// The returned reservation owns all recursive business allocations.
    fn observation_bounded(
        &self,
        _tenant: &str,
        _id: &str,
        _maximum_payload_bytes: usize,
        _work: &mut ResourceBudget,
        _memory: &SharedMemoryBudget,
    ) -> Result<(Observation, cognivium_common::MemoryReservation)> {
        Err(Error::Conflict(
            "authority provider lacks bounded Observation points".into(),
        ))
    }

    /// Bounded exact lookup in the WAL-derived Query audit deduplication index.
    fn query_audit_duplicate(
        &self,
        _tenant: &str,
        _execution_id: &str,
        _page_ordinal: u32,
    ) -> Result<bool> {
        Err(Error::Conflict(
            "authority provider lacks Query audit deduplication points".into(),
        ))
    }
    /// Fixed-current-head, tenant-ordered audit locators. Providers must
    /// cross-check the sparse sequence row against the deduplication point.
    fn query_audit_locators(
        &self,
        _tenant: &str,
        _after_seq: u64,
        _through_seq: u64,
        _max_rows: usize,
        _max_bytes: usize,
        _deadline: Deadline,
    ) -> Result<super::query_audit::LocatorPage> {
        Err(Error::Conflict(
            "authority provider lacks bounded Query audit directory pages".into(),
        ))
    }
    /// Caller reserves bounded input buffers before this call. The returned
    /// reservation owns recursive decoding and the Resource until its last use.
    /// Providers cannot emulate this port through an unbounded resource read.
    fn resource_bounded(
        &self,
        _tenant: &str,
        _id: &str,
        _maximum_payload_bytes: usize,
        _work: &mut ResourceBudget,
        _memory: &SharedMemoryBudget,
    ) -> Result<(ResourceObject, cognivium_common::MemoryReservation)> {
        Err(Error::Conflict(
            "authority provider lacks bounded resource point".into(),
        ))
    }
    /// Caller reserves bounded input buffers before this call. The returned
    /// reservation owns recursive decoding and the Memory until its last use.
    /// Tombstones are returned so query code can recheck deletion itself.
    fn memory_bounded(
        &self,
        _tenant: &str,
        _id: &str,
        _maximum_payload_bytes: usize,
        _work: &mut ResourceBudget,
        _memory: &SharedMemoryBudget,
    ) -> Result<(MemoryRecord, cognivium_common::MemoryReservation)> {
        Err(Error::Conflict(
            "authority provider lacks bounded Memory point".into(),
        ))
    }
    fn security_history_link(
        &self,
        _tenant: &str,
        _generation: u64,
        _deadline: Deadline,
    ) -> Result<Option<SecurityHistoryLink>> {
        Err(Error::Conflict(
            "authority provider lacks bounded security history points".into(),
        ))
    }
    /// Recovery-only, at the caller's independently verified WAL prefix. It
    /// cannot establish current permission for any business snapshot.
    fn object_identity_at_verified_history(
        &self,
        _tenant: &str,
        _kind: cognivium_policy::ObjectKind,
        _id: &str,
        _prefix_source: [u8; 32],
        _deadline: Deadline,
    ) -> Result<ObjectIdentity> {
        Err(Error::Conflict(
            "authority provider lacks verified history identity points".into(),
        ))
    }
    /// Latest occurrence of this business kind, including tombstones and the
    /// last occurrence before a Resource changes kind. Never an access grant.
    #[allow(dead_code)] // consumed by the next trusted-label transaction unit
    fn object_identity(
        &self,
        _tenant: &str,
        _kind: cognivium_policy::ObjectKind,
        _id: &str,
        _deadline: Deadline,
    ) -> Result<ObjectIdentity> {
        Err(Error::Conflict(
            "authority provider has no bounded security identity port".into(),
        ))
    }

    fn projection_source(&self) -> Result<ProjectionSourceDigest>;

    /// Internal metadata only. The original Witness and whole-object policy
    /// must govern business reads; older providers cannot fall back to scans.
    #[allow(dead_code, reason = "ADR-0711 S4c will consume this S4b port")]
    fn open_review_directory(
        &self,
        _request: &ReviewDirectoryRequest<'_>,
    ) -> Result<ReviewDirectoryCursor> {
        Err(Error::Conflict(
            "authority provider lacks owned review directory cursors".into(),
        ))
    }

    /// A verified complete review directory at this snapshot's current head.
    fn review_directory_prefix(
        &self,
        _source: ProjectionSourceDigest,
    ) -> Result<Option<VerifiedReviewDirectoryPrefix>> {
        Ok(None)
    }

    /// One governed current-snapshot point, bounded before caller decoding.
    /// The borrower owns decoder memory; unsupported providers fail closed.
    fn visit_durable_record_bytes(
        &self,
        _seq: CommitSeq,
        _maximum_payload_bytes: usize,
        _deadline: Deadline,
        _visitor: &mut AuthorityDurableBytesVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks bounded durable record points".into(),
        ))
    }

    /// Streams the current durable Resource winners without retaining a full
    /// result set. Historical snapshots must reject this current-only port.
    fn visit_current_resources(
        &self,
        deadline: Deadline,
        visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()>;

    /// Streams the current Claim winner for every logical Claim identity.
    fn visit_current_claims(
        &self,
        deadline: Deadline,
        visitor: &mut AuthorityClaimVisitor<'_>,
    ) -> Result<()>;

    /// Governed full-source variants must account for physical inputs before
    /// filtering, including resident history. Never emulate with emitted rows.
    fn visit_current_resources_with_budget(
        &self,
        _options: &cognivium_storage_api::TypeScanOptions,
        _visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed Resource scans".into(),
        ))
    }

    fn visit_current_evidence_with_budget(
        &self,
        _options: &cognivium_storage_api::TypeScanOptions,
        _visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed Evidence scans".into(),
        ))
    }

    fn visit_current_claims_with_budget(
        &self,
        _options: &cognivium_storage_api::TypeScanOptions,
        _visitor: &mut AuthorityClaimVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed Claim scans".into(),
        ))
    }

    /// Streams current Claim winners for an external index build. Every
    /// decoded object transfers its conservative decoder reservation to the
    /// caller so a lock-free source cannot retain unaccounted payloads.
    /// `None` preserves a compatibility caller's absence of a request deadline
    /// or cumulative scan quota; decoder memory remains mandatory in both modes.
    fn visit_index_claims(
        &self,
        _options: Option<&cognivium_storage_api::TypeScanOptions>,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityIndexClaimVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed index Claim scans".into(),
        ))
    }

    /// Resource equivalent of `visit_index_claims`.
    fn visit_index_resources(
        &self,
        _options: Option<&cognivium_storage_api::TypeScanOptions>,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityIndexResourceVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed index Resource scans".into(),
        ))
    }

    /// Memory equivalent of `visit_index_claims`. Only current winners,
    /// including tombstones, are decoded; callers decide which become deltas.
    fn visit_index_memories(
        &self,
        _options: Option<&cognivium_storage_api::TypeScanOptions>,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityIndexMemoryVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed index Memory scans".into(),
        ))
    }

    /// Streams tenant-visible Claims at this fixed current or historical
    /// snapshot. Every retained object transfers its decoder reservation to
    /// the caller; providers must account source scans and closure points in
    /// the supplied cumulative work account.
    fn visit_retrieval_claims(
        &self,
        _tenant: &str,
        _valid_time: TimestampMillis,
        _options: &cognivium_storage_api::TypeScanOptions,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityRetrievalClaimVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed retrieval Claim scans".into(),
        ))
    }

    /// Visit the requested keys under the same account as a retrieval scan.
    /// False means unsupported and guarantees that no row was visited.
    fn visit_current_claim_keys(
        &self,
        _tenant: &str,
        _ids: &[String],
        _valid_time: TimestampMillis,
        _options: &cognivium_storage_api::TypeScanOptions,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityRetrievalClaimVisitor<'_>,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Streams contradiction winners at this fixed snapshot. Callers apply
    /// endpoint filtering, but providers enforce tenant and physical identity.
    fn visit_retrieval_contradictions(
        &self,
        _tenant: &str,
        _options: &cognivium_storage_api::TypeScanOptions,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityRetrievalContradictionVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed retrieval contradiction scans".into(),
        ))
    }

    /// Resolves immutable Evidence points in caller order under the same
    /// cumulative work, materialized-byte and deadline account as scans.
    fn visit_retrieval_evidence(
        &self,
        _tenant: &str,
        _ids: &[String],
        _maximum_payload_bytes: usize,
        _options: &cognivium_storage_api::TypeScanOptions,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityRetrievalEvidenceVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks governed retrieval Evidence points".into(),
        ))
    }

    /// Borrows up to 256 Evidence points, preserving input slots and duplicates.
    /// Input, decoder and all retries use the caller's original accounts.
    fn visit_evidence_batch_bounded(
        &self,
        _tenant: &str,
        _ids: &[String],
        _maximum_payload_bytes: usize,
        _options: &cognivium_storage_api::TypeScanOptions,
        _memory: &SharedMemoryBudget,
        _visitor: &mut AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<()> {
        Err(Error::Conflict(
            "authority provider lacks bounded Evidence batches".into(),
        ))
    }

    /// Visits every durable record in `(after, through]` exactly once and in
    /// commit order from one fixed current-head storage snapshot.
    /// The caller supplies its shared decoder account; records retain charges.
    fn visit_durable_records(
        &self,
        after: CommitSeq,
        through: CommitSeq,
        batch_rows: usize,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
        visitor: &mut AuthorityDurableRecordVisitor<'_>,
    ) -> Result<()> {
        let _ = (after, through, batch_rows, memory, deadline, visitor);
        Err(Error::Conflict(
            "authority provider does not expose durable record iteration".into(),
        ))
    }

    fn observation(&self, tenant: &str, id: &str) -> Result<Observation>;

    #[allow(dead_code)] // activated after epoch-2 legacy migration is authoritative
    /// A borrowed immutable point under the caller's original accounts.
    /// Unsupported providers must refuse, never fall back to an ordinary get.
    fn visit_evidence_point_bounded(
        &self,
        _tenant: &str,
        _id: &str,
        _read: &mut EvidencePointRead<'_>,
        _visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<bool> {
        Err(Error::Conflict(
            "authority provider lacks bounded Evidence points".into(),
        ))
    }

    #[cfg(test)]
    fn evidence(&self, tenant: &str, id: &str) -> Result<Evidence>;

    fn claim(&self, tenant: &str, id: &str) -> Result<Claim>;
    /// Paid borrowed maintenance point; no unbounded point fallback.
    fn visit_retention_claim_bounded(
        &self,
        _tenant: &str,
        _id: &str,
        _read: &mut super::EvidencePointRead<'_>,
        _visitor: &mut dyn FnMut(&Claim, usize) -> Result<bool>,
    ) -> Result<bool> {
        Err(Error::Conflict(
            "authority provider lacks bounded retention Claim points".into(),
        ))
    }
    /// Includes deleted versions, which can remove an existing projection.
    fn visit_retention_resource_bounded(
        &self,
        _tenant: &str,
        _id: &str,
        _read: &mut super::EvidencePointRead<'_>,
        _visitor: &mut dyn FnMut(&ResourceObject, usize) -> Result<bool>,
    ) -> Result<bool> {
        Err(Error::Conflict(
            "authority provider lacks bounded retention Resource points".into(),
        ))
    }

    /// Resolves no more than 256 Claims in caller order. Missing objects retain
    /// their input slot so ordered callers never infer storage-key order.
    fn claims_by_ids(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<Claim>>> {
        if ids.len() > 256 {
            return Err(Error::InvalidInput(
                "authority Claim batch exceeds 256 rows".into(),
            ));
        }
        ids.iter()
            .map(|id| {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
                match self.claim(tenant, id) {
                    Ok(value) => Ok(Some(value)),
                    Err(Error::NotFound) => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .collect()
    }

    fn contradiction_relation(&self, _tenant: &str, _id: &str) -> Result<ContradictionRelation> {
        Err(Error::NotFound)
    }

    fn resource(&self, tenant: &str, id: &str) -> Result<ResourceObject>;

    /// Resolves no more than 256 Resources in caller order. Deleted and missing
    /// objects retain a None slot.
    fn resources_by_ids(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<ResourceObject>>> {
        if ids.len() > 256 {
            return Err(Error::InvalidInput(
                "authority Resource batch exceeds 256 rows".into(),
            ));
        }
        ids.iter()
            .map(|id| {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
                match self.resource(tenant, id) {
                    Ok(value) => Ok(Some(value)),
                    Err(Error::NotFound) => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .collect()
    }

    /// Returns the latest resource version including a tombstone. Commit
    /// projection uses this to close the exact predecessor before replacement.
    fn resource_version(&self, tenant: &str, id: &str) -> Result<ResourceObject>;

    /// Returns the latest Memory version including a tombstone. Commit
    /// projection uses this to close the exact predecessor before replacement.
    fn memory_version(&self, _tenant: &str, _id: &str) -> Result<MemoryRecord> {
        Err(Error::Conflict(
            "authority provider does not expose Memory versions".into(),
        ))
    }

    /// Resolves the latest durable Deletion Ledger revision at this fixed
    /// snapshot. Implementations must verify physical and logical identity.
    fn deletion_record(&self, _tenant: &str, _id: &str) -> Result<DeletionRecord> {
        Err(Error::Conflict(
            "authority provider does not expose deletion ledger records".into(),
        ))
    }

    /// Returns the current retry overlay for one physical deletion domain.
    fn deletion_retry(
        &self,
        _tenant: &str,
        _id: &str,
        _domain: cognivium_deletion_api::DeletionDomain,
    ) -> Result<Option<deletion_ledger::retry::DeletionRetryState>> {
        Err(Error::Conflict(
            "authority provider does not expose deletion retry records".into(),
        ))
    }

    fn resources(
        &self,
        tenant: &str,
        limit: usize,
        keep: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>>;

    fn claims(&self, tenant: &str, valid_time: TimestampMillis, limit: usize)
    -> Result<Vec<Claim>>;
}

/// Engine-facing authority port. A captured capability owns its provider pin,
/// so callers may release the Engine state lock before performing storage I/O.
pub(in crate::engine) trait AuthorityRepository: Send + Sync {
    fn capture_authority(
        &self,
        durable_head: u64,
        requested: u64,
    ) -> Result<Box<dyn AuthorityReadSnapshot>>;
}

impl AuthorityRepository for cognivium_storage_local::OnlineStorage {
    fn capture_authority(
        &self,
        durable_head: u64,
        requested: u64,
    ) -> Result<Box<dyn AuthorityReadSnapshot>> {
        LocalStorage::capture_authority(self, durable_head, requested)
    }
}

impl AuthorityRepository for LocalStorage {
    fn capture_authority(
        &self,
        durable_head: u64,
        requested: u64,
    ) -> Result<Box<dyn AuthorityReadSnapshot>> {
        Ok(Box::new(LocalAuthoritySnapshot::capture(
            self,
            durable_head,
            requested,
        )?))
    }
}
