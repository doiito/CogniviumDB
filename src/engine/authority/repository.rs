use super::*;

pub(in crate::engine) type AuthorityResourceVisitor<'a> =
    dyn FnMut(&ResourceObject) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityEvidenceVisitor<'a> = dyn FnMut(&Evidence) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityClaimVisitor<'a> = dyn FnMut(&Claim) -> Result<bool> + 'a;
pub(in crate::engine) type AuthorityDurableRecordVisitor<'a> =
    dyn FnMut(&DurableRecord) -> Result<()> + 'a;
pub(in crate::engine) type AuthorityDurableBytesVisitor<'a> = dyn FnMut(&[u8]) -> Result<()> + 'a;

/// Engine-facing, provider-neutral view of one durable authority snapshot.
///
/// Methods either return one object or a caller-bounded result. Implementations
/// must not retain the filter or expose provider layout details.
pub(in crate::engine) trait AuthorityReadSnapshot: Send + Sync {
    fn projection_source(&self) -> Result<ProjectionSourceDigest>;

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

    /// Visits every durable record in `(after, through]` exactly once and in
    /// commit order from one fixed current-head storage snapshot.
    fn visit_durable_records(
        &self,
        after: CommitSeq,
        through: CommitSeq,
        batch_rows: usize,
        deadline: Deadline,
        visitor: &mut AuthorityDurableRecordVisitor<'_>,
    ) -> Result<()> {
        let _ = (after, through, batch_rows, deadline, visitor);
        Err(Error::Conflict(
            "authority provider does not expose durable record iteration".into(),
        ))
    }

    fn observation(&self, tenant: &str, id: &str) -> Result<Observation>;

    #[allow(dead_code)] // activated after epoch-2 legacy migration is authoritative
    fn evidence(&self, tenant: &str, id: &str) -> Result<Evidence>;

    /// Resolves no more than 256 immutable Evidence objects in caller order.
    /// Missing objects retain their input slot; providers may internally sort,
    /// deduplicate and cluster physical reads but must revalidate every result.
    #[allow(dead_code)] // activated after epoch-2 legacy migration is authoritative
    fn evidences(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<Evidence>>>;

    fn claim(&self, tenant: &str, id: &str) -> Result<Claim>;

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
