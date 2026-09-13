use super::*;

/// Engine-facing, provider-neutral view of one durable authority snapshot.
///
/// Methods either return one object or a caller-bounded result. Implementations
/// must not retain the filter or expose provider layout details.
pub(in crate::engine) trait AuthorityReadSnapshot: Send + Sync {
    fn projection_source(&self) -> Result<ProjectionSourceDigest>;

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

    fn resource(&self, tenant: &str, id: &str) -> Result<ResourceObject>;

    /// Returns the latest resource version including a tombstone. Commit
    /// projection uses this to close the exact predecessor before replacement.
    fn resource_version(&self, tenant: &str, id: &str) -> Result<ResourceObject>;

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
