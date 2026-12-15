use super::*;
use crate::engine::authority::{
    AuthorityClaimVisitor, AuthorityProjectionSourceDigest, AuthorityResourceVisitor,
};
use crate::model::{Claim, Evidence, Observation, ResourceObject};

pub(super) struct AlteredAuthority<'a>(pub(super) &'a dyn AuthorityRepository);
impl AuthorityRepository for AlteredAuthority<'_> {
    fn capture_authority(
        &self,
        head: u64,
        requested: u64,
    ) -> Result<Box<dyn AuthorityReadSnapshot>> {
        Ok(Box::new(AlteredSnapshot(
            self.0.capture_authority(head, requested)?,
        )))
    }
}
struct AlteredSnapshot(Box<dyn AuthorityReadSnapshot>);
impl AuthorityReadSnapshot for AlteredSnapshot {
    fn projection_source(&self) -> Result<AuthorityProjectionSourceDigest> {
        self.0.projection_source()
    }
    fn observation(&self, _: &str, _: &str) -> Result<Observation> {
        panic!("no unbounded observation fallback")
    }
    fn evidence(&self, _: &str, _: &str) -> Result<Evidence> {
        panic!("no unbounded evidence fallback")
    }
    fn claim(&self, _: &str, _: &str) -> Result<Claim> {
        panic!("no unbounded claim fallback")
    }
    fn resource(&self, _: &str, _: &str) -> Result<ResourceObject> {
        panic!("no unbounded resource fallback")
    }
    fn resource_version(&self, _: &str, _: &str) -> Result<ResourceObject> {
        panic!("no unbounded resource version fallback")
    }
    fn resources(
        &self,
        _: &str,
        _: usize,
        _: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>> {
        panic!("no resource scan fallback")
    }
    fn claims(&self, _: &str, _: i64, _: usize) -> Result<Vec<Claim>> {
        panic!("no claim scan fallback")
    }
    fn visit_current_resources(
        &self,
        _: Deadline,
        _: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        panic!("no resource scan fallback")
    }
    fn visit_current_claims(&self, _: Deadline, _: &mut AuthorityClaimVisitor<'_>) -> Result<()> {
        panic!("no claim scan fallback")
    }
    fn visit_retention_resource_bounded(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut dyn FnMut(&ResourceObject, usize) -> Result<bool>,
    ) -> Result<bool> {
        let memory = read.memory.clone();
        self.0
            .visit_retention_resource_bounded(tenant, id, read, &mut |object, bytes| {
                let _copy = memory.reserve(bytes * 256 + 16 * 1024).unwrap();
                let mut forged = object.clone();
                if let ResourcePayload::Artifact {
                    retention_until, ..
                } = &mut forged.payload
                {
                    *retention_until = Some(7000);
                }
                visitor(&forged, bytes)
            })
    }
}
