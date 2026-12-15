use super::*;

pub(in crate::engine) struct ProjectionRead<'a, 'budget> {
    pub(super) point: &'a mut EvidencePointRead<'budget>,
    bounded_objects: bool,
    pub(in crate::engine) maximum_observed_payload: usize,
}

impl<'a, 'budget> ProjectionRead<'a, 'budget> {
    pub(in crate::engine) fn bounded(point: &'a mut EvidencePointRead<'budget>) -> Self {
        Self {
            point,
            bounded_objects: true,
            maximum_observed_payload: 0,
        }
    }
    pub(super) fn legacy(point: &'a mut EvidencePointRead<'budget>) -> Self {
        Self {
            point,
            bounded_objects: false,
            maximum_observed_payload: 0,
        }
    }
    pub(super) fn claim(
        &mut self,
        authority: &dyn AuthorityReadSnapshot,
        tenant: &str,
        id: &str,
        seq: u64,
        maximum: usize,
    ) -> Result<Vec<RetentionRecord>> {
        if !self.bounded_objects {
            return claim_records(seq, &authority.claim(tenant, id)?, maximum);
        }
        let mut projected = None;
        let observed = &mut self.maximum_observed_payload;
        authority.visit_retention_claim_bounded(tenant, id, self.point, &mut |claim, bytes| {
            *observed = (*observed).max(bytes);
            projected = Some(claim_records(seq, claim, maximum)?);
            Ok(true)
        })?;
        projected.ok_or(Error::NotFound)
    }
    pub(super) fn resource(
        &mut self,
        authority: &dyn AuthorityReadSnapshot,
        tenant: &str,
        id: &str,
        seq: u64,
    ) -> Result<Option<Vec<RetentionRecord>>> {
        if !self.bounded_objects {
            return optional_resource(authority, tenant, id)?
                .as_ref()
                .map(|value| resource_records(seq, value))
                .transpose();
        }
        let mut projected = None;
        let observed = &mut self.maximum_observed_payload;
        authority.visit_retention_resource_bounded(
            tenant,
            id,
            self.point,
            &mut |resource, bytes| {
                *observed = (*observed).max(bytes);
                projected = Some(resource_records(seq, resource)?);
                Ok(true)
            },
        )?;
        Ok(projected)
    }
}
