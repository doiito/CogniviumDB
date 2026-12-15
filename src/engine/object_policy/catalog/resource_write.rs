//! Admission binding a durable business write to the exact policy/label state
//! under which the live coordinator authorized it.
use super::*;

pub(in crate::engine) struct ResourceWriteAdmission {
    revision: u64,
    catalog_memory: SharedMemoryBudget,
    watermark: Watermark,
    security: ObjectSecurityState,
    fingerprint: [u8; 32],
    _authorization: object_labels::PreparedResourceWriteAuthorization,
}

impl std::fmt::Debug for ResourceWriteAdmission {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResourceWriteAdmission")
            .finish_non_exhaustive()
    }
}

impl PolicyCatalog {
    pub(in crate::engine) fn prepare_resource_write(
        &self,
        record: &IntegrationRecord,
    ) -> Result<ResourceWriteAdmission> {
        let IntegrationOperation::WriteAuthorizedResource { authorization, .. } = &record.operation
        else {
            return Err(corrupt_message(
                "unexpected authorized resource admission operation",
            ));
        };
        let watermark = self
            .watermark(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("authorized resource write has no policy"))?;
        let security = self
            .security_state(&record.tenant_id)?
            .ok_or_else(|| corrupt_message("authorized resource write has no security head"))?;
        if security.predecessor() != authorization.predecessor
            || watermark.generation != authorization.policy_generation
            || watermark.digest != authorization.policy_digest
        {
            return Err(corrupt_message(
                "authorized resource policy or security predecessor differs",
            ));
        }
        let prepared =
            object_labels::prepare_resource_write_authorization(record, &self.parent_memory)?;
        Ok(ResourceWriteAdmission {
            revision: self.revision,
            catalog_memory: self.entries.budget().clone(),
            watermark,
            security,
            fingerprint: prepared.fingerprint,
            _authorization: prepared,
        })
    }

    pub(in crate::engine) fn verify_resource_write(
        &self,
        admission: ResourceWriteAdmission,
        record: &IntegrationRecord,
    ) -> Result<()> {
        if !self
            .entries
            .budget()
            .shares_account(&admission.catalog_memory)
            || self.revision != admission.revision
            || self.watermark(&record.tenant_id)? != Some(admission.watermark)
            || self.security_state(&record.tenant_id)? != Some(admission.security)
            || object_labels::resource_write_fingerprint(record)? != admission.fingerprint
        {
            return Err(corrupt_message(
                "authorized resource admission no longer matches durable state",
            ));
        }
        Ok(())
    }
}
