//! Trusted physical quote admission without depending on a physical backend.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPublicationResources {
    /// Cipher payloads and their generation Manifest; FS allocation envelopes
    /// remain the physical capacity governor's responsibility.
    pub maximum_workspace_bytes: u64,
    pub additional_memory_bytes: usize,
}

#[derive(Debug)]
pub struct RetentionPublicationResourceAdmission {
    planning: RetentionPublicationPlanning,
    resources: RetentionPublicationResources,
    base_operation_memory: usize,
    combined_device_bytes: u64,
    operation_memory_bytes: u64,
}
impl RetentionPublicationResourceAdmission {
    pub fn resources(&self) -> RetentionPublicationResources {
        self.resources
    }
    pub fn maximum_combined_device_bytes(&self) -> u64 {
        self.combined_device_bytes
    }
    pub fn maximum_operation_memory_bytes(&self) -> u64 {
        self.operation_memory_bytes
    }
}

impl PreparedRetentionBuild {
    fn physical_totals(&self, resources: RetentionPublicationResources) -> Result<(u64, u64)> {
        if resources.maximum_workspace_bytes < self.plan.workspace.maximum_workspace_bytes {
            return Err(contract(
                "physical workspace quote is below the logical plan",
            ));
        }
        let device = resources
            .maximum_workspace_bytes
            .checked_add(self.plan.maximum_external_scratch_bytes)
            .ok_or_else(|| limit("physical combined device quote overflows"))?;
        let memory = u64::try_from(self.operation_memory)
            .ok()
            .and_then(|n| n.checked_add(u64::try_from(resources.additional_memory_bytes).ok()?))
            .ok_or_else(|| limit("physical operation memory quote overflows"))?;
        if resources.maximum_workspace_bytes > self.limits.maximum_workspace_bytes
            || device > self.limits.maximum_combined_device_bytes
            || memory > self.limits.maximum_operation_memory_bytes
        {
            return Err(limit(
                "physical publication quote exceeds original build limits",
            ));
        }
        Ok((device, memory))
    }

    /// The trusted adapter derives its quote from the real publisher. Holding
    /// this original base reservation while it probes the real physical pools
    /// makes same-account/ancestor contention visible without charging twice
    /// during actual execution or creating any replacement pool.
    pub fn admit_publication_resources(
        &self,
        resources: RetentionPublicationResources,
        physical_preflight: impl FnOnce() -> Result<()>,
    ) -> Result<RetentionPublicationResourceAdmission> {
        self.deadline.check()?;
        self.verification.with_budget(|_| Ok(()))?;
        let (device, memory) = self.physical_totals(resources)?;
        let _base = self.memory.reserve(self.operation_memory)?;
        physical_preflight()?;
        self.deadline.check()?;
        Ok(RetentionPublicationResourceAdmission {
            planning: self._reservation.clone(),
            resources,
            base_operation_memory: self.operation_memory,
            combined_device_bytes: device,
            operation_memory_bytes: memory,
        })
    }

    pub fn publish_and_open_with_resource_admission<P>(
        self,
        admission: &RetentionPublicationResourceAdmission,
        physical_preflight: impl FnOnce() -> Result<()>,
        publication: &mut Option<RetentionPublicationOwner<P>>,
        publish: impl FnOnce(
            &cognivium_index_api::ArtifactManifestSeed,
            Box<dyn cognivium_index_api::ArtifactWorkspaceProducer>,
        ) -> Result<RetentionWorkspacePublication<P>>,
        loader: impl FnOnce(
            &P,
            &cognivium_index_api::ArtifactKey,
            &cognivium_common::Digest,
            &mut cognivium_common::ResourceBudget,
        ) -> Result<cognivium_index_api::ArtifactRangeSnapshot>,
    ) -> Result<VerifiedRetentionBuild> {
        if publication.is_some() {
            return Err(contract("retention publication owner slot is not empty"));
        }
        if !self._reservation.shares_plan(&admission.planning)
            || self.operation_memory != admission.base_operation_memory
            || self.physical_totals(admission.resources)?
                != (
                    admission.combined_device_bytes,
                    admission.operation_memory_bytes,
                )
        {
            return Err(contract(
                "physical publication admission belongs to another build plan",
            ));
        }
        // Repeat the actual account probes after any wait, under the original
        // endpoint. This never renews work or the operation's I/O scope.
        let renewed = self.admit_publication_resources(admission.resources, physical_preflight)?;
        drop(renewed);
        self.publish_and_open_with_publication(publication, publish, loader)
    }
}
