//! Online scratch ownership is shared; only encrypted sorters may use it.
use super::*;
use cognivium_external_sort::ScratchEncryption;
use cognivium_policy_floor::PolicyFloorProvider;
use object_policy::host::SecurityAnchorHost;
use projection_migration::ProjectionMigrationRuntime;

impl EncryptedDatabase {
    pub fn trusted_host_security_history_maintenance(
        &self,
    ) -> ObjectSecurityHistoryMaintenanceAuthority {
        ObjectSecurityHistoryMaintenanceAuthority::for_host(self)
    }

    /// Owns the caller's cumulative ledger through authenticated ciphertext
    /// sorting and bounded publication. This grants no query/data capability.
    pub fn prepare_object_security_history(
        &self,
        maintenance: &ObjectSecurityHistoryMaintenanceAuthority,
        principal: &ObjectPolicyPrincipal,
        authority: &ObjectSecurityAnchorAuthority,
        provider: Arc<dyn PolicyFloorProvider>,
        work: ResourceBudget,
    ) -> Result<EncryptedPreparedObjectSecurityHistory> {
        maintenance.verify(self)?;
        self.anchor_writable()?;
        if principal.workspace_scoped() {
            return Err(Error::Forbidden);
        }
        work.check_deadline()
            .map_err(object_policy::history_work_error)?;
        let runtime = self.security_history_runtime()?;
        work.check_deadline()
            .map_err(object_policy::history_work_error)?;
        object_policy::prepare_history_for_host(
            self,
            principal,
            authority,
            provider,
            work,
            &runtime,
            |generation| {
                ScratchEncryption::new(
                    self.resources.provider.clone(),
                    &self.resources.root.active_key_id,
                    self.resources.root.database_id,
                    self.resources.root.security_domain,
                    generation,
                )
                .map(Some)
                .map_err(integration_corruption)
            },
        )
        .map(EncryptedPreparedObjectSecurityHistory::new)
    }

    fn security_history_runtime(&self) -> Result<Arc<ProjectionMigrationRuntime>> {
        let mut slot = match self.history_scratch.try_lock() {
            Ok(slot) => slot,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(Error::Backpressure {
                    code: "OBJECT_SECURITY_HISTORY_RUNTIME_BUSY".into(),
                    message: "security history scratch initialization unavailable".into(),
                });
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(Error::RecoveryRequired {
                    code: "DATABASE_RECOVERY_REQUIRED".into(),
                    message:
                        "security history scratch lock poisoned; authenticated reopen required"
                            .into(),
                });
            }
        };
        if let Some(runtime) = slot.as_ref() {
            return Ok(runtime.clone());
        }
        let runtime = Arc::new(ProjectionMigrationRuntime::open_with_memory(
            &self.config.data_dir,
            &self.config.projection_migration,
            self.resources.resource_governor.device_io(),
            self.resources.projection_memory.clone(),
            self.resources.page_codecs.clone(),
        )?);
        *slot = Some(runtime.clone());
        Ok(runtime)
    }
}
