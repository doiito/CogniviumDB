use super::*;
/// Trusted host control-plane privilege, never decoded from tenant requests.
/// Kept distinct from an ordinary tenant management principal and anchor name.
pub struct ObjectSecurityHistoryMaintenanceAuthority {
    parent: cognivium_common::SharedMemoryBudget,
    instance: Arc<instance::DatabaseInstance>,
}
impl ObjectSecurityHistoryMaintenanceAuthority {
    pub(in crate::engine) fn for_host(database: &impl host::SecurityAnchorHost) -> Self {
        let resources = database.anchor_resources();
        Self {
            parent: resources.governor.retained_memory().clone(),
            instance: resources.instance.clone(),
        }
    }
    pub(in crate::engine) fn verify(&self, database: &impl host::SecurityAnchorHost) -> Result<()> {
        let resources = database.anchor_resources();
        if !Arc::ptr_eq(&self.instance, resources.instance)
            || !self
                .parent
                .shares_account(resources.governor.retained_memory())
        {
            return Err(Error::CodedConflict {
                code: "OBJECT_SECURITY_HISTORY_DATABASE_MISMATCH".into(),
                message: "maintenance authority belongs to another database".into(),
            });
        }
        Ok(())
    }
}
impl std::fmt::Debug for ObjectSecurityHistoryMaintenanceAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectSecurityHistoryMaintenanceAuthority")
            .finish_non_exhaustive()
    }
}

impl Database {
    /// Only the trusted host may issue this global maintenance capability.
    /// Network adapters must obtain it from their host job configuration.
    pub fn trusted_host_security_history_maintenance(
        &self,
    ) -> ObjectSecurityHistoryMaintenanceAuthority {
        ObjectSecurityHistoryMaintenanceAuthority::for_host(self)
    }
    /// Trusted host maintenance, never a body-selected lifecycle privilege.
    /// The caller's cumulative ledger is tightened to the existing startup
    /// maintenance limit. It does not extend a request's original deadline.
    pub fn backfill_object_security_history(
        &self,
        authority: &ObjectSecurityHistoryMaintenanceAuthority,
        principal: &ObjectPolicyPrincipal,
        work: &mut ResourceBudget,
    ) -> Result<Option<authority::SecurityHistoryBackfillReport>> {
        authority.verify(self)?;
        if principal.workspace.is_some() {
            return Err(Error::Forbidden);
        }
        let _commit = self.try_lock_commit()?;
        let runtime = self.projection_migration.as_ref().ok_or_else(|| {
            Error::Conflict("security history maintenance runtime is unavailable".into())
        })?;
        work.tighten_deadline(runtime.deadline());
        let deadline = work.deadline();
        let policy = self
            .load_object_policy_with_budget(&principal.tenant, deadline, Some(work))?
            .ok_or(Error::Forbidden)?;
        policy.authorize_management(principal, deadline)?;
        policy.security_state(self)?;
        let (head, catalog) = {
            let state = self.object_policy_state()?;
            (state.commit_seq, state.object_policies.clone())
        };
        let snapshot =
            authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
        work.consume_candidates(1).map_err(succession::work_error)?;
        work.consume_io(88).map_err(succession::work_error)?;
        let source = snapshot.projection_source()?;
        let result = authority::rebuild_security_history(
            &self.storage,
            &catalog,
            runtime,
            self.resource_governor.retained_memory(),
            source.digest(),
            work,
            true,
        )?;
        policy.security_state(self)?;
        Ok(result)
    }
}
