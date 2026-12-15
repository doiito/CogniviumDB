use super::*;
impl ObjectSecurityAnchorControl {
    pub(super) fn check_binding(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        binding: &binding::Binding,
        deadline: Deadline,
    ) -> Result<()> {
        if !Arc::ptr_eq(&binding.instance, db.anchor_resources().instance) {
            return Err(unavailable());
        }
        if !binding.separate() {
            return readiness::check_anchor_host(
                db,
                tenant,
                &self.authority,
                &binding.source,
                deadline,
            );
        }
        let absolute = Instant::now() + deadline.remaining();
        let guard = binding
            .guard
            .cached_anchor_state(tenant, absolute)
            .map_err(active::floor_error)?;
        let current = binding
            .source
            .cached_anchor_state(tenant, absolute)
            .map_err(active::floor_error)?;
        if guard.state != current.state || !same_floor(&guard.floor, &current.floor) {
            return Err(unavailable());
        }
        readiness::check_anchor_host(db, tenant, &self.authority, &binding.source, deadline)?;
        guard
            .verify_current(&binding.guard, tenant, absolute)
            .map_err(active::floor_error)?;
        current
            .verify_current(&binding.source, tenant, absolute)
            .map_err(active::floor_error)?;
        readiness::check_anchor_host(db, tenant, &self.authority, &binding.source, deadline)
    }
}
fn same_floor(a: &PolicyFloor, b: &PolicyFloor) -> bool {
    a.catalog_generation == b.catalog_generation
        && a.catalog_digest == b.catalog_digest
        && a.policy_generation == b.policy_generation
        && a.policy_digest == b.policy_digest
        && a.security == b.security
}
