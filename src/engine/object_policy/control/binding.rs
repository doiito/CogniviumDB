use super::*;
#[derive(Clone)]
pub(super) struct Binding {
    pub instance: Arc<instance::DatabaseInstance>,
    pub source: Arc<DirectorySecurityAnchors>,
    pub guard: Arc<DirectorySecurityAnchors>,
}
impl Binding {
    pub fn separate(&self) -> bool {
        !Arc::ptr_eq(&self.source, &self.guard)
    }
    pub fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.instance, &other.instance)
            && Arc::ptr_eq(&self.source, &other.source)
            && Arc::ptr_eq(&self.guard, &other.guard)
    }
    pub fn refresh_tenant(&self, tenant: &str, work: &mut ResourceBudget) -> Result<()> {
        if self.separate() {
            self.guard
                .refresh_tenant(tenant, work)
                .map_err(activation::source_error)?;
        }
        let current = self
            .source
            .refresh_tenant(tenant, work)
            .map_err(activation::source_error)?;
        if self.separate() {
            let guard = self
                .guard
                .refresh_tenant(tenant, work)
                .map_err(activation::source_error)?;
            if !same_head(&guard, &current) {
                return Err(unavailable());
            }
        }
        Ok(())
    }
    pub fn confirm_guard(&self, tenant: &str, work: &mut ResourceBudget) -> Result<()> {
        if self.separate() {
            self.guard
                .refresh_tenant(tenant, work)
                .map_err(activation::source_error)?;
        }
        Ok(())
    }
}
impl ObjectSecurityAnchorControl {
    pub(super) fn current_binding(&self) -> Result<Binding> {
        self.binding
            .try_read()
            .map_err(|_| unavailable())?
            .clone()
            .ok_or_else(unavailable)
    }
    pub(super) fn install_source(
        &self,
        db: &impl host::SecurityAnchorHost,
        source: Arc<DirectorySecurityAnchors>,
    ) -> Result<Binding> {
        let mut state = self.binding.try_write().map_err(|_| unavailable())?;
        let guard = state
            .as_ref()
            .map(|b| b.guard.clone())
            .unwrap_or_else(|| source.clone());
        let binding = Binding {
            instance: db.anchor_resources().instance.clone(),
            source,
            guard,
        };
        self.advance_binding_epoch()?;
        *state = Some(binding.clone());
        Ok(binding)
    }
}
