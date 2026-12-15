use super::*;
// Keep each ordinary publisher activation inside the bounded 256-step path.
// A failed publication leaves the cached neutral proof subject to its original
// receipt checks; the next refresh retries without request-path history I/O.
const NEUTRAL_PUBLISH_STEPS: u64 = 64;
impl ObjectSecurityAnchorControl {
    /// Independent tenant jobs, each with one cumulative ledger. Cancellation
    /// stops between jobs/chunks; an in-flight filesystem operation keeps its owner.
    pub fn refresh(
        &self,
        db: &Database,
        cancel: &AtomicBool,
    ) -> Result<ObjectSecurityAnchorControlReport> {
        self.refresh_for_host(db, cancel)
    }
    pub(super) fn refresh_for_host(
        &self,
        db: &impl SecurityControlHost,
        cancel: &AtomicBool,
    ) -> Result<ObjectSecurityAnchorControlReport> {
        if !db.anchor_resources().config.access_mode.writable()
            && self.config.mode == config::Mode::Publish
        {
            return Err(config::invalid_config());
        }
        let binding = self.source(db, cancel, &mut self.operation_budget())?;
        let source = binding.source.clone();
        let mut report = ObjectSecurityAnchorControlReport {
            tenants: self.config.tenants.len(),
            ..Default::default()
        };
        for entry in &self.config.tenants {
            if cancel.load(Ordering::Acquire) {
                report.cancelled = true;
                break;
            }
            let mut work = self.operation_budget();
            let outcome = (|| {
                binding.refresh_tenant(&entry.tenant, &mut work)?;
                if self
                    .check_binding(db, &entry.tenant, &binding, work.deadline())
                    .is_ok()
                {
                    self.clear_current_neutral_proof(db, &entry.tenant, work.deadline());
                    return Ok(());
                }
                let neutral = self
                    .prepare_neutral_proof(db, &entry.tenant, &binding, &mut work)
                    .ok();
                if self.config.mode == config::Mode::Observe {
                    return neutral.map(|_| ()).ok_or_else(activation::staged);
                }
                if neutral.is_some_and(|inspection| {
                    inspection.native.generation - inspection.source.generation
                        < NEUTRAL_PUBLISH_STEPS
                }) {
                    return Ok(());
                }
                let _publication = self.begin_neutral_update(&entry.tenant)?;
                if self
                    .check_binding(db, &entry.tenant, &binding, work.deadline())
                    .is_ok()
                {
                    self.clear_current_neutral_proof(db, &entry.tenant, work.deadline());
                    return Ok(());
                }
                if let Ok(inspection) =
                    self.prepare_neutral_proof(db, &entry.tenant, &binding, &mut work)
                {
                    let gap = inspection.native.generation - inspection.source.generation;
                    if gap < NEUTRAL_PUBLISH_STEPS {
                        return Ok(());
                    }
                }
                let principal = entry.principal(self.digest, false)?;
                report.activation_attempts += 1;
                match activation::activate_anchor(
                    db,
                    &principal,
                    &self.authority,
                    source.clone(),
                    &mut work,
                    self.config.work_timeout_ms,
                ) {
                    Ok(active) => {
                        active.verify_host(db)?;
                        binding.confirm_guard(&entry.tenant, &mut work)?;
                        self.clear_neutral_proof(&entry.tenant);
                        self.check_binding(db, &entry.tenant, &binding, work.deadline())
                    }
                    Err(Error::CodedConflict { code, .. })
                        if code == "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED" =>
                    {
                        let deadline = work.deadline();
                        let mut recipe =
                            db.control_history(&principal, &self.authority, source.clone(), work)?;
                        while let Some(chunk) = recipe.next_chunk_for_host(db)? {
                            if cancel.load(Ordering::Acquire) {
                                return Err(unavailable());
                            }
                            recipe.publish_for_host(db, &source, chunk)?;
                        }
                        if binding.separate() {
                            recipe.confirm_control_guard(db, &binding.guard)?;
                        }
                        self.clear_neutral_proof(&entry.tenant);
                        self.check_binding(db, &entry.tenant, &binding, deadline)
                    }
                    Err(error) => Err(error),
                }
            })();
            if outcome.is_ok() {
                report.current += 1;
            } else {
                report.failed += 1;
            }
        }
        report.cancelled |= cancel.load(Ordering::Acquire);
        self.set_available(!report.cancelled)?;
        Ok(report)
    }
    /// Explicit local operator operations. Normal serve never invokes these.
    pub fn initialize_source(&self, db: &Database, work: &mut ResourceBudget) -> Result<()> {
        self.initialize_for_host(db, work)
    }
    pub(super) fn initialize_for_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        db.anchor_writable()?;
        let source = activation::open_anchor_source(
            db,
            &self.config.source,
            &self.authority,
            Duration::from_secs(30),
            work,
            true,
        )?;
        self.install_source(db, source)?;
        Ok(())
    }
    pub fn bind_tenant(
        &self,
        db: &Database,
        tenant: &str,
        idempotency: &str,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        self.bind_for_host(db, tenant, idempotency)
    }
    pub(super) fn bind_for_host(
        &self,
        db: &impl SecurityControlHost,
        tenant: &str,
        idempotency: &str,
    ) -> Result<ObjectSecurityAnchorRegistration> {
        let principal = self.config.entry(tenant)?.principal(self.digest, false)?;
        db.control_bind(
            &principal,
            &self.authority,
            idempotency,
            self.config.work_timeout_ms,
        )
    }
    pub fn bootstrap_tenant(
        &self,
        db: &Database,
        tenant: &str,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        self.bootstrap_for_host(db, tenant, work)
    }
    pub(super) fn bootstrap_for_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        let principal = self.config.entry(tenant)?.principal(self.digest, false)?;
        let source = self.source(db, &AtomicBool::new(false), work)?.source;
        activation::bootstrap_anchor(
            db,
            &ObjectSecurityAnchorBootstrapAuthority::for_host(db),
            &principal,
            &self.authority,
            source,
            work,
            self.config.work_timeout_ms,
        )?;
        Ok(())
    }
    pub fn publish_policy_file(
        &self,
        db: &Database,
        tenant: &str,
        path: &Path,
        options: ObjectPolicyFilePublishOptions<'_>,
        work: &mut ResourceBudget,
    ) -> Result<ManagedWriteResponse> {
        self.publish_file_for_host(db, tenant, path, options, work)
    }
    pub(super) fn publish_file_for_host(
        &self,
        db: &impl SecurityControlHost,
        tenant: &str,
        path: &Path,
        options: ObjectPolicyFilePublishOptions<'_>,
        work: &mut ResourceBudget,
    ) -> Result<ManagedWriteResponse> {
        let principal = self
            .config
            .entry(tenant)?
            .principal(self.digest, options.bootstrap)?;
        let _owner = db
            .anchor_resources()
            .governor
            .retained_memory()
            .reserve(config::CONFIG_OWNER_BYTES)
            .map_err(resource_error)?;
        let bytes = io::read(db, path, cognivium_policy::MAXIMUM_POLICY_BYTES, work)?;
        let document = String::from_utf8(bytes).map_err(|_| config::invalid_config())?;
        work.check_deadline().map_err(succession::work_error)?;
        let deadline_ms =
            (work.deadline().remaining().as_millis() as u64).min(self.config.work_timeout_ms);
        if deadline_ms == 0 {
            return Err(Error::DeadlineExceeded);
        }
        let receipt = db.control_publish_policy(
            &principal,
            options.idempotency_key,
            &ObjectPolicyPublishRequest {
                document,
                expected_generation: options.expected_generation,
                deadline_ms,
            },
        )?;
        work.check_deadline().map_err(succession::work_error)?;
        Ok(receipt)
    }
}
