use super::*;

#[derive(Debug, Clone, Copy)]
pub struct ObjectLabelCapabilities {
    pub read: bool,
    pub manage: bool,
}

pub struct ObjectLabelRequestScope<'a> {
    pub context: ObjectPolicyRequestScope<'a>,
    pub constraints: ObjectLabelConstraints,
    pub expires_at: Deadline,
}
impl std::fmt::Debug for ObjectLabelRequestScope<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectLabelRequestScope")
            .finish_non_exhaustive()
    }
}

impl ObjectLabelConstraints {
    pub(super) fn validate(&self) -> Result<()> {
        if self.targets.as_ref().is_some_and(|targets| {
            targets.len() > 256
                || targets.iter().any(|x| body::validate_target(x).is_err())
                || targets.windows(2).any(|x| x[0] >= x[1])
        }) || [&self.sources, &self.classifications]
            .into_iter()
            .flatten()
            .any(|set| set.len() > 32 || set.iter().any(|x| !body::valid(x)))
        {
            return Err(Error::InvalidInput(
                "label capability constraints are invalid or excessive".into(),
            ));
        }
        Ok(())
    }
    pub(super) fn permits_target(&self, target: &ObjectLabelTarget) -> bool {
        self.targets
            .as_ref()
            .is_none_or(|v| v.binary_search(target).is_ok())
    }
    pub(super) fn permits_metadata(&self, value: &ObjectLabelMetadata) -> bool {
        self.sources
            .as_ref()
            .is_none_or(|v| value.source.as_ref().is_some_and(|x| v.contains(x)))
            && self
                .classifications
                .as_ref()
                .is_none_or(|v| value.classification.as_ref().is_some_and(|x| v.contains(x)))
    }
}

/// Only a trusted authentication/embedding adapter issues this capability.
/// None of these fields are deserializable from a request body.
pub struct ObjectLabelPrincipal {
    pub(super) tenant: String,
    pub(super) subject: String,
    pub(super) identity_generation: u64,
    pub(super) context_digest: [u8; 32],
    pub(super) capabilities: ObjectLabelCapabilities,
    pub(super) bootstrap: bool,
    pub(super) agent: Option<String>,
    pub(super) purpose: Option<String>,
    pub(super) workspace: Option<String>,
    pub(super) constraints: ObjectLabelConstraints,
    expires_at: Deadline,
}
impl std::fmt::Debug for ObjectLabelPrincipal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectLabelPrincipal")
            .field("identity_generation", &self.identity_generation)
            .finish_non_exhaustive()
    }
}
impl ObjectLabelPrincipal {
    pub fn authenticated(
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        capabilities: ObjectLabelCapabilities,
        scope: ObjectLabelRequestScope<'_>,
    ) -> Result<Self> {
        Self::new(
            tenant,
            subject,
            identity_generation,
            context_digest,
            capabilities,
            scope,
            false,
        )
    }
    pub fn bootstrap(
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        scope: ObjectLabelRequestScope<'_>,
    ) -> Result<Self> {
        Self::new(
            tenant,
            subject,
            identity_generation,
            context_digest,
            ObjectLabelCapabilities {
                read: true,
                manage: true,
            },
            scope,
            true,
        )
    }
    fn new(
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        capabilities: ObjectLabelCapabilities,
        scope: ObjectLabelRequestScope<'_>,
        bootstrap: bool,
    ) -> Result<Self> {
        let ObjectLabelRequestScope {
            context: scope,
            mut constraints,
            expires_at,
        } = scope;
        if let Some(targets) = &mut constraints.targets {
            if targets.len() > 256 {
                return Err(Error::InvalidInput(
                    "label target scope exceeds 256 identities".into(),
                ));
            }
            targets.sort();
            targets.dedup();
        }
        constraints.validate()?;
        if !body::valid(tenant)
            || !body::valid(subject)
            || identity_generation == 0
            || context_digest == [0; 32]
            || [scope.agent, scope.purpose, scope.workspace]
                .into_iter()
                .flatten()
                .any(|x| !body::valid(x))
            || (bootstrap && scope.workspace.is_some())
            || expires_at.remaining() == Duration::MAX
            || expires_at.check().is_err()
        {
            return Err(Error::InvalidInput(
                "trusted label principal identity or scope is invalid".into(),
            ));
        }
        Ok(Self {
            tenant: tenant.into(),
            subject: subject.into(),
            identity_generation,
            context_digest,
            capabilities,
            bootstrap,
            agent: scope.agent.map(str::to_owned),
            purpose: scope.purpose.map(str::to_owned),
            workspace: scope.workspace.map(str::to_owned),
            constraints,
            expires_at,
        })
    }
    pub(super) fn authorize(
        &self,
        policy: &object_policy::ObjectPolicyLease,
        target: &ObjectLabelTarget,
        old: Option<&StoredObjectLabels>,
        action: &str,
        deadline: Deadline,
    ) -> Result<()> {
        check_deadline(deadline)?;
        if !self.constraints.permits_target(target)
            || old.is_some_and(|v| !self.constraints.permits_metadata(&v.metadata))
        {
            return Err(Error::Forbidden);
        }
        if (action == READ_ACTION && !self.capabilities.read)
            || (action == MANAGE_ACTION && !self.capabilities.manage)
            || (old.is_none() && (!self.bootstrap || self.workspace.is_some()))
        {
            return Err(Error::Forbidden);
        }
        let labels = BTreeMap::new();
        let resource = ResourceView {
            tenant: &self.tenant,
            id: &target.id,
            kind: target.kind,
            workspace: old.and_then(|v| v.metadata.workspace.as_deref()),
            owner: old.and_then(|v| v.metadata.owner.as_deref()),
            classification: old
                .and_then(|v| v.metadata.classification.as_deref())
                .or(old.is_none().then_some("unlabeled")),
            source: old
                .and_then(|v| v.metadata.source.as_deref())
                .or(old.is_none().then_some("database-authority")),
            labels: old.map_or(&labels, |v| &v.metadata.labels),
        };
        let capabilities = BTreeSet::from([action.to_owned()]);
        let request = cognivium_policy::RequestContext {
            tenant: &self.tenant,
            subject: &self.subject,
            agent: self.agent.as_deref(),
            purpose: self.purpose.as_deref(),
            workspace: self.workspace.as_deref(),
            action,
            capabilities: &capabilities,
            policy_generation: policy.generation(),
        };
        policy.authorize_label_management(&request, &resource, deadline)
    }

    pub(super) fn deadline(&self, requested: Deadline) -> Result<Deadline> {
        self.expires_at.check().map_err(|_| Error::Forbidden)?;
        Ok(requested.min(self.expires_at))
    }
}
