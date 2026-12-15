use super::*;

/// Issued only by a trusted embedding/authentication adapter. Deliberately not
/// deserializable: no request body can assert the audit subject or bootstrap.
pub struct ObjectPolicyPrincipal {
    pub(super) tenant: String,
    pub(super) subject: String,
    pub(super) identity_generation: u64,
    pub(super) context_digest: Digest,
    pub(super) bootstrap: bool,
    pub(super) agent: Option<String>,
    pub(super) purpose: Option<String>,
    pub(super) workspace: Option<String>,
}

/// Constraints from the same authenticated request; adapters must not clear
/// them when converting a purpose/workspace-constrained capability.
pub struct ObjectPolicyRequestScope<'a> {
    pub agent: Option<&'a str>,
    pub purpose: Option<&'a str>,
    pub workspace: Option<&'a str>,
}

impl std::fmt::Debug for ObjectPolicyRequestScope<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectPolicyRequestScope")
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ObjectPolicyPrincipal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectPolicyPrincipal")
            .field("identity_generation", &self.identity_generation)
            .finish_non_exhaustive()
    }
}

impl ObjectPolicyPrincipal {
    pub(in crate::engine) fn tenant(&self) -> &str {
        &self.tenant
    }

    pub(in crate::engine) fn workspace_scoped(&self) -> bool {
        self.workspace.is_some()
    }

    pub(in crate::engine) fn bootstrap_unscoped(&self) -> bool {
        self.bootstrap && self.workspace.is_none()
    }

    pub fn authenticated(
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        scope: ObjectPolicyRequestScope<'_>,
    ) -> Result<Self> {
        Self::new(
            tenant,
            subject,
            identity_generation,
            context_digest,
            false,
            scope,
        )
    }

    /// Explicit local/operator bootstrap capability, usable only before the
    /// tenant's first policy. It never overrides an existing policy decision.
    pub fn bootstrap(
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        scope: ObjectPolicyRequestScope<'_>,
    ) -> Result<Self> {
        Self::new(
            tenant,
            subject,
            identity_generation,
            context_digest,
            true,
            scope,
        )
    }

    fn new(
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        bootstrap: bool,
        scope: ObjectPolicyRequestScope<'_>,
    ) -> Result<Self> {
        for value in [tenant, subject] {
            if !validation::valid_identity(value) {
                return Err(Error::InvalidInput(
                    "object-policy principal identity is invalid".into(),
                ));
            }
        }
        if identity_generation == 0 || context_digest == [0; 32] {
            return Err(Error::InvalidInput(
                "object-policy principal requires identity generation and bound context".into(),
            ));
        }
        if [scope.agent, scope.purpose, scope.workspace]
            .into_iter()
            .flatten()
            .any(|v| !validation::valid_identity(v))
        {
            return Err(Error::InvalidInput(
                "object-policy request scope is invalid".into(),
            ));
        }
        Ok(Self {
            tenant: tenant.into(),
            subject: subject.into(),
            identity_generation,
            context_digest: Digest::from_blake3_bytes(context_digest),
            bootstrap,
            agent: scope.agent.map(str::to_owned),
            purpose: scope.purpose.map(str::to_owned),
            workspace: scope.workspace.map(str::to_owned),
        })
    }
}
