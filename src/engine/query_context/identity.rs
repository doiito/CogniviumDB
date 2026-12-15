use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

/// The embedding authenticates credentials before issuing a principal. This
/// issuer is an explicit trusted-host boundary, never a request-body decoder.
pub trait QueryIdentityVerifier: std::fmt::Debug + Send + Sync + 'static {
    /// Revalidate the original authenticated identity without renewing its deadline.
    /// Implementations must use bounded local state and must not acquire database locks.
    fn verify(&self, deadline: Deadline) -> Result<()>;
}

#[derive(Debug)]
pub struct QueryIdentityAuthority {
    epoch: AtomicU64,
    verifier: Option<Arc<dyn QueryIdentityVerifier>>,
}
impl QueryIdentityAuthority {
    pub fn trusted_host() -> Arc<Self> {
        Arc::new(Self {
            epoch: AtomicU64::new(1),
            verifier: None,
        })
    }
    pub fn with_verifier(verifier: Arc<dyn QueryIdentityVerifier>) -> Arc<Self> {
        Arc::new(Self {
            epoch: AtomicU64::new(1),
            verifier: Some(verifier),
        })
    }
    pub fn invalidate(&self) -> bool {
        self.epoch
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                (epoch & 1 == 1).then(|| epoch.checked_add(1).unwrap_or(0))
            })
            .is_ok()
    }
    pub fn recover(&self) -> bool {
        self.epoch
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                (epoch != 0 && epoch & 1 == 0)
                    .then(|| epoch.checked_add(1))
                    .flatten()
            })
            .is_ok()
    }
    pub fn issue(
        self: &Arc<Self>,
        tenant: &str,
        subject: &str,
        identity_generation: u64,
        context_digest: [u8; 32],
        grant: QueryIdentityGrant,
    ) -> Result<SecurityQueryPrincipal> {
        let valid = |s: &str| {
            !s.is_empty() && s.len() <= 256 && s.trim() == s && !s.chars().any(char::is_control)
        };
        if !valid(tenant)
            || !valid(subject)
            || identity_generation == 0
            || context_digest == [0; 32]
            || [&grant.agent, &grant.purpose, &grant.workspace]
                .into_iter()
                .flatten()
                .any(|s| !valid(s))
            || grant.capabilities.len() > 32
            || grant.capabilities.iter().any(|s| {
                s.is_empty()
                    || s.len() > 64
                    || s.starts_with("security.")
                    || !s
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c == b'.' || c == b'_')
            })
            || [&grant.sources, &grant.classifications]
                .into_iter()
                .flatten()
                .any(|set| set.len() > 32 || set.iter().any(|s| !valid(s)))
            || grant.targets.as_ref().is_some_and(|targets| {
                targets.len() > 256
                    || targets.windows(2).any(|pair| pair[0] >= pair[1])
                    || targets.iter().any(|target| {
                        target.kind == ObjectKind::SecurityPolicy || !valid(&target.id)
                    })
            })
        {
            return Err(Error::InvalidInput(
                "query identity grant is invalid or excessive".into(),
            ));
        }
        // Normalize caller-owned capacities before adopting the bounded grant.
        let strings = |set: &BTreeSet<String>| set.iter().map(|s| s.as_str().to_owned()).collect();
        let grant = QueryIdentityGrant {
            capabilities: strings(&grant.capabilities),
            agent: grant.agent.as_deref().map(str::to_owned),
            purpose: grant.purpose.as_deref().map(str::to_owned),
            workspace: grant.workspace.as_deref().map(str::to_owned),
            sources: grant.sources.as_ref().map(strings),
            classifications: grant.classifications.as_ref().map(strings),
            targets: grant.targets.as_ref().map(|targets| {
                targets
                    .iter()
                    .map(|target| ObjectLabelTarget {
                        kind: target.kind,
                        id: target.id.as_str().to_owned(),
                    })
                    .collect()
            }),
            expires_at: grant.expires_at,
        };
        let epoch = self.epoch.load(Ordering::Acquire);
        let principal = SecurityQueryPrincipal {
            tenant: tenant.into(),
            subject: subject.into(),
            identity_generation,
            context_digest,
            grant,
            issuer: self.clone(),
            epoch,
        };
        principal.check()?;
        Ok(principal)
    }
}

pub struct QueryIdentityGrant {
    pub capabilities: BTreeSet<String>,
    pub agent: Option<String>,
    pub purpose: Option<String>,
    pub workspace: Option<String>,
    pub sources: Option<BTreeSet<String>>,
    pub classifications: Option<BTreeSet<String>>,
    pub targets: Option<Vec<ObjectLabelTarget>>,
    pub expires_at: Deadline,
}
pub struct SecurityQueryPrincipal {
    pub(super) tenant: String,
    pub(super) subject: String,
    pub(super) identity_generation: u64,
    pub(super) context_digest: [u8; 32],
    pub(super) grant: QueryIdentityGrant,
    issuer: Arc<QueryIdentityAuthority>,
    epoch: u64,
}
impl SecurityQueryPrincipal {
    pub(in crate::engine) fn check(&self) -> Result<()> {
        self.grant
            .expires_at
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        if self.epoch == 0
            || self.epoch & 1 == 0
            || self.issuer.epoch.load(Ordering::Acquire) != self.epoch
        {
            return Err(Error::Forbidden);
        }
        if let Some(verifier) = &self.issuer.verifier
            && let Err(error) = verifier.verify(self.grant.expires_at)
        {
            self.issuer.invalidate();
            return Err(error);
        }
        self.grant
            .expires_at
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        if self.issuer.epoch.load(Ordering::Acquire) != self.epoch {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub(in crate::engine) fn tenant(&self) -> &str {
        &self.tenant
    }

    pub(in crate::engine) fn subject(&self) -> &str {
        &self.subject
    }

    pub(in crate::engine) fn identity_generation(&self) -> u64 {
        self.identity_generation
    }

    pub(in crate::engine) fn context_digest(&self) -> &[u8; 32] {
        &self.context_digest
    }

    pub(in crate::engine) fn purpose(&self) -> Option<&str> {
        self.grant.purpose.as_deref()
    }

    pub(in crate::engine) fn workspace(&self) -> Option<&str> {
        self.grant.workspace.as_deref()
    }

    pub(in crate::engine) fn expires_at(&self) -> Deadline {
        self.grant.expires_at
    }

    pub(in crate::engine) fn require_resource_write(&self) -> Result<()> {
        self.check()?;
        if !self.grant.capabilities.contains("resource.write") {
            return Err(Error::Forbidden);
        }
        self.check()
    }

    pub(in crate::engine) fn authorize_resource_write(
        &self,
        target: &ObjectLabelTarget,
        metadata: &ObjectLabelMetadata,
    ) -> Result<()> {
        self.check()?;
        self.require_resource_write()?;
        if self
            .grant
            .targets
            .as_ref()
            .is_some_and(|targets| targets.binary_search(target).is_err())
            || self.grant.sources.as_ref().is_some_and(|sources| {
                metadata
                    .source
                    .as_ref()
                    .is_none_or(|source| !sources.contains(source))
            })
            || self
                .grant
                .classifications
                .as_ref()
                .is_some_and(|classifications| {
                    metadata
                        .classification
                        .as_ref()
                        .is_none_or(|classification| !classifications.contains(classification))
                })
            || metadata.workspace.as_deref() != self.grant.workspace.as_deref()
        {
            return Err(Error::Forbidden);
        }
        self.check()
    }
}
impl std::fmt::Debug for QueryIdentityGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryIdentityGrant").finish_non_exhaustive()
    }
}
impl std::fmt::Debug for SecurityQueryPrincipal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityQueryPrincipal")
            .field("identity_generation", &self.identity_generation)
            .finish_non_exhaustive()
    }
}
