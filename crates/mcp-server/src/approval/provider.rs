use std::{error::Error, fmt, sync::Arc};

use cognivium_credentials::BearerCredential;

use crate::admission::RequestGovernor;

use super::{
    ApprovalReference, ApprovalRequestDigest, DELETION_HOLD_ESTABLISH_TOOL,
    DELETION_HOLD_RELEASE_TOOL,
};

pub const MAX_CONCURRENT_APPROVAL_RESOLVES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ApprovalOperation {
    DeletionHoldEstablish,
    DeletionHoldRelease,
}

impl ApprovalOperation {
    pub const fn tool_name(self) -> &'static str {
        match self {
            Self::DeletionHoldEstablish => DELETION_HOLD_ESTABLISH_TOOL,
            Self::DeletionHoldRelease => DELETION_HOLD_RELEASE_TOOL,
        }
    }

    pub fn from_tool_name(name: &str) -> Option<Self> {
        match name {
            DELETION_HOLD_ESTABLISH_TOOL => Some(Self::DeletionHoldEstablish),
            DELETION_HOLD_RELEASE_TOOL => Some(Self::DeletionHoldRelease),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct ApprovalRequest<'a> {
    pub operation: ApprovalOperation,
    pub deletion_id: &'a str,
    pub request_digest: ApprovalRequestDigest,
    pub approval_reference: &'a ApprovalReference,
    pub now_unix_seconds: u64,
}

pub trait ApprovalProvider: fmt::Debug + Send + Sync + 'static {
    fn resolve(&self, request: &ApprovalRequest<'_>) -> Result<BearerCredential, ApprovalError>;
}

#[derive(Debug, Default)]
pub struct DenyApprovalProvider;

impl ApprovalProvider for DenyApprovalProvider {
    fn resolve(&self, _request: &ApprovalRequest<'_>) -> Result<BearerCredential, ApprovalError> {
        Err(ApprovalError::new(ApprovalErrorKind::Denied))
    }
}

#[derive(Clone)]
pub struct ApprovalBroker {
    provider: Arc<dyn ApprovalProvider>,
    governor: RequestGovernor,
}

impl ApprovalBroker {
    pub fn new(
        provider: Arc<dyn ApprovalProvider>,
        maximum_concurrent_resolves: usize,
    ) -> Result<Self, ApprovalError> {
        if !(1..=MAX_CONCURRENT_APPROVAL_RESOLVES).contains(&maximum_concurrent_resolves) {
            return Err(ApprovalError::new(ApprovalErrorKind::InvalidRequest));
        }
        Ok(Self {
            provider,
            governor: RequestGovernor::new(maximum_concurrent_resolves),
        })
    }

    pub fn deny() -> Self {
        Self::new(Arc::new(DenyApprovalProvider), 1)
            .expect("one approval resolve is always a valid boundary")
    }

    pub fn resolve(
        &self,
        request: &ApprovalRequest<'_>,
    ) -> Result<BearerCredential, ApprovalError> {
        let _permit = self
            .governor
            .try_admit()
            .map_err(|_| ApprovalError::new(ApprovalErrorKind::Busy))?;
        self.provider.resolve(request)
    }
}

impl Default for ApprovalBroker {
    fn default() -> Self {
        Self::deny()
    }
}

impl fmt::Debug for ApprovalBroker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApprovalBroker")
            .field("provider", &self.provider)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalErrorKind {
    InvalidRequest,
    Denied,
    Busy,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApprovalError {
    kind: ApprovalErrorKind,
}

impl ApprovalError {
    pub const fn new(kind: ApprovalErrorKind) -> Self {
        Self { kind }
    }

    pub const fn kind(&self) -> ApprovalErrorKind {
        self.kind
    }
}

impl fmt::Display for ApprovalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            ApprovalErrorKind::InvalidRequest => "approval request is invalid",
            ApprovalErrorKind::Denied => "approval request was denied",
            ApprovalErrorKind::Busy => "approval resolver is busy",
            ApprovalErrorKind::Unavailable => "approval resolver is unavailable",
        })
    }
}

impl Error for ApprovalError {}
