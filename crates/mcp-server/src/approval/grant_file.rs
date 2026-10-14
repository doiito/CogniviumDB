use std::{collections::BTreeMap, error::Error, fmt, path::Path};

use cognivium_credentials::BearerCredential;
use serde::Deserialize;

use super::{
    ApprovalError, ApprovalErrorKind, ApprovalOperation, ApprovalProvider, ApprovalReference,
    ApprovalRequest, ApprovalRequestDigest, valid_deletion_id,
};

const SCHEMA: &str = "cognivium.mcp-approval-grants.v1";
const LABEL: &str = "MCP approval grant file";
pub const MAX_APPROVAL_GRANT_FILE_BYTES: u64 = 1024 * 1024;
const MAX_GRANT_JSON_DEPTH: usize = 8;
const MAX_GRANT_JSON_NODES: usize = 16_384;
const MAX_GRANTS: usize = 1_024;
const MAX_GRANT_LIFETIME_SECONDS: u64 = 3_600;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEnvelope {
    schema: String,
    grants: Vec<RawGrant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGrant {
    reference: String,
    tool: String,
    deletion_id: String,
    request_digest: String,
    not_before_unix_seconds: u64,
    expires_at_unix_seconds: u64,
    approval_bearer_token: String,
}

struct Grant {
    operation: ApprovalOperation,
    deletion_id: String,
    request_digest: ApprovalRequestDigest,
    not_before_unix_seconds: u64,
    expires_at_unix_seconds: u64,
    approval_bearer_token: BearerCredential,
}

impl fmt::Debug for Grant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Grant")
            .field("operation", &self.operation)
            .field("private_fields", &"redacted")
            .finish()
    }
}

pub struct GrantFileApprovalProvider {
    grants: BTreeMap<ApprovalReference, Grant>,
}

impl GrantFileApprovalProvider {
    pub fn from_private_file(path: &Path) -> Result<Self, ApprovalConfigurationError> {
        let snapshot = cognivium_private_file::read_private_json_configuration(
            path,
            LABEL,
            MAX_APPROVAL_GRANT_FILE_BYTES,
        )
        .map_err(|_| ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Source))?;
        Self::from_json(snapshot.text.as_bytes())
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, ApprovalConfigurationError> {
        if bytes.is_empty()
            || bytes.len() > MAX_APPROVAL_GRANT_FILE_BYTES as usize
            || bytes.starts_with(&[0xef, 0xbb, 0xbf])
        {
            return Err(ApprovalConfigurationError::new(
                ApprovalConfigurationErrorKind::Json,
            ));
        }
        crate::json_frame::validate_json_bytes(bytes, MAX_GRANT_JSON_DEPTH, MAX_GRANT_JSON_NODES)
            .map_err(|_| ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Json))?;
        let envelope: RawEnvelope = serde_json::from_slice(bytes)
            .map_err(|_| ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Schema))?;
        if envelope.schema != SCHEMA || envelope.grants.is_empty() {
            return Err(ApprovalConfigurationError::new(
                ApprovalConfigurationErrorKind::Schema,
            ));
        }
        if envelope.grants.len() > MAX_GRANTS {
            return Err(ApprovalConfigurationError::new(
                ApprovalConfigurationErrorKind::Limit,
            ));
        }
        let mut grants = BTreeMap::new();
        for raw in envelope.grants {
            let reference = ApprovalReference::parse(&raw.reference).map_err(|_| {
                ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Grant)
            })?;
            let operation = ApprovalOperation::from_tool_name(&raw.tool).ok_or_else(|| {
                ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Grant)
            })?;
            if !valid_deletion_id(&raw.deletion_id)
                || raw.not_before_unix_seconds >= raw.expires_at_unix_seconds
                || raw
                    .expires_at_unix_seconds
                    .checked_sub(raw.not_before_unix_seconds)
                    .is_none_or(|lifetime| lifetime > MAX_GRANT_LIFETIME_SECONDS)
            {
                return Err(ApprovalConfigurationError::new(
                    ApprovalConfigurationErrorKind::Grant,
                ));
            }
            let request_digest =
                ApprovalRequestDigest::parse(&raw.request_digest).map_err(|_| {
                    ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Grant)
                })?;
            let approval_bearer_token = BearerCredential::from_owned(raw.approval_bearer_token)
                .map_err(|_| {
                    ApprovalConfigurationError::new(ApprovalConfigurationErrorKind::Grant)
                })?;
            let grant = Grant {
                operation,
                deletion_id: raw.deletion_id,
                request_digest,
                not_before_unix_seconds: raw.not_before_unix_seconds,
                expires_at_unix_seconds: raw.expires_at_unix_seconds,
                approval_bearer_token,
            };
            if grants.insert(reference, grant).is_some() {
                return Err(ApprovalConfigurationError::new(
                    ApprovalConfigurationErrorKind::DuplicateReference,
                ));
            }
        }
        Ok(Self { grants })
    }

    pub fn grant_count(&self) -> usize {
        self.grants.len()
    }

    pub fn operation_count(&self, operation: ApprovalOperation) -> usize {
        self.grants
            .values()
            .filter(|grant| grant.operation == operation)
            .count()
    }
}

impl ApprovalProvider for GrantFileApprovalProvider {
    fn resolve(&self, request: &ApprovalRequest<'_>) -> Result<BearerCredential, ApprovalError> {
        let grant = self
            .grants
            .get(request.approval_reference)
            .ok_or_else(|| ApprovalError::new(ApprovalErrorKind::Denied))?;
        if request.operation != grant.operation
            || request.deletion_id != grant.deletion_id
            || request.request_digest != grant.request_digest
            || request.now_unix_seconds < grant.not_before_unix_seconds
            || request.now_unix_seconds >= grant.expires_at_unix_seconds
        {
            return Err(ApprovalError::new(ApprovalErrorKind::Denied));
        }
        Ok(grant.approval_bearer_token.clone())
    }
}

impl fmt::Debug for GrantFileApprovalProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrantFileApprovalProvider")
            .field("grant_count", &self.grants.len())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalConfigurationErrorKind {
    Source,
    Json,
    Schema,
    Limit,
    Grant,
    DuplicateReference,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApprovalConfigurationError {
    kind: ApprovalConfigurationErrorKind,
}

impl ApprovalConfigurationError {
    const fn new(kind: ApprovalConfigurationErrorKind) -> Self {
        Self { kind }
    }

    pub const fn kind(&self) -> ApprovalConfigurationErrorKind {
        self.kind
    }
}

impl fmt::Display for ApprovalConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            ApprovalConfigurationErrorKind::Source => "approval grant source is not private",
            ApprovalConfigurationErrorKind::Json => "approval grant JSON is invalid or ambiguous",
            ApprovalConfigurationErrorKind::Schema => "approval grant schema is invalid",
            ApprovalConfigurationErrorKind::Limit => "approval grant limit is exceeded",
            ApprovalConfigurationErrorKind::Grant => "approval grant record is invalid",
            ApprovalConfigurationErrorKind::DuplicateReference => {
                "approval grant reference is duplicated"
            }
        })
    }
}

impl Error for ApprovalConfigurationError {}
