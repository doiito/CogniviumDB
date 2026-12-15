use crate::ClientError;

const MAX_CONTEXT_BYTES: usize = 256;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestContext {
    purpose: Option<String>,
    workspace: Option<String>,
}

impl RequestContext {
    #[must_use]
    pub fn purpose(mut self, value: impl Into<String>) -> Self {
        self.purpose = Some(value.into());
        self
    }

    #[must_use]
    pub fn workspace(mut self, value: impl Into<String>) -> Self {
        self.workspace = Some(value.into());
        self
    }

    #[must_use]
    pub fn purpose_value(&self) -> Option<&str> {
        self.purpose.as_deref()
    }

    #[must_use]
    pub fn workspace_value(&self) -> Option<&str> {
        self.workspace.as_deref()
    }

    pub(crate) fn validate(&self, protocol: &str) -> Result<(), ClientError> {
        validate_request_context(protocol, "purpose", self.purpose_value())?;
        validate_request_context(protocol, "workspace", self.workspace_value())
    }
}

pub(crate) fn validate_request_context(
    protocol: &str,
    name: &str,
    value: Option<&str>,
) -> Result<(), ClientError> {
    if let Some(value) = value
        && (value.is_empty()
            || value.len() > MAX_CONTEXT_BYTES
            || !value.is_ascii()
            || value.trim() != value
            || value.bytes().any(|byte| byte.is_ascii_control()))
    {
        return Err(ClientError::request(format!(
            "{protocol} {name} must be bounded canonical ASCII"
        )));
    }
    Ok(())
}
