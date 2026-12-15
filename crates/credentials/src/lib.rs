#![forbid(unsafe_code)]

use std::fmt;

pub const MIN_BEARER_BYTES: usize = 8;
pub const MAX_BEARER_BYTES: usize = 16_384;
pub const MAX_STATIC_KEY_BYTES: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialError {
    Length,
    Characters,
}

impl fmt::Display for CredentialError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Length => "credential length is outside its boundary",
            Self::Characters => "credential must contain token-safe ASCII bytes",
        })
    }
}

impl std::error::Error for CredentialError {}

/// Lexical validation only. This never authenticates, decodes, normalizes or
/// trims a credential. Callers must enforce the appropriate length boundary.
#[must_use]
pub fn valid_credential_bytes(value: &[u8]) -> bool {
    value.iter().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'+' | b'/')
    })
}

pub fn validate_bearer(value: &[u8]) -> Result<(), CredentialError> {
    validate_bounded(value, MAX_BEARER_BYTES)
}

pub fn validate_static_key(value: &[u8]) -> Result<(), CredentialError> {
    validate_bounded(value, MAX_STATIC_KEY_BYTES)
}

fn validate_bounded(value: &[u8], maximum: usize) -> Result<(), CredentialError> {
    if !(MIN_BEARER_BYTES..=maximum).contains(&value.len()) {
        return Err(CredentialError::Length);
    }
    if !valid_credential_bytes(value) {
        return Err(CredentialError::Characters);
    }
    Ok(())
}

/// A validated bearer whose formatting never reveals its contents. Exposing
/// bytes is explicit and intended only for the credential's target transport.
#[derive(Clone, PartialEq, Eq)]
pub struct BearerCredential(Box<str>);

impl BearerCredential {
    pub fn parse(value: &str) -> Result<Self, CredentialError> {
        validate_bearer(value.as_bytes())?;
        Ok(Self(value.into()))
    }

    pub fn from_owned(value: String) -> Result<Self, CredentialError> {
        validate_bearer(value.as_bytes())?;
        Ok(Self(value.into_boxed_str()))
    }

    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for BearerCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BearerCredential([REDACTED])")
    }
}

impl fmt::Display for BearerCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_cross_language_vectors_define_exact_bounds_and_lexical_rules() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../sdk/contract/v1-credentials.json"))
                .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let value = case["value"]
                .as_str()
                .unwrap()
                .repeat(case["repeat"].as_u64().unwrap_or(1) as usize);
            let expected = case["valid"].as_bool().unwrap();
            assert_eq!(
                validate_bearer(value.as_bytes()).is_ok(),
                expected,
                "{}",
                case["name"]
            );
            assert_eq!(BearerCredential::parse(&value).is_ok(), expected);
        }
    }

    #[test]
    fn owned_secret_redacts_all_formatting_and_static_key_limit_stays_distinct() {
        let token = BearerCredential::from_owned("private-token-123".into()).unwrap();
        assert_eq!(token.expose(), "private-token-123");
        assert_eq!(token.clone(), token);
        assert_eq!(format!("{token}"), "[REDACTED]");
        assert!(!format!("{token:?}").contains(token.expose()));
        assert!(validate_static_key(&[b'a'; 512]).is_ok());
        assert!(validate_static_key(&[b'a'; 513]).is_err());
        assert!(validate_bearer(&[0xff; 16]).is_err());
        let error = BearerCredential::parse("private=invalid").unwrap_err();
        assert!(!format!("{error:?} {error}").contains("private"));
    }
}
