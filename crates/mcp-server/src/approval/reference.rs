use std::{error::Error, fmt};

const PREFIX: &str = "cogap_";
const RANDOM_BYTES: usize = 32;
pub const APPROVAL_REFERENCE_BYTES: usize = PREFIX.len() + RANDOM_BYTES * 2;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ApprovalReference(Box<str>);

impl ApprovalReference {
    pub fn parse(value: &str) -> Result<Self, ApprovalReferenceError> {
        if value.len() != APPROVAL_REFERENCE_BYTES
            || !value.starts_with(PREFIX)
            || !value[PREFIX.len()..]
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            return Err(ApprovalReferenceError::Invalid);
        }
        Ok(Self(value.into()))
    }

    pub fn generate() -> Result<Self, ApprovalReferenceError> {
        let mut random = [0_u8; RANDOM_BYTES];
        getrandom::fill(&mut random).map_err(|_| ApprovalReferenceError::RandomUnavailable)?;
        let mut encoded = String::with_capacity(APPROVAL_REFERENCE_BYTES);
        encoded.push_str(PREFIX);
        encode_hex(&random, &mut encoded);
        Ok(Self(encoded.into_boxed_str()))
    }

    /// Explicit exposure is intended for the administrator grant workflow.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApprovalReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ApprovalReference([REDACTED])")
    }
}

impl fmt::Display for ApprovalReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalReferenceError {
    Invalid,
    RandomUnavailable,
}

impl fmt::Display for ApprovalReferenceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Invalid => "approval reference is invalid",
            Self::RandomUnavailable => "secure random source is unavailable",
        })
    }
}

impl Error for ApprovalReferenceError {}

fn encode_hex(bytes: &[u8], output: &mut String) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        output.push(char::from(HEX[(byte >> 4) as usize]));
        output.push(char::from(HEX[(byte & 0x0f) as usize]));
    }
}
