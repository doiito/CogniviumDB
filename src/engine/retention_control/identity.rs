//! Trusted caller identity; never deserializable from a request body.
use crate::{Error, Result};

pub struct RetentionManageScope {
    pub(super) subject: String,
    pub(super) digest: [u8; 32],
}

impl std::fmt::Debug for RetentionManageScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetentionManageScope { identity: redacted }")
    }
}

impl RetentionManageScope {
    pub(in crate::engine) fn subject(&self) -> &str {
        &self.subject
    }

    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        self.digest
    }

    pub fn new(subject: &str, policy_generation: u64, context: [u8; 32]) -> Result<Self> {
        if subject.is_empty()
            || subject.len() > 128
            || subject.trim() != subject
            || subject.bytes().any(|b| b.is_ascii_control())
            || policy_generation == 0
        {
            return Err(Error::InvalidInput(
                "retention management identity is invalid".into(),
            ));
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium-retention-manage-principal-v1\0");
        hash.update(&(subject.len() as u64).to_be_bytes());
        hash.update(subject.as_bytes());
        hash.update(&policy_generation.to_be_bytes());
        hash.update(&context);
        Ok(Self {
            subject: subject.to_owned(),
            digest: *hash.finalize().as_bytes(),
        })
    }
}
