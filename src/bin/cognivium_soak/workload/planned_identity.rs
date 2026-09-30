use crate::error::{AppError, Result};
use crate::identity::hex;
use crate::window_program::{PlannedMutation, TenantScope};

#[derive(Debug, Clone, Copy)]
pub(super) struct PlannedIdentity<'a> {
    mutation: &'a PlannedMutation,
}

impl<'a> PlannedIdentity<'a> {
    pub(super) const fn new(mutation: &'a PlannedMutation) -> Self {
        Self { mutation }
    }

    pub(super) fn tenant(self) -> Result<String> {
        match self.mutation.tenant {
            TenantScope::Business(ordinal) => Ok(format!("soak-tenant-{ordinal:04}")),
            TenantScope::System => Err(AppError::corrupt(
                "business mutation unexpectedly uses the system tenant",
            )),
        }
    }

    pub(super) fn stable_id(self, domain: &str) -> String {
        format!(
            "cv:soak:{domain}:{}",
            hex(&self.mutation.identity_digest[..16])
        )
    }

    pub(super) fn urn(self, domain: &str) -> String {
        format!(
            "urn:cognivium:soak:{domain}:{}",
            hex(&self.mutation.identity_digest)
        )
    }

    pub(super) fn token(self) -> String {
        format!("soaktoken{}", hex(&self.mutation.identity_digest[..12]))
    }

    pub(super) fn digest(self) -> String {
        format!("blake3:{}", hex(&self.mutation.identity_digest))
    }

    pub(super) fn embedding(self, dimensions: u16) -> Vec<f32> {
        let mut output = Vec::with_capacity(usize::from(dimensions));
        let mut block = 0_u32;
        while output.len() < usize::from(dimensions) {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"cognivium-soak-planned-embedding-v1");
            hasher.update(&self.mutation.identity_digest);
            hasher.update(&block.to_le_bytes());
            let digest = hasher.finalize();
            for chunk in digest.as_bytes().as_chunks::<4>().0 {
                if output.len() == usize::from(dimensions) {
                    break;
                }
                let raw = u32::from_le_bytes(*chunk);
                let unit = raw as f64 / u32::MAX as f64;
                output.push((unit.mul_add(2.0, -1.0)) as f32);
            }
            block = block.wrapping_add(1);
        }
        output
    }
}
