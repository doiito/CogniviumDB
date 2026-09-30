use cognivium_soak_certification::{SoakPlan, WindowRequest, WorkloadPlan};

use crate::error::{AppError, Result};

const IDENTITY_DOMAIN: &[u8] = b"cognivium-soak-business-identity-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusinessIdentity {
    digest: [u8; 32],
    sequence: u64,
    ordinal: u32,
    tenant_ordinal: u16,
}

impl BusinessIdentity {
    pub fn ingest(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
        ordinal: u32,
    ) -> Result<Self> {
        Self::ingest_for_sequence(plan, workload, request.sequence, ordinal)
    }

    pub(crate) fn ingest_for_sequence(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        sequence: u64,
        ordinal: u32,
    ) -> Result<Self> {
        if ordinal >= workload.ingests_per_window {
            return Err(AppError::invalid(
                "ingest identity ordinal is outside the plan",
            ));
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(IDENTITY_DOMAIN);
        hasher.update(&plan.run_id);
        hasher.update(&plan.seed.to_le_bytes());
        hasher.update(&sequence.to_le_bytes());
        hasher.update(b"ingest");
        hasher.update(&ordinal.to_le_bytes());
        Ok(Self {
            digest: *hasher.finalize().as_bytes(),
            sequence,
            ordinal,
            tenant_ordinal: u16::try_from(ordinal % u32::from(workload.tenant_count))
                .expect("tenant modulus is u16"),
        })
    }

    pub fn tenant(&self) -> String {
        format!("soak-tenant-{:04}", self.tenant_ordinal)
    }

    pub fn idempotency_key(&self, run_id: [u8; 16]) -> String {
        format!(
            "soak-v1-{}-{:020}-ingest-{:010}",
            hex(&run_id),
            self.sequence,
            self.ordinal
        )
    }

    pub fn subject(&self) -> String {
        format!("urn:cognivium:soak:entity:{}", hex(&self.digest[..16]))
    }

    pub fn object(&self) -> String {
        format!("durable-object-{}", hex(&self.digest[16..24]))
    }

    pub fn token(&self) -> String {
        format!("soaktoken{}", hex(&self.digest[..12]))
    }

    pub fn evidence_uri(&self) -> String {
        format!("urn:cognivium:soak:evidence:{}", hex(&self.digest))
    }

    pub fn content_hash(&self) -> String {
        format!("blake3:{}", hex(&self.digest))
    }

    pub fn embedding(&self, dimensions: u16) -> Vec<f32> {
        let mut output = Vec::with_capacity(usize::from(dimensions));
        let mut block = 0_u32;
        while output.len() < usize::from(dimensions) {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"cognivium-soak-embedding-v1");
            hasher.update(&self.digest);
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

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

pub fn generation_name(sequence: u64) -> String {
    format!("window-{sequence:020}")
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[usize::from(byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_is_fixed_lowercase() {
        assert_eq!(hex(&[0, 1, 0xab, 0xff]), "0001abff");
    }
}
