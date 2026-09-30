use cognivium_soak_certification::{SoakPlan, WorkloadPlan};

use super::{MutationKind, TenantScope};
use crate::identity::hex;

const IDENTITY_DOMAIN: &[u8] = b"cognivium-soak-window-mutation-v1";

pub(super) fn derive(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    execution_sequence: u64,
    source_sequence: u64,
    ordinal: u32,
    kind: MutationKind,
    tenant: TenantScope,
) -> ([u8; 32], String) {
    let mut hasher = blake3::Hasher::new();
    hasher.update(IDENTITY_DOMAIN);
    hasher.update(&(workload.key.id.len() as u64).to_le_bytes());
    hasher.update(workload.key.id.as_bytes());
    hasher.update(&workload.key.major.to_le_bytes());
    hasher.update(&workload.key.minor.to_le_bytes());
    hasher.update(&plan.run_id);
    hasher.update(&plan.seed.to_le_bytes());
    hasher.update(&execution_sequence.to_le_bytes());
    hasher.update(&source_sequence.to_le_bytes());
    hasher.update(&ordinal.to_le_bytes());
    hasher.update(&[kind.tag()]);
    hasher.update(&tenant.tag().to_le_bytes());
    let digest = *hasher.finalize().as_bytes();
    let key = format!(
        "soak-v2-{}-{execution_sequence:020}-{}-{source_sequence:020}-{ordinal:010}",
        hex(&plan.run_id),
        kind.name(),
    );
    (digest, key)
}
