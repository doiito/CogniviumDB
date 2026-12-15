use super::*;
use cognivium_external_sort::SortRecord;
pub(super) const ROW_BYTES: usize = 276;
const MAGIC: &[u8; 8] = b"CGSSP001";
#[derive(Debug, Clone, Copy)]
pub(super) struct Row {
    pub current: SecurityChainState,
    pub step: SecurityChainStep,
    pub policy_generation: u64,
    pub next: [u8; 32],
}
fn tenant_key(tenant: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-spool.tenant.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    *hash.finalize().as_bytes()
}
fn encode_state(bytes: &mut [u8], state: SecurityChainState) {
    bytes[..8].copy_from_slice(&state.generation.to_le_bytes());
    bytes[8..16].copy_from_slice(&state.commit_seq.to_le_bytes());
    bytes[16..48].copy_from_slice(&state.digest);
    bytes[48..80].copy_from_slice(&state.labels_root);
}
fn state(bytes: &[u8]) -> SecurityChainState {
    SecurityChainState {
        generation: u64::from_le_bytes(bytes[..8].try_into().expect("fixed generation")),
        commit_seq: u64::from_le_bytes(bytes[8..16].try_into().expect("fixed commit")),
        digest: bytes[16..48].try_into().expect("fixed digest"),
        labels_root: bytes[48..80].try_into().expect("fixed root"),
    }
}
fn bytes(tenant: &str, row: Row) -> [u8; ROW_BYTES] {
    let mut b = [0; ROW_BYTES];
    b[..8].copy_from_slice(MAGIC);
    b[8..10].copy_from_slice(&1_u16.to_le_bytes());
    b[16..48].copy_from_slice(&tenant_key(tenant));
    encode_state(&mut b[48..128], row.current);
    b[128..136].copy_from_slice(&row.step.commit_seq.to_le_bytes());
    b[136..168].copy_from_slice(&row.step.policy_digest);
    b[168..200].copy_from_slice(&row.step.labels_root);
    b[200..232].copy_from_slice(&row.step.record_fingerprint);
    b[232..240].copy_from_slice(&row.policy_generation.to_le_bytes());
    b[240..272].copy_from_slice(&row.next);
    let crc = cognivium_common::checksum::hash(&b[..272]);
    b[272..].copy_from_slice(&crc.to_le_bytes());
    b
}
fn hash(tenant: &str, bytes: &[u8]) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-spool.row.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    hash.update(&bytes[..272]);
    *hash.finalize().as_bytes()
}
pub(super) fn terminal(tenant: &str, target: SecurityChainState) -> [u8; 32] {
    let mut b = [0; 80];
    encode_state(&mut b, target);
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-spool.end.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    hash.update(&b);
    *hash.finalize().as_bytes()
}
pub(super) fn encode(tenant: &str, row: Row) -> Result<(SortRecord, [u8; 32])> {
    let b = bytes(tenant, row);
    let commitment = hash(tenant, &b);
    let record = SortRecord::new(row.current.generation.to_be_bytes().to_vec(), b.to_vec())
        .map_err(spool_error)?;
    Ok((record, commitment))
}
pub(super) fn decode(
    tenant: &str,
    record: &SortRecord,
    expected: [u8; 32],
    previous: SecurityChainState,
) -> Result<Row> {
    let b = record.value();
    if b.len() != ROW_BYTES
        || record.key().len() != 8
        || &b[..8] != MAGIC
        || b[8..10] != 1_u16.to_le_bytes()
        || b[10..16] != [0; 6]
        || b[16..48] != tenant_key(tenant)
        || cognivium_common::checksum::hash(&b[..272])
            != u32::from_le_bytes(b[272..].try_into().expect("fixed CRC"))
        || hash(tenant, b) != expected
    {
        return Err(rejected(
            "spool row differs from its native history commitment",
        ));
    }
    let current = state(&b[48..128]);
    let step = SecurityChainStep {
        commit_seq: u64::from_le_bytes(b[128..136].try_into().expect("fixed sequence")),
        policy_digest: b[136..168].try_into().expect("fixed policy"),
        labels_root: b[168..200].try_into().expect("fixed root"),
        record_fingerprint: b[200..232].try_into().expect("fixed fingerprint"),
    };
    let generation = u64::from_le_bytes(b[232..240].try_into().expect("fixed policy generation"));
    if generation == 0
        || record.key() != current.generation.to_be_bytes()
        || advance_security_chain(Some(previous), tenant, step).map_err(succession_error)?
            != current
    {
        return Err(rejected("spool order or security successor differs"));
    }
    Ok(Row {
        current,
        step,
        policy_generation: generation,
        next: b[240..272].try_into().expect("fixed next hash"),
    })
}
