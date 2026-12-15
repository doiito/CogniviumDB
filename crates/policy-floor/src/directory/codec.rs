use super::*;
pub(super) const MARKER_BYTES: usize = 80;
pub(super) const HEAD_BYTES: usize = 240;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Head {
    pub revision: u64,
    pub state: AnchorState,
    pub digest: [u8; 32],
}
pub(super) fn key(tenant: &str) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"cognivium.security-anchor.tenant.v1\0");
    h.update(&(tenant.len() as u64).to_le_bytes());
    h.update(tenant.as_bytes());
    *h.finalize().as_bytes()
}
fn authority(value: &str) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"cognivium.security-anchor.authority.v1\0");
    h.update(&(value.len() as u64).to_le_bytes());
    h.update(value.as_bytes());
    *h.finalize().as_bytes()
}
fn digest(domain: &[u8], bytes: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(domain);
    h.update(bytes);
    *h.finalize().as_bytes()
}
pub(super) fn marker(name: &str) -> [u8; MARKER_BYTES] {
    let mut b = [0; MARKER_BYTES];
    b[..8].copy_from_slice(b"CGANCA01");
    b[8..10].copy_from_slice(&1_u16.to_le_bytes());
    b[16..48].copy_from_slice(&authority(name));
    let hash = digest(b"cognivium.security-anchor.authority-file.v1\0", &b[..48]);
    b[48..].copy_from_slice(&hash);
    b
}
pub(super) fn encode(
    name: &str,
    tenant: &str,
    revision: u64,
    state: AnchorState,
) -> Result<[u8; HEAD_BYTES]> {
    state.validate()?;
    if revision == 0 || !valid_identity(tenant) {
        return Err(AnchorError::InvalidSource);
    }
    let mut b = [0; HEAD_BYTES];
    b[..8].copy_from_slice(b"CGANCH01");
    b[8..10].copy_from_slice(&1_u16.to_le_bytes());
    b[16..48].copy_from_slice(&authority(name));
    b[48..80].copy_from_slice(&key(tenant));
    b[80..88].copy_from_slice(&revision.to_le_bytes());
    b[88..96].copy_from_slice(&state.policy_generation.to_le_bytes());
    b[96..128].copy_from_slice(&state.policy_digest);
    b[128..136].copy_from_slice(&state.security.generation.to_le_bytes());
    b[136..144].copy_from_slice(&state.security.commit_seq.to_le_bytes());
    b[144..176].copy_from_slice(&state.security.digest);
    b[176..208].copy_from_slice(&state.security.labels_root);
    let hash = digest(b"cognivium.security-anchor.head.v1\0", &b[..208]);
    b[208..].copy_from_slice(&hash);
    Ok(b)
}
pub(super) fn decode(name: &str, tenant: &str, b: &[u8]) -> Result<Head> {
    if b.len() != HEAD_BYTES
        || &b[..8] != b"CGANCH01"
        || b[8..10] != 1_u16.to_le_bytes()
        || b[10..16] != [0; 6]
        || b[16..48] != authority(name)
        || b[48..80] != key(tenant)
        || b[208..] != digest(b"cognivium.security-anchor.head.v1\0", &b[..208])
    {
        return Err(AnchorError::InvalidSource);
    }
    let n = |i| u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
    let head = Head {
        revision: n(80),
        state: AnchorState {
            policy_generation: n(88),
            policy_digest: b[96..128].try_into().unwrap(),
            security: SecurityChainState {
                generation: n(128),
                commit_seq: n(136),
                digest: b[144..176].try_into().unwrap(),
                labels_root: b[176..208].try_into().unwrap(),
            },
        },
        digest: b[208..].try_into().unwrap(),
    };
    head.state.validate()?;
    if head.revision == 0 {
        return Err(AnchorError::InvalidSource);
    }
    Ok(head)
}
pub(super) fn successor(old: Head, next: Head) -> Result<()> {
    if old == next {
        return Ok(());
    }
    let a = old.state;
    let b = next.state;
    if next.revision <= old.revision
        || b.policy_generation < a.policy_generation
        || (b.policy_generation == a.policy_generation && b.policy_digest != a.policy_digest)
        || b.security.generation < a.security.generation
        || (b.security.generation == a.security.generation && b.security != a.security)
        || (b.security.generation > a.security.generation
            && b.security.commit_seq <= a.security.commit_seq)
    {
        return Err(AnchorError::SuccessionRejected);
    }
    Ok(())
}
