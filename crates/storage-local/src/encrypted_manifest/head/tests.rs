use cognivium_envelope_crypto::Header;

use super::*;
use crate::encrypted_manifest::stream;

const DATABASE_ID: [u8; 16] = [21; 16];
const SECURITY_DOMAIN: [u8; 16] = [22; 16];
const HEAD_KEY: &str = "head-key";
const SLOT_KEY: &str = "slot-key";

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(4 * 1024 * 1024)
}

fn policy(memory: &SharedMemoryBudget) -> HeadPolicy<'_> {
    HeadPolicy {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        head_key_ids: &[HEAD_KEY],
        slot_key_ids: &[SLOT_KEY],
        max_manifest_file_bytes: 4096,
        memory,
    }
}

fn pair(identity: ObjectIdentity, key_id: &str) -> (Sealer, Opener) {
    let sealer = Sealer::new(identity, key_id, b"wrapped-key", Zeroizing::new([31; 32])).unwrap();
    let header = Header::decode_for(sealer.header().encoded(), identity).unwrap();
    let opener = Opener::new(header, Zeroizing::new([31; 32])).unwrap();
    (sealer, opener)
}

fn slot_identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        object_id: [23; 16],
        generation: 7,
        kind: ObjectKind::Control,
    }
}

fn head() -> ManifestHead {
    ManifestHead {
        slot: 1,
        generation: 7,
        object_id: [23; 16],
        key_id: SLOT_KEY.into(),
        file_bytes: 512,
        header_digest: [24; 32],
        file_digest: [25; 32],
        payload_digest: [26; 32],
        durable_head: 19,
        data_frames: 1,
    }
}

#[test]
fn authenticated_head_selects_exact_control_slot() {
    let budget = memory();
    let policy = policy(&budget);
    let (slot_sealer, slot_opener) = pair(slot_identity(), SLOT_KEY);
    let mut slot_file = Vec::new();
    let sealed = stream::seal_to(
        slot_sealer,
        slot_identity(),
        b"storage-manifest",
        4096,
        4096,
        &budget,
        &mut slot_file,
    )
    .unwrap();
    let mut head = head();
    head.file_bytes = sealed.file_bytes;
    head.file_digest = sealed.file_digest;
    head.header_digest = sealed.header_digest;
    head.payload_digest = sealed.payload_digest;
    head.data_frames = sealed.data_frames;
    let (sealer, opener) = pair(
        head_identity(DATABASE_ID, SECURITY_DOMAIN).unwrap(),
        HEAD_KEY,
    );
    let mut head_file = Vec::new();
    let written = seal_head_to(sealer, &policy, &head, &mut head_file).unwrap();
    assert_eq!(written, head_file.len());
    let opened =
        open_head_from(&opener, &policy, &mut head_file.as_slice(), head_file.len()).unwrap();
    assert_eq!(opened, head);
    let expected = opened.control_expectation(&policy).unwrap();
    assert_eq!(expected.identity, slot_identity());
    let payload =
        stream::open_from(&slot_opener, &expected, &budget, &mut slot_file.as_slice()).unwrap();
    assert_eq!(payload.bytes.as_slice(), b"storage-manifest");
}

#[test]
fn damaged_or_relabelled_head_fails_closed() {
    let budget = memory();
    let policy = policy(&budget);
    let (sealer, opener) = pair(
        head_identity(DATABASE_ID, SECURITY_DOMAIN).unwrap(),
        HEAD_KEY,
    );
    let mut file = Vec::new();
    seal_head_to(sealer, &policy, &head(), &mut file).unwrap();
    let mut changed = file.clone();
    changed[0] ^= 1;
    assert!(open_head_from(&opener, &policy, &mut changed.as_slice(), changed.len()).is_err());
    let mut changed = file.clone();
    changed[opener.header().encoded().len()] ^= 1;
    assert!(open_head_from(&opener, &policy, &mut changed.as_slice(), changed.len()).is_err());
    let mut changed = file.clone();
    changed.pop();
    assert!(open_head_from(&opener, &policy, &mut changed.as_slice(), changed.len()).is_err());
    let mut changed = file.clone();
    changed.push(0);
    assert!(open_head_from(&opener, &policy, &mut changed.as_slice(), changed.len()).is_err());
    let wrong = HeadPolicy {
        database_id: [99; 16],
        ..policy
    };
    assert!(open_head_from(&opener, &wrong, &mut file.as_slice(), file.len()).is_err());
}

#[test]
fn authenticated_invalid_slot_and_disallowed_key_are_rejected() {
    let budget = memory();
    let policy = policy(&budget);
    let identity = head_identity(DATABASE_ID, SECURITY_DOMAIN).unwrap();
    let (mut sealer, opener) = pair(identity, HEAD_KEY);
    let mut plaintext = head().encode(4096, &[SLOT_KEY]).unwrap();
    plaintext[10] = 2;
    let mut file = sealer.header().encoded().to_vec();
    file.extend(sealer.seal_next(&plaintext).unwrap());
    assert_eq!(
        open_head_from(&opener, &policy, &mut file.as_slice(), file.len())
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let mut forbidden = head();
    forbidden.key_id = "other-slot-key".into();
    let (sealer, _) = pair(identity, HEAD_KEY);
    let mut output = Vec::new();
    assert!(seal_head_to(sealer, &policy, &forbidden, &mut output).is_err());
    assert!(output.is_empty());
}

#[test]
fn head_memory_admission_fails_before_writing() {
    let tiny = SharedMemoryBudget::new(1);
    let policy = policy(&tiny);
    let (sealer, _) = pair(
        head_identity(DATABASE_ID, SECURITY_DOMAIN).unwrap(),
        HEAD_KEY,
    );
    let mut output = Vec::new();
    let error = seal_head_to(sealer, &policy, &head(), &mut output).unwrap_err();
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert!(output.is_empty());
}
