use cognivium_envelope_crypto::{Header, ObjectIdentity, ObjectKind};

use super::*;

const KEY_ID: &str = "kms-storage-manifest-test";
const MAX_FILE: usize = 3 * MAX_FRAME_PLAINTEXT_BYTES;

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [11; 16],
        security_domain: [12; 16],
        object_id: [13; 16],
        generation: 7,
        kind: ObjectKind::Control,
    }
}

fn pair() -> (Sealer, Opener) {
    let sealer = Sealer::new(identity(), KEY_ID, b"wrapped-key", Zeroizing::new([17; 32])).unwrap();
    let header = Header::decode_for(sealer.header().encoded(), identity()).unwrap();
    let opener = Opener::new(header, Zeroizing::new([17; 32])).unwrap();
    (sealer, opener)
}

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(8 * MAX_FRAME_PLAINTEXT_BYTES)
}

fn sealed(payload: &[u8]) -> (Vec<u8>, SealedControlFile, Opener) {
    let (sealer, opener) = pair();
    let mut file = Vec::new();
    let receipt = seal_to(
        sealer,
        identity(),
        payload,
        2 * MAX_FRAME_PLAINTEXT_BYTES,
        MAX_FILE,
        &memory(),
        &mut file,
    )
    .unwrap();
    (file, receipt, opener)
}

fn open(
    file: &[u8],
    receipt: SealedControlFile,
    opener: &Opener,
    memory: &SharedMemoryBudget,
) -> Result<VerifiedPayload> {
    let mut reader = file;
    open_from(opener, &expectation(receipt), memory, &mut reader)
}

fn expectation(receipt: SealedControlFile) -> ControlExpectation<'static> {
    ControlExpectation {
        identity: identity(),
        key_id: KEY_ID,
        file_bytes: receipt.file_bytes,
        file_digest: receipt.file_digest,
        header_digest: receipt.header_digest,
        payload_digest: receipt.payload_digest,
        data_frames: receipt.data_frames,
        max_payload_bytes: 2 * MAX_FRAME_PLAINTEXT_BYTES,
        max_file_bytes: MAX_FILE,
    }
}

#[test]
fn authenticated_control_roundtrip_across_frame_boundary() {
    for payload in [vec![7; 1], vec![9; MAX_FRAME_PLAINTEXT_BYTES + 1]] {
        let (file, receipt, opener) = sealed(&payload);
        assert_eq!(receipt.file_bytes, file.len() as u64);
        assert_eq!(receipt.file_digest, *blake3::hash(&file).as_bytes());
        assert_eq!(receipt.payload_digest, *blake3::hash(&payload).as_bytes());
        let budget = memory();
        let verified = open(&file, receipt, &opener, &budget).unwrap();
        assert_eq!(verified.bytes.as_slice(), payload);
        assert!(budget.usage().used > 0);
        drop(verified);
        assert_eq!(budget.usage().used, 0);
    }
}

#[test]
fn changed_header_frame_trailer_or_eof_never_returns_payload() {
    let payload = vec![8; MAX_FRAME_PLAINTEXT_BYTES + 1];
    let (file, receipt, opener) = sealed(&payload);
    let budget = memory();
    let mut changed = file.clone();
    changed[0] ^= 1;
    assert!(open(&changed, receipt, &opener, &budget).is_err());
    let mut changed = file.clone();
    changed[opener.header().encoded().len() + HEADER_BYTES + SEALED_FRAME_OVERHEAD_BYTES] ^= 1;
    assert!(open(&changed, receipt, &opener, &budget).is_err());
    let mut changed = file.clone();
    changed.pop();
    assert!(open(&changed, receipt, &opener, &budget).is_err());
    let mut changed = file.clone();
    changed.push(0);
    assert!(open(&changed, receipt, &opener, &budget).is_err());
    let mut changed_receipt = receipt;
    changed_receipt.file_digest[0] ^= 1;
    assert!(open(&file, changed_receipt, &opener, &budget).is_err());
    let mut changed_receipt = receipt;
    changed_receipt.payload_digest[0] ^= 1;
    assert!(open(&file, changed_receipt, &opener, &budget).is_err());
    let mut changed_receipt = receipt;
    changed_receipt.data_frames += 1;
    assert!(open(&file, changed_receipt, &opener, &budget).is_err());
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn wrong_identity_key_and_memory_limit_fail_closed() {
    let (file, receipt, opener) = sealed(b"control");
    let budget = memory();
    let mut wrong_root = expectation(receipt);
    wrong_root.identity.database_id = [99; 16];
    assert_eq!(
        open_from(&opener, &wrong_root, &budget, &mut file.as_slice())
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let mut wrong_key = expectation(receipt);
    wrong_key.key_id = "other-key";
    assert_eq!(
        open_from(&opener, &wrong_key, &budget, &mut file.as_slice())
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let tiny = SharedMemoryBudget::new(256);
    let (sealer, _) = pair();
    let mut output = Vec::new();
    let error = seal_to(
        sealer,
        identity(),
        b"control",
        4096,
        4096,
        &tiny,
        &mut output,
    )
    .unwrap_err();
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert!(output.is_empty());
    assert_eq!(
        open(&file, receipt, &opener, &tiny).unwrap_err().code,
        "STORAGE_MANIFEST_MEMORY"
    );
}

#[test]
fn authenticated_but_noncanonical_plan_or_trailer_is_rejected() {
    for corrupt_plan in [true, false] {
        let (mut sealer, opener) = pair();
        let header = sealer.header().encoded().to_vec();
        let plan = Plan::new(7, header.len(), 4096, 4096).unwrap();
        let mut first = plan.header();
        let mut last = plan.trailer(*blake3::hash(b"control").as_bytes());
        if corrupt_plan {
            first[10] = 1;
        } else {
            last[20] ^= 1;
        }
        let mut file = header.clone();
        file.extend(sealer.seal_next(&first).unwrap());
        file.extend(sealer.seal_next(b"control").unwrap());
        file.extend(sealer.seal_next(&last).unwrap());
        let receipt = SealedControlFile {
            file_bytes: file.len() as u64,
            file_digest: *blake3::hash(&file).as_bytes(),
            header_digest: *blake3::hash(&header).as_bytes(),
            payload_digest: *blake3::hash(b"control").as_bytes(),
            data_frames: 1,
        };
        assert_eq!(
            open(&file, receipt, &opener, &memory()).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
    }
}
