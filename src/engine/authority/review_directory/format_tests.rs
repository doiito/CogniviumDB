use super::*;

const ID: &str = "cv:观察:α";
const COMMIT: u64 = 0x0102_0304_0506_0708;

fn stamp() -> Stamp {
    Stamp {
        bindings: Bindings {
            tenant: [0x11; 32],
            identity: [0x22; 32],
        },
        status: Status::ReviewRequired,
        commit_seq: COMMIT,
        created_at: i64::MIN + 42,
    }
}
fn golden() -> Vec<u8> {
    let encoded = include_str!("golden_locator.hex").trim();
    let (pairs, remainder) = encoded.as_bytes().as_chunks::<2>();
    assert!(remainder.is_empty());
    pairs
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
fn row<'a>(payload: &'a [u8], key: &'a str) -> Row<'a> {
    Row {
        key,
        type_url: TYPE_URL,
        schema_version: 1,
        commit_seq: COMMIT,
        payload,
    }
}
fn scope(bytes: usize) -> DecodeScope {
    DecodeScope {
        tenant: [0x11; 32],
        head: COMMIT,
        maximum_payload_bytes: bytes,
    }
}
fn identity(id: &str) -> Option<[u8; 32]> {
    // The production authority adapter must supply its canonical identity port;
    // this fixed mapping isolates the codec's binding contract from that hash.
    Some(if id == ID { [0x22; 32] } else { [0x33; 32] })
}
fn reseal(bytes: &mut [u8]) {
    let end = bytes.len() - 4;
    let checksum = checksum::hash(&bytes[..end]);
    bytes[end..].copy_from_slice(&checksum.to_le_bytes());
}

#[test]
fn review_locator_matches_independent_python_struct_zlib_golden_and_borrows_id() {
    let expected = golden();
    let mut output = vec![0xaa; payload_bytes(ID.len()).unwrap()];
    encode(stamp(), ID, &mut output).unwrap();
    assert_eq!(output, expected);
    assert_eq!(output.len(), 112);
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    assert_eq!(key.as_str(), include_str!("golden_locator_key.txt").trim());
    let decoded = decode(
        row(&expected, key.as_str()),
        scope(expected.len()),
        identity,
    )
    .unwrap();
    assert_eq!(decoded.id, ID);
    assert_eq!(decoded.id.as_ptr(), expected[HEADER_BYTES..].as_ptr());
    assert_eq!(decoded.stamp.commit_seq, COMMIT);
    assert_eq!(decoded.stamp.created_at, i64::MIN + 42);
    assert_eq!(decoded.stamp.status, Status::ReviewRequired);
    let portable = checksum::Crc32Kernel::new(checksum::Crc32Mode::Portable).unwrap();
    assert_eq!(portable.hash(&expected[..108]), 0x3b29_91f7);
}

#[test]
fn review_locator_all_statuses_signed_time_and_digest_ties_preserve_key_order() {
    let mut previous = None;
    for status in [
        Status::Committed,
        Status::ReviewRequired,
        Status::Rejected,
        Status::Expired,
    ] {
        for time in [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX] {
            for digest in [[0; 32], [0x22; 32], [0xff; 32]] {
                let mut current = stamp();
                current.status = status;
                current.created_at = time;
                current.bindings.identity = digest;
                let key = Key::for_entry(current.bindings, status, time);
                if let Some(previous) = previous {
                    assert!(previous < key);
                }
                previous = Some(key);
                let mut payload = vec![0; payload_bytes(ID.len()).unwrap()];
                encode(current, ID, &mut payload).unwrap();
                let parsed = decode(row(&payload, key.as_str()), scope(payload.len()), |_| {
                    Some(digest)
                })
                .unwrap();
                assert_eq!(parsed.stamp.status, status);
                assert_eq!(parsed.stamp.created_at, time);
            }
        }
    }
    let low = Key::for_entry(
        Bindings {
            tenant: [0; 32],
            ..stamp().bindings
        },
        Status::Expired,
        i64::MAX,
    );
    let high = Key::for_entry(
        Bindings {
            tenant: [1; 32],
            ..stamp().bindings
        },
        Status::Committed,
        i64::MIN,
    );
    assert!(low < high);
}

#[test]
fn review_locator_exact_and_one_short_bounds_precede_digest_callback_and_output_mutation() {
    let payload = golden();
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    let called = std::cell::Cell::new(0);
    let result = decode(
        row(&payload, key.as_str()),
        scope(payload.len() - 1),
        |_| {
            called.set(called.get() + 1);
            Some([0x22; 32])
        },
    );
    assert_eq!(result.unwrap_err(), FormatError::Limit);
    assert_eq!(called.get(), 0);
    decode(row(&payload, key.as_str()), scope(payload.len()), |_| {
        called.set(called.get() + 1);
        Some([0x22; 32])
    })
    .unwrap();
    assert_eq!(called.get(), 1);
    for size in [payload.len() - 1, payload.len() + 1] {
        let mut out = vec![0xaa; size];
        assert_eq!(encode(stamp(), ID, &mut out), Err(FormatError::Length));
        assert!(out.iter().all(|byte| *byte == 0xaa));
    }
    let mut out = vec![0xaa; payload.len()];
    assert_eq!(
        encode(
            Stamp {
                commit_seq: 0,
                ..stamp()
            },
            ID,
            &mut out
        ),
        Err(FormatError::Commit)
    );
    assert!(out.iter().all(|byte| *byte == 0xaa));
    assert_eq!(payload_bytes(0), Err(FormatError::Length));
    assert_eq!(payload_bytes(usize::MAX), Err(FormatError::Length));
}

#[test]
fn review_locator_every_cut_bit_and_key_byte_reject_without_panicking() {
    let payload = golden();
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    for cut in 0..payload.len() {
        assert!(
            decode(
                row(&payload[..cut], key.as_str()),
                scope(payload.len()),
                identity
            )
            .is_err(),
            "cut={cut}"
        );
    }
    for offset in 0..payload.len() {
        for bit in 0..8 {
            let mut changed = payload.clone();
            changed[offset] ^= 1 << bit;
            assert!(
                decode(row(&changed, key.as_str()), scope(payload.len()), identity).is_err(),
                "offset={offset} bit={bit}"
            );
        }
    }
    let mut extended = payload.clone();
    extended.push(0);
    assert_eq!(
        decode(
            row(&extended, key.as_str()),
            scope(extended.len()),
            identity
        )
        .unwrap_err(),
        FormatError::Length
    );
    for offset in 0..KEY_BYTES {
        let mut changed = key.as_str().as_bytes().to_vec();
        changed[offset] = b'X';
        let changed = std::str::from_utf8(&changed).unwrap();
        assert_eq!(
            decode(row(&payload, changed), scope(payload.len()), identity).unwrap_err(),
            FormatError::Key
        );
    }
}

#[test]
fn review_locator_valid_crc_cannot_forge_tenant_id_binding_or_trust_a_stored_digest() {
    let payload = golden();
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    let foreign = DecodeScope {
        tenant: [0x44; 32],
        ..scope(payload.len())
    };
    assert_eq!(
        decode(row(&payload, key.as_str()), foreign, identity).unwrap_err(),
        FormatError::Binding
    );
    let mut changed = payload.clone();
    changed[60..92].fill(0x33);
    reseal(&mut changed);
    let forged = Key::for_entry(
        Bindings {
            identity: [0x33; 32],
            ..stamp().bindings
        },
        stamp().status,
        stamp().created_at,
    );
    assert_eq!(
        decode(
            row(&changed, forged.as_str()),
            scope(payload.len()),
            identity
        )
        .unwrap_err(),
        FormatError::Binding
    );
    let mut changed = payload.clone();
    changed[107] = 0xb2;
    reseal(&mut changed);
    assert_eq!(
        decode(row(&changed, key.as_str()), scope(payload.len()), identity).unwrap_err(),
        FormatError::Binding
    );
    assert_eq!(
        decode(row(&payload, key.as_str()), scope(payload.len()), |_| None).unwrap_err(),
        FormatError::Binding
    );
}

#[test]
fn review_locator_storage_envelope_commit_and_snapshot_require_exact_binding() {
    let payload = golden();
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    for changed in [
        Row {
            type_url: "foreign-type",
            ..row(&payload, key.as_str())
        },
        Row {
            schema_version: 2,
            ..row(&payload, key.as_str())
        },
    ] {
        assert_eq!(
            decode(changed, scope(payload.len()), identity).unwrap_err(),
            FormatError::Envelope
        );
    }
    for value in [0, COMMIT - 1, COMMIT + 1] {
        let changed = Row {
            commit_seq: value,
            ..row(&payload, key.as_str())
        };
        assert_eq!(
            decode(changed, scope(payload.len()), identity).unwrap_err(),
            FormatError::Commit
        );
    }
    assert_eq!(
        decode(
            row(&payload, key.as_str()),
            DecodeScope {
                head: COMMIT - 1,
                ..scope(payload.len())
            },
            identity
        )
        .unwrap_err(),
        FormatError::Commit
    );
    let mut max = stamp();
    max.commit_seq = u64::MAX;
    let mut out = vec![0; payload.len()];
    encode(max, ID, &mut out).unwrap();
    let parsed = decode(
        Row {
            commit_seq: u64::MAX,
            ..row(&out, key.as_str())
        },
        DecodeScope {
            head: u64::MAX,
            ..scope(out.len())
        },
        identity,
    )
    .unwrap();
    assert_eq!(parsed.stamp.commit_seq, u64::MAX);
}

#[test]
fn review_locator_resealed_invalid_reserved_status_version_utf8_and_length_fail_closed() {
    let original = golden();
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    for (offset, byte, expected) in [
        (0, b'X', FormatError::Version),
        (8, 2, FormatError::Version),
        (11, 1, FormatError::Reserved),
        (10, 4, FormatError::Status),
        (96, 0xff, FormatError::Utf8),
    ] {
        let mut payload = original.clone();
        payload[offset] = byte;
        reseal(&mut payload);
        assert_eq!(
            decode(row(&payload, key.as_str()), scope(payload.len()), identity).unwrap_err(),
            expected
        );
    }
    for length in [0, 11, 13, u32::MAX] {
        let mut payload = original.clone();
        payload[92..96].copy_from_slice(&length.to_le_bytes());
        reseal(&mut payload);
        assert_eq!(
            decode(row(&payload, key.as_str()), scope(payload.len()), identity).unwrap_err(),
            FormatError::Length
        );
    }
    let mut payload = original;
    payload[12..20].fill(0);
    reseal(&mut payload);
    assert_eq!(
        decode(row(&payload, key.as_str()), scope(payload.len()), identity).unwrap_err(),
        FormatError::Commit
    );
}

#[test]
fn review_locator_long_native_id_is_not_truncated_and_metadata_debug_is_redacted() {
    let id = "native-标识".repeat(1024);
    let mut out = vec![0; payload_bytes(id.len()).unwrap()];
    encode(stamp(), &id, &mut out).unwrap();
    let key = Key::for_entry(stamp().bindings, stamp().status, stamp().created_at);
    let parsed = decode(row(&out, key.as_str()), scope(out.len()), |_| {
        Some([0x22; 32])
    })
    .unwrap();
    assert_eq!(parsed.id, id);
    assert_eq!(parsed.id.as_ptr(), out[HEADER_BYTES..].as_ptr());
    assert_eq!(format!("{parsed:?}"), "ReviewLocator([REDACTED])");
    assert_eq!(format!("{key:?}"), "ReviewLocatorKey([REDACTED])");
    assert!(!FormatError::Binding.to_string().contains(&id));
}
