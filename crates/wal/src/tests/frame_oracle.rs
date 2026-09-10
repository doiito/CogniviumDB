use super::*;
use cognivium_testkit::wal_fixture::{crc32_ieee, legacy_frame, v2_frame};
use std::io::{self, Read};

struct ShortReader<'a> {
    source: &'a [u8],
    maximum: usize,
    interrupt: bool,
}
impl Read for ShortReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.interrupt {
            self.interrupt = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interrupt = true;
        let length = output.len().min(self.maximum);
        self.source.read(&mut output[..length])
    }
}

fn encode(sequence: u64, payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let governor = default_governor().unwrap();
    frame::write_vectored(
        &mut bytes,
        &frame::header(sequence, payload).unwrap(),
        payload,
        &governor,
        cognivium_resource_governor::IoContext::commit_recovery(),
    )
    .unwrap();
    bytes
}

#[test]
fn wal_vectored_and_fault_encoders_match_v2_byte_oracle() {
    let golden = encode(1, b"123456789");
    assert_eq!(
        &golden[..28],
        &[
            b'C', b'G', b'W', b'L', 2, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0x26, 0x39, 0xf4, 0xcb, 1,
            0, 0, 0, 0, 0, 0, 0
        ]
    );
    assert_eq!(&golden[28..32], &crc32_ieee(&golden[..28]).to_le_bytes());
    assert_eq!(&golden[28..32], &[0x47, 0x44, 0x44, 0x2f]);
    assert_eq!(&golden[32..], b"123456789COMMIT!!");
    for length in [0, 1, 7, 1024, 65535, 65536, 65537] {
        let payload: Vec<_> = (0..length).map(|i| (i * 29) as u8).collect();
        let bytes = encode(1, &payload);
        assert_eq!(bytes, v2_frame(1, &payload));
        let mut injected = Vec::new();
        let governor = default_governor().unwrap();
        frame::write(
            &mut injected,
            &frame::header(1, &payload).unwrap(),
            &payload,
            &faults::Hooks::default(),
            &governor,
            cognivium_resource_governor::IoContext::commit_recovery(),
        )
        .unwrap();
        assert_eq!(bytes, injected);
        for maximum in [1, 7, 19, 20, 31, 32, 8192] {
            let mut reader = ShortReader {
                source: &bytes,
                maximum,
                interrupt: true,
            };
            let (frames, end) =
                frame::recover(&mut reader, context(1), bytes.len() as u64, false).unwrap();
            assert_eq!(end, bytes.len() as u64);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].payload, payload);
            assert_eq!((frames[0].segment_id, frames[0].offset), (7, 0));
            assert_eq!((frames[0].commit_seq, frames[0].format_version), (1, 2));
        }
    }
}

#[test]
fn wal_incomplete_tail_is_tolerated_but_complete_corruption_is_not() {
    let first = encode(1, b"acknowledged");
    let second = encode(2, b"uncertain");
    for cut in 0..second.len() {
        let bytes = [first.as_slice(), &second[..cut]].concat();
        let (frames, end) =
            frame::recover(&mut bytes.as_slice(), context(1), bytes.len() as u64, true).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(end, first.len() as u64);
        if cut != 0 {
            assert!(
                frame::recover(&mut bytes.as_slice(), context(1), bytes.len() as u64, false)
                    .is_err()
            );
        }
    }
    // Magic, version, both reserved bytes, length limit, CRC, payload and marker.
    for offset in [0, 4, 6, 7, 8, 15, 16, 20, 28, 32, second.len() - 1] {
        let mut damaged = second.clone();
        damaged[offset] ^= 0xff;
        let bytes = [first.as_slice(), damaged.as_slice()].concat();
        assert!(
            frame::recover(&mut bytes.as_slice(), context(1), bytes.len() as u64, true).is_err(),
            "{offset}"
        );
    }
    let mut short_source = first[..first.len() - 1].as_ref();
    assert!(frame::recover(&mut short_source, context(1), first.len() as u64, true).is_err());
}

fn context(first_commit_seq: u64) -> frame::FrameContext {
    frame::FrameContext {
        segment_id: 7,
        version: frame::FrameVersion::Checksummed,
        first_commit_seq,
    }
}

#[test]
fn wal_every_header_bit_and_forged_lengths_reject_before_tail_classification() {
    let original = v2_frame(1, b"committed");
    for offset in 0..32 {
        for bit in 0..8 {
            let mut bytes = original.clone();
            bytes[offset] ^= 1 << bit;
            let error = frame::recover(&mut bytes.as_slice(), context(1), bytes.len() as u64, true)
                .unwrap_err();
            assert_eq!(error.code, "WAL_CORRUPT", "byte {offset} bit {bit}");
        }
    }
    for (offset, value) in [
        (8, frame::MAX_FRAME_BYTES + 1),
        (8, u64::MAX),
        (20, 0),
        (20, 2),
        (20, u64::MAX),
    ] {
        let mut bytes = original.clone();
        bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        let crc = crc32_ieee(&bytes[..28]);
        bytes[28..32].copy_from_slice(&crc.to_le_bytes());
        assert!(
            frame::recover(&mut bytes.as_slice(), context(1), bytes.len() as u64, true).is_err()
        );
    }
    assert!(frame::header(0, b"").is_err());
    let maximum = encode(u64::MAX, b"");
    assert_eq!(
        frame::recover(
            &mut maximum.as_slice(),
            context(u64::MAX),
            maximum.len() as u64,
            false
        )
        .unwrap()
        .0[0]
            .commit_seq,
        u64::MAX
    );
    let overflow = [maximum.as_slice(), maximum.as_slice()].concat();
    assert!(
        frame::recover(
            &mut overflow.as_slice(),
            context(u64::MAX),
            overflow.len() as u64,
            true
        )
        .is_err()
    );
    for bytes in [
        [original.as_slice(), original.as_slice()].concat(),
        [v2_frame(2, b"second"), original.clone()].concat(),
        legacy_frame(b""), // Complete v1 empty frame is shorter than a v2 header, not a valid v2 tail.
    ] {
        assert!(
            frame::recover(&mut bytes.as_slice(), context(1), bytes.len() as u64, true).is_err()
        );
    }
    assert!(
        frame::recover(
            &mut original.as_slice(),
            context(2),
            original.len() as u64,
            true
        )
        .is_err()
    );
}

#[test]
fn wal_maximum_payload_and_unaligned_input_roundtrip() {
    // The independent CRC oracle is intentionally not used for a 64 MiB CPU-heavy bit loop.
    let payload = vec![0x7d; frame::MAX_FRAME_BYTES as usize];
    let mut unaligned = vec![0xff];
    unaligned.extend(encode(1, &payload));
    let bytes = &unaligned[1..];
    let (frames, end) =
        frame::recover(&mut &*bytes, context(1), bytes.len() as u64, false).unwrap();
    assert_eq!(end, bytes.len() as u64);
    assert_eq!(frames[0].payload, payload);
}
