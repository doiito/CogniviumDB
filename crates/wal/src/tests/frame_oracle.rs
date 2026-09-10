use super::*;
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

fn encode(payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    frame::write_vectored(&mut bytes, &frame::header(payload).unwrap(), payload).unwrap();
    bytes
}

#[test]
fn wal_vectored_and_fault_encoders_match_v1_byte_oracle() {
    let golden = encode(b"123456789");
    assert_eq!(
        &golden[..20],
        &[
            b'C', b'G', b'W', b'L', 1, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0x26, 0x39, 0xf4, 0xcb
        ]
    );
    assert_eq!(&golden[20..], b"123456789COMMIT!!");
    for length in [0, 1, 7, 1024, 65535, 65536, 65537] {
        let payload: Vec<_> = (0..length).map(|i| (i * 29) as u8).collect();
        let bytes = encode(&payload);
        let mut injected = Vec::new();
        frame::write(
            &mut injected,
            &frame::header(&payload).unwrap(),
            &payload,
            &faults::Hooks::default(),
        )
        .unwrap();
        assert_eq!(bytes, injected);
        for maximum in [1, 7, 19, 20, 8192] {
            let mut reader = ShortReader {
                source: &bytes,
                maximum,
                interrupt: true,
            };
            let (frames, end) = frame::recover(&mut reader, 7, bytes.len() as u64, false).unwrap();
            assert_eq!(end, bytes.len() as u64);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].payload, payload);
            assert_eq!((frames[0].segment_id, frames[0].offset), (7, 0));
        }
    }
}

#[test]
fn wal_incomplete_tail_is_tolerated_but_complete_corruption_is_not() {
    let first = encode(b"acknowledged");
    let second = encode(b"uncertain");
    for cut in 0..second.len() {
        let bytes = [first.as_slice(), &second[..cut]].concat();
        let (frames, end) =
            frame::recover(&mut bytes.as_slice(), 1, bytes.len() as u64, true).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(end, first.len() as u64);
        if cut != 0 {
            assert!(frame::recover(&mut bytes.as_slice(), 1, bytes.len() as u64, false).is_err());
        }
    }
    // Magic, version, both reserved bytes, length limit, CRC, payload and marker.
    for offset in [0, 4, 6, 7, 15, 16, 20, second.len() - 1] {
        let mut damaged = second.clone();
        damaged[offset] ^= 0xff;
        let bytes = [first.as_slice(), damaged.as_slice()].concat();
        assert!(
            frame::recover(&mut bytes.as_slice(), 1, bytes.len() as u64, true).is_err(),
            "{offset}"
        );
    }
    let mut short_source = first[..first.len() - 1].as_ref();
    assert!(frame::recover(&mut short_source, 1, first.len() as u64, true).is_err());
}
