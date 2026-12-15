//! Only raw sparse formats give the two CRC fields identical byte domains.
use cognivium_common::checksum;

pub(super) fn matches(payload: &[u8], encoded: u32, decoded: u32) -> bool {
    let actual = payload_crc(payload);
    actual == encoded && actual == decoded
}

fn payload_crc(payload: &[u8]) -> u32 {
    #[cfg(test)]
    tests::observe(payload.len());
    checksum::hash(payload)
}

#[cfg(test)]
pub(super) mod tests {
    use super::{checksum, matches, payload_crc};
    use cognivium_common::Result;
    use std::cell::Cell;

    thread_local! {
        static WORK: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn observe(bytes: usize) {
        let (calls, total) = WORK.get();
        WORK.set((calls + 1, total + bytes));
    }

    pub(crate) fn check_fields(
        page: &[u8],
        header_bytes: usize,
        header_crc: usize,
        message: &str,
        decode: impl Fn(&[u8]) -> Result<()>,
    ) {
        let payload_bytes = page.len() - header_bytes;
        WORK.set((0, 0));
        decode(page).unwrap();
        assert_eq!(WORK.get(), (1, payload_bytes));

        // Both fields precede the header CRC. Reseal the header to reach the
        // payload check, including when both fields are equally wrong.
        for mask in 1..=3 {
            let mut changed = page.to_vec();
            if mask & 1 != 0 {
                changed[header_crc - 8] ^= 1;
            }
            if mask & 2 != 0 {
                changed[header_crc - 4] ^= 1;
            }
            WORK.set((0, 0));
            let bad_header = decode(&changed).unwrap_err();
            assert_eq!(bad_header.code, "PAGED_SPARSE_CORRUPT");
            assert!(bad_header.message.contains("header"));
            assert_eq!(WORK.get(), (0, 0));
            changed[header_crc..header_crc + 4].fill(0);
            let sealed = checksum::hash(&changed[..header_bytes]);
            changed[header_crc..header_crc + 4].copy_from_slice(&sealed.to_le_bytes());
            let error = decode(&changed).unwrap_err();
            assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
            assert_eq!(error.message, message);
            assert_eq!(WORK.get(), (1, payload_bytes));
        }

        let mut damaged = page.to_vec();
        *damaged.last_mut().unwrap() ^= 1;
        WORK.set((0, 0));
        assert_eq!(decode(&damaged).unwrap_err().message, message);
        assert_eq!(WORK.get(), (1, payload_bytes));
    }

    #[test]
    fn single_pass_crc_matches_original_for_small_and_large_payloads() {
        for len in [0, 1, 255, 32 * 1024, 4 * 1024 * 1024] {
            let data = vec![0x5a; len];
            let expected = checksum::hash(&data);
            for (encoded, decoded) in [
                (expected, expected),
                (expected ^ 1, expected),
                (expected, expected ^ 1),
                (expected ^ 1, expected ^ 1),
            ] {
                WORK.set((0, 0));
                let original = payload_crc(&data) == encoded && payload_crc(&data) == decoded;
                let (previous_calls, previous_bytes) = WORK.replace((0, 0));
                assert_eq!(matches(&data, encoded, decoded), original);
                let (current_calls, current_bytes) = WORK.get();
                assert_eq!((current_calls, current_bytes), (1, len));
                assert_eq!(previous_calls, if encoded == expected { 2 } else { 1 });
                if original {
                    println!(
                        "payload={len} previous_calls={previous_calls} previous_bytes={previous_bytes} current_calls={current_calls} current_bytes={current_bytes}"
                    );
                }
            }
        }
    }
}
