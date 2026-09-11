use cognivium_page_codec::PageCodecUsage;
use serde::Serialize;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PayloadCodecUsage {
    pub raw_pages: u64,
    pub compressed_pages: u64,
    pub compression_attempts: u64,
    pub compression_probe_calls: u64,
    pub compression_probe_input_bytes: u64,
    pub compression_prescreen_rejected_pages: u64,
    pub compression_accepted_pages: u64,
    pub compression_fallback_pages: u64,
    pub encoded_crc_calls: u64,
    pub encoded_crc_bytes: u64,
    pub decoded_crc_calls: u64,
    pub decoded_crc_bytes: u64,
    pub errors: u64,
    pub codec_encode: PageCodecUsage,
    pub codec_decode: PageCodecUsage,
}

impl PayloadCodecUsage {
    pub fn saturating_merge(&mut self, other: Self) {
        self.raw_pages = self.raw_pages.saturating_add(other.raw_pages);
        self.compressed_pages = self.compressed_pages.saturating_add(other.compressed_pages);
        self.compression_attempts = self
            .compression_attempts
            .saturating_add(other.compression_attempts);
        self.compression_probe_calls = self
            .compression_probe_calls
            .saturating_add(other.compression_probe_calls);
        self.compression_probe_input_bytes = self
            .compression_probe_input_bytes
            .saturating_add(other.compression_probe_input_bytes);
        self.compression_prescreen_rejected_pages = self
            .compression_prescreen_rejected_pages
            .saturating_add(other.compression_prescreen_rejected_pages);
        self.compression_accepted_pages = self
            .compression_accepted_pages
            .saturating_add(other.compression_accepted_pages);
        self.compression_fallback_pages = self
            .compression_fallback_pages
            .saturating_add(other.compression_fallback_pages);
        self.encoded_crc_calls = self
            .encoded_crc_calls
            .saturating_add(other.encoded_crc_calls);
        self.encoded_crc_bytes = self
            .encoded_crc_bytes
            .saturating_add(other.encoded_crc_bytes);
        self.decoded_crc_calls = self
            .decoded_crc_calls
            .saturating_add(other.decoded_crc_calls);
        self.decoded_crc_bytes = self
            .decoded_crc_bytes
            .saturating_add(other.decoded_crc_bytes);
        self.errors = self.errors.saturating_add(other.errors);
        self.codec_encode.saturating_merge(other.codec_encode);
        self.codec_decode.saturating_merge(other.codec_decode);
    }

    pub fn invariants_hold(self) -> bool {
        self.compression_probe_calls
            == self
                .compression_prescreen_rejected_pages
                .saturating_add(self.compression_attempts)
            && self.compression_attempts
                == self
                    .compression_accepted_pages
                    .saturating_add(self.compression_fallback_pages)
                    .saturating_add(self.codec_encode.failures)
            && self.compression_accepted_pages <= self.compressed_pages
            && self.encoded_crc_calls == self.raw_pages.saturating_add(self.compressed_pages)
            && self.decoded_crc_calls <= self.compressed_pages
            && (self.errors != 0 || self.decoded_crc_calls == self.compressed_pages)
    }
}

pub(crate) fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_saturates_and_invariants_distinguish_accounting_errors() {
        let mut usage = PayloadCodecUsage {
            raw_pages: u64::MAX,
            encoded_crc_calls: u64::MAX,
            ..Default::default()
        };
        usage.saturating_merge(PayloadCodecUsage {
            raw_pages: 1,
            encoded_crc_calls: 1,
            ..Default::default()
        });
        assert_eq!(usage.raw_pages, u64::MAX);
        assert!(usage.invariants_hold());
        usage.decoded_crc_calls = 1;
        assert!(!usage.invariants_hold());
        usage.compressed_pages = 1;
        usage.encoded_crc_calls = u64::MAX;
        usage.errors = 1;
        assert!(usage.invariants_hold());
        usage.compression_probe_calls = 1;
        assert!(!usage.invariants_hold());
    }
}
