use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::Arc;

use cognivium_common::{Result, StableError};

use crate::{PageCodecDecoder, PageCodecEncoder, PageCodecKey, PageCodecRegistry};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageCodecUsage {
    pub calls: u64,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub failures: u64,
}

impl PageCodecUsage {
    pub fn saturating_merge(&mut self, other: Self) {
        self.calls = self.calls.saturating_add(other.calls);
        self.input_bytes = self.input_bytes.saturating_add(other.input_bytes);
        self.output_bytes = self.output_bytes.saturating_add(other.output_bytes);
        self.failures = self.failures.saturating_add(other.failures);
    }

    fn record_success(&mut self, input_bytes: usize, output_bytes: usize) {
        self.calls = self.calls.saturating_add(1);
        self.input_bytes = self.input_bytes.saturating_add(to_u64(input_bytes));
        self.output_bytes = self.output_bytes.saturating_add(to_u64(output_bytes));
    }

    fn record_failure(&mut self) {
        self.calls = self.calls.saturating_add(1);
        self.failures = self.failures.saturating_add(1);
    }
}

#[derive(Debug)]
pub struct PageCodecEncoderPool {
    registry: Arc<PageCodecRegistry>,
    sessions: BTreeMap<PageCodecKey, Box<dyn PageCodecEncoder>>,
    usage: PageCodecUsage,
}

impl PageCodecEncoderPool {
    pub fn new(registry: Arc<PageCodecRegistry>) -> Self {
        Self {
            registry,
            sessions: BTreeMap::new(),
            usage: PageCodecUsage::default(),
        }
    }

    pub fn encode(
        &mut self,
        key: PageCodecKey,
        decoded: &[u8],
        maximum_decoded_bytes: usize,
        maximum_encoded_bytes: usize,
    ) -> Result<Vec<u8>> {
        if decoded.len() > maximum_decoded_bytes {
            self.usage.record_failure();
            return Err(limit("page codec input exceeds decoded byte limit"));
        }
        let codec = self.registry.require(key)?;
        if codec.maximum_encoded_bytes(decoded.len())? > maximum_encoded_bytes {
            self.usage.record_failure();
            return Err(limit(
                "page codec worst-case output exceeds encoded byte limit",
            ));
        }
        if let Entry::Vacant(entry) = self.sessions.entry(key) {
            entry.insert(codec.encoder()?);
        }
        let result = self
            .sessions
            .get_mut(&key)
            .expect("encoder session inserted above")
            .encode(decoded);
        match result {
            Ok(encoded) if encoded.len() <= maximum_encoded_bytes => {
                self.usage.record_success(decoded.len(), encoded.len());
                Ok(encoded)
            }
            Ok(_) => {
                self.usage.record_failure();
                Err(limit("page codec output exceeds encoded byte limit"))
            }
            Err(error) => {
                self.usage.record_failure();
                Err(error)
            }
        }
    }

    pub const fn usage(&self) -> PageCodecUsage {
        self.usage
    }

    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }
}

#[derive(Debug)]
pub struct PageCodecDecoderPool {
    registry: Arc<PageCodecRegistry>,
    sessions: BTreeMap<PageCodecKey, Box<dyn PageCodecDecoder>>,
    usage: PageCodecUsage,
}

impl PageCodecDecoderPool {
    pub fn new(registry: Arc<PageCodecRegistry>) -> Self {
        Self {
            registry,
            sessions: BTreeMap::new(),
            usage: PageCodecUsage::default(),
        }
    }

    pub fn decode(
        &mut self,
        key: PageCodecKey,
        encoded: &[u8],
        decoded_bytes: usize,
        maximum_decoded_bytes: usize,
        maximum_expansion_ratio: usize,
    ) -> Result<Vec<u8>> {
        if encoded.is_empty()
            || decoded_bytes == 0
            || decoded_bytes > maximum_decoded_bytes
            || maximum_expansion_ratio == 0
            || decoded_bytes > encoded.len().saturating_mul(maximum_expansion_ratio)
        {
            self.usage.record_failure();
            return Err(limit("page codec expansion exceeds configured limits"));
        }
        let codec = self.registry.require(key)?;
        if let Entry::Vacant(entry) = self.sessions.entry(key) {
            entry.insert(codec.decoder()?);
        }
        let result = self
            .sessions
            .get_mut(&key)
            .expect("decoder session inserted above")
            .decode(encoded, decoded_bytes);
        match result {
            Ok(decoded) if decoded.len() == decoded_bytes => {
                self.usage.record_success(encoded.len(), decoded.len());
                Ok(decoded)
            }
            Ok(_) => {
                self.usage.record_failure();
                Err(StableError::new(
                    "PAGE_CODEC_LENGTH",
                    "page codec output differs from declared decoded length",
                ))
            }
            Err(error) => {
                self.usage.record_failure();
                Err(error)
            }
        }
    }

    pub const fn usage(&self) -> PageCodecUsage {
        self.usage
    }

    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }
}

fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGE_CODEC_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pools_reuse_sessions_account_work_and_reject_expansion() {
        let registry = Arc::new(PageCodecRegistry::with_builtins());
        let mut encoders = PageCodecEncoderPool::new(Arc::clone(&registry));
        let mut decoders = PageCodecDecoderPool::new(registry);
        let input = vec![7; 32 * 1024];
        let key = PageCodecKey::zstd_level1();
        let encoded = encoders
            .encode(key, &input, input.len(), input.len() * 2)
            .unwrap();
        let second = encoders
            .encode(key, &input, input.len(), input.len() * 2)
            .unwrap();
        assert_eq!(encoded, second);
        assert_eq!(encoders.sessions(), 1);
        assert_eq!(encoders.usage().calls, 2);
        assert_eq!(encoders.usage().input_bytes, (input.len() * 2) as u64);
        assert_eq!(
            decoders
                .decode(key, &encoded, input.len(), input.len(), 4096)
                .unwrap(),
            input
        );
        assert_eq!(decoders.sessions(), 1);
        assert_eq!(decoders.usage().calls, 1);
        assert_eq!(
            decoders
                .decode(key, &encoded, input.len(), input.len(), 1)
                .unwrap_err()
                .code,
            "PAGE_CODEC_LIMIT"
        );
        assert_eq!(decoders.usage().failures, 1);
    }
}
