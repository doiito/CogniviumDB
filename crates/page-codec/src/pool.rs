use std::sync::Arc;

use cognivium_common::{Result, StableError};
use serde::Serialize;

use crate::{PageCodec, PageCodecDecoder, PageCodecEncoder, PageCodecKey, PageCodecRegistry};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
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

    pub fn saturating_difference(self, earlier: Self) -> Self {
        Self {
            calls: self.calls.saturating_sub(earlier.calls),
            input_bytes: self.input_bytes.saturating_sub(earlier.input_bytes),
            output_bytes: self.output_bytes.saturating_sub(earlier.output_bytes),
            failures: self.failures.saturating_sub(earlier.failures),
        }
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
    sessions: Vec<EncoderSession>,
    usage: PageCodecUsage,
}

#[derive(Debug)]
struct EncoderSession {
    key: PageCodecKey,
    codec: Arc<dyn PageCodec>,
    session: Box<dyn PageCodecEncoder>,
}

impl PageCodecEncoderPool {
    pub fn new(registry: Arc<PageCodecRegistry>) -> Self {
        Self {
            registry,
            sessions: Vec::new(),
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
        let index = match self.sessions.iter().position(|session| session.key == key) {
            Some(index) => {
                let encoded_bound = match self.sessions[index]
                    .codec
                    .maximum_encoded_bytes(decoded.len())
                {
                    Ok(bound) => bound,
                    Err(error) => {
                        self.usage.record_failure();
                        return Err(error);
                    }
                };
                if encoded_bound > maximum_encoded_bytes {
                    self.usage.record_failure();
                    return Err(limit(
                        "page codec worst-case output exceeds encoded byte limit",
                    ));
                }
                index
            }
            None => {
                let codec = match self.registry.codec(key).cloned() {
                    Some(codec) => codec,
                    None => {
                        self.usage.record_failure();
                        return Err(unavailable(key));
                    }
                };
                let encoded_bound = match codec.maximum_encoded_bytes(decoded.len()) {
                    Ok(bound) => bound,
                    Err(error) => {
                        self.usage.record_failure();
                        return Err(error);
                    }
                };
                if encoded_bound > maximum_encoded_bytes {
                    self.usage.record_failure();
                    return Err(limit(
                        "page codec worst-case output exceeds encoded byte limit",
                    ));
                }
                let session = match codec.encoder() {
                    Ok(session) => session,
                    Err(error) => {
                        self.usage.record_failure();
                        return Err(error);
                    }
                };
                self.sessions.push(EncoderSession {
                    key,
                    codec,
                    session,
                });
                self.sessions.len() - 1
            }
        };
        let result = self.sessions[index].session.encode(decoded);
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
    sessions: Vec<DecoderSession>,
    usage: PageCodecUsage,
}

#[derive(Debug)]
struct DecoderSession {
    key: PageCodecKey,
    session: Box<dyn PageCodecDecoder>,
}

impl PageCodecDecoderPool {
    pub fn new(registry: Arc<PageCodecRegistry>) -> Self {
        Self {
            registry,
            sessions: Vec::new(),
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
        let index = match self.sessions.iter().position(|session| session.key == key) {
            Some(index) => index,
            None => {
                let codec = match self.registry.codec(key) {
                    Some(codec) => codec,
                    None => {
                        self.usage.record_failure();
                        return Err(unavailable(key));
                    }
                };
                let session = match codec.decoder() {
                    Ok(session) => session,
                    Err(error) => {
                        self.usage.record_failure();
                        return Err(error);
                    }
                };
                self.sessions.push(DecoderSession { key, session });
                self.sessions.len() - 1
            }
        };
        let result = self.sessions[index].session.decode(encoded, decoded_bytes);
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

fn unavailable(key: PageCodecKey) -> StableError {
    StableError::new(
        "PAGE_CODEC_UNAVAILABLE",
        format!("page codec ({}, {}) is not registered", key.id, key.version),
    )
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

    #[test]
    fn encoded_bound_rejection_happens_before_session_creation() {
        let registry = Arc::new(PageCodecRegistry::with_builtins());
        let mut encoders = PageCodecEncoderPool::new(registry);
        let input = vec![9; 4096];
        let error = encoders
            .encode(PageCodecKey::zstd_level1(), &input, input.len(), 1)
            .unwrap_err();

        assert_eq!(error.code, "PAGE_CODEC_LIMIT");
        assert_eq!(encoders.sessions(), 0);
        assert_eq!(encoders.usage().calls, 1);
        assert_eq!(encoders.usage().failures, 1);
        assert_eq!(encoders.usage().input_bytes, 0);
    }
}
