use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use crate::builtins::{RawCodec, ZstdLevel1Codec};
use crate::lz4_fast::Lz4FastCodec;

pub const CODEC_RAW: u16 = 1;
pub const CODEC_ZSTD_LEVEL1: u16 = 2;
pub const CODEC_LZ4_FAST: u16 = 3;
pub const BUILTIN_CODEC_VERSION: u16 = 1;
pub const FIRST_EXTENSION_CODEC_ID: u16 = 1024;
const MAX_REGISTERED_CODECS: usize = 256;
const MAX_CODEC_NAME_BYTES: usize = 48;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageCodecKey {
    pub id: u16,
    pub version: u16,
}

impl PageCodecKey {
    pub const fn new(id: u16, version: u16) -> Self {
        Self { id, version }
    }

    pub const fn raw() -> Self {
        Self::new(CODEC_RAW, BUILTIN_CODEC_VERSION)
    }

    pub const fn zstd_level1() -> Self {
        Self::new(CODEC_ZSTD_LEVEL1, BUILTIN_CODEC_VERSION)
    }

    pub const fn lz4_fast() -> Self {
        Self::new(CODEC_LZ4_FAST, BUILTIN_CODEC_VERSION)
    }
}

pub trait PageCodec: Debug + Send + Sync {
    fn key(&self) -> PageCodecKey;

    fn name(&self) -> &'static str;

    /// A hard upper bound used before invoking the encoder.
    fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize>;

    /// Conservative retained-memory bound for one encoder session after it
    /// has processed an input up to `maximum_decoded_bytes`.
    fn encoder_session_memory_bound(&self, maximum_decoded_bytes: usize) -> Result<usize>;

    /// Conservative retained-memory bound for one decoder session after it
    /// has produced an output up to `maximum_decoded_bytes`.
    fn decoder_session_memory_bound(&self, maximum_decoded_bytes: usize) -> Result<usize>;

    fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>>;

    fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>>;
}

pub trait PageCodecEncoder: Debug + Send {
    fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()>;

    fn retained_memory_bytes(&mut self) -> usize;
}

pub trait PageCodecDecoder: Debug + Send {
    fn decode_into(
        &mut self,
        encoded: &[u8],
        decoded_bytes: usize,
        decoded: &mut Vec<u8>,
    ) -> Result<()>;

    fn retained_memory_bytes(&mut self) -> usize;
}

#[derive(Debug, Clone)]
pub struct PageCodecRegistry {
    codecs: BTreeMap<PageCodecKey, Arc<dyn PageCodec>>,
    maximum_codecs: usize,
}

impl Default for PageCodecRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl PageCodecRegistry {
    pub fn new() -> Self {
        Self {
            codecs: BTreeMap::new(),
            maximum_codecs: MAX_REGISTERED_CODECS,
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry
            .register_builtin(Arc::new(RawCodec))
            .expect("raw page codec contract is valid");
        registry
            .register_builtin(Arc::new(ZstdLevel1Codec))
            .expect("zstd page codec contract is valid");
        registry
            .register_builtin(Arc::new(Lz4FastCodec))
            .expect("lz4 page codec contract is valid");
        registry
    }

    pub fn register(&mut self, codec: Arc<dyn PageCodec>) -> Result<()> {
        if codec.key().id < FIRST_EXTENSION_CODEC_ID {
            return Err(invalid(
                "extension codec ID is in the reserved built-in range",
            ));
        }
        self.register_checked(codec)
    }

    pub fn codec(&self, key: PageCodecKey) -> Option<&Arc<dyn PageCodec>> {
        self.codecs.get(&key)
    }

    pub fn require(&self, key: PageCodecKey) -> Result<&dyn PageCodec> {
        self.codec(key).map(Arc::as_ref).ok_or_else(|| {
            StableError::new(
                "PAGE_CODEC_UNAVAILABLE",
                format!("page codec ({}, {}) is not registered", key.id, key.version),
            )
        })
    }

    pub fn len(&self) -> usize {
        self.codecs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.codecs.is_empty()
    }

    fn register_builtin(&mut self, codec: Arc<dyn PageCodec>) -> Result<()> {
        self.register_checked(codec)
    }

    fn register_checked(&mut self, codec: Arc<dyn PageCodec>) -> Result<()> {
        let key = codec.key();
        if key.id == 0 || key.version == 0 {
            return Err(invalid("page codec ID and version must be non-zero"));
        }
        validate_name(codec.name())?;
        if self.codecs.len() >= self.maximum_codecs {
            return Err(invalid("page codec registry capacity is exhausted"));
        }
        if self.codecs.contains_key(&key) {
            return Err(invalid("page codec ID and version are already registered"));
        }
        codec.maximum_encoded_bytes(0)?;
        let encoder_memory = codec.encoder_session_memory_bound(0)?;
        let decoder_memory = codec.decoder_session_memory_bound(0)?;
        if encoder_memory == 0
            || decoder_memory == 0
            || encoder_memory > isize::MAX as usize
            || decoder_memory > isize::MAX as usize
        {
            return Err(invalid("page codec session-memory bound is invalid"));
        }
        self.codecs.insert(key, codec);
        Ok(())
    }
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > MAX_CODEC_NAME_BYTES
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte))
    {
        return Err(invalid("page codec name is not a bounded stable token"));
    }
    Ok(())
}

pub(crate) fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_PAGE_CODEC", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct IdentityExtension(PageCodecKey);

    #[derive(Debug)]
    struct IdentitySession;

    impl PageCodec for IdentityExtension {
        fn key(&self) -> PageCodecKey {
            self.0
        }

        fn name(&self) -> &'static str {
            "identity_extension"
        }

        fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
            Ok(decoded_bytes)
        }

        fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
            Ok(Box::new(IdentitySession))
        }

        fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
            Ok(Box::new(IdentitySession))
        }
    }

    impl PageCodecEncoder for IdentitySession {
        fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
            encoded.extend_from_slice(decoded);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    impl PageCodecDecoder for IdentitySession {
        fn decode_into(&mut self, encoded: &[u8], _: usize, decoded: &mut Vec<u8>) -> Result<()> {
            decoded.extend_from_slice(encoded);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    #[test]
    fn builtins_are_versioned_and_extensions_are_isolated() {
        let mut registry = PageCodecRegistry::with_builtins();
        assert_eq!(registry.len(), 3);
        assert_eq!(registry.require(PageCodecKey::raw()).unwrap().name(), "raw");
        assert_eq!(
            registry.require(PageCodecKey::lz4_fast()).unwrap().name(),
            "lz4_fast"
        );
        let key = PageCodecKey::new(FIRST_EXTENSION_CODEC_ID, 7);
        registry.register(Arc::new(IdentityExtension(key))).unwrap();
        assert_eq!(registry.require(key).unwrap().name(), "identity_extension");
        assert_eq!(
            registry
                .register(Arc::new(IdentityExtension(key)))
                .unwrap_err()
                .code,
            "INVALID_PAGE_CODEC"
        );
        assert_eq!(
            registry
                .register(Arc::new(IdentityExtension(PageCodecKey::new(4, 1))))
                .unwrap_err()
                .code,
            "INVALID_PAGE_CODEC"
        );
        assert_eq!(
            registry
                .require(PageCodecKey::new(FIRST_EXTENSION_CODEC_ID, 8))
                .unwrap_err()
                .code,
            "PAGE_CODEC_UNAVAILABLE"
        );
    }
}
