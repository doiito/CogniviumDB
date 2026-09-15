use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use crate::{EncodedIntegerColumn, IntegerCodecLimits, IntegerCodecReceipt};

pub const CODEC_FOR_BITPACK: u16 = 1;
pub const BUILTIN_CODEC_VERSION: u16 = 1;
pub const FIRST_EXTENSION_CODEC_ID: u16 = 1024;
const MAX_CODECS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IntegerCodecKey {
    pub id: u16,
    pub version: u16,
}

impl IntegerCodecKey {
    pub const fn for_bitpack() -> Self {
        Self {
            id: CODEC_FOR_BITPACK,
            version: BUILTIN_CODEC_VERSION,
        }
    }
}

pub trait IntegerCodec: Debug + Send + Sync {
    fn key(&self) -> IntegerCodecKey;
    fn name(&self) -> &'static str;
    fn maximum_encoded_bytes(&self, values: usize) -> Result<usize>;
    fn encode(&self, values: &[u64], limits: &IntegerCodecLimits) -> Result<EncodedIntegerColumn>;
    fn decode(
        &self,
        bytes: &[u8],
        limits: &IntegerCodecLimits,
    ) -> Result<(Vec<u64>, IntegerCodecReceipt)>;
}

#[derive(Debug, Clone)]
pub struct IntegerCodecRegistry {
    codecs: BTreeMap<IntegerCodecKey, Arc<dyn IntegerCodec>>,
}

impl IntegerCodecRegistry {
    pub fn new() -> Self {
        Self {
            codecs: BTreeMap::new(),
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry
            .register_builtin(Arc::new(crate::format::ForBitpackCodec))
            .expect("built-in integer codec contract is valid");
        registry
    }

    pub fn register(&mut self, codec: Arc<dyn IntegerCodec>) -> Result<()> {
        if codec.key().id < FIRST_EXTENSION_CODEC_ID {
            return Err(invalid("extension integer codec ID is reserved"));
        }
        self.register_checked(codec)
    }

    pub fn require(&self, key: IntegerCodecKey) -> Result<&dyn IntegerCodec> {
        self.codecs.get(&key).map(Arc::as_ref).ok_or_else(|| {
            StableError::new(
                "INTEGER_CODEC_UNAVAILABLE",
                format!(
                    "integer codec ({}, {}) is not registered",
                    key.id, key.version
                ),
            )
        })
    }

    pub fn len(&self) -> usize {
        self.codecs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.codecs.is_empty()
    }

    fn register_builtin(&mut self, codec: Arc<dyn IntegerCodec>) -> Result<()> {
        self.register_checked(codec)
    }

    fn register_checked(&mut self, codec: Arc<dyn IntegerCodec>) -> Result<()> {
        let key = codec.key();
        if key.id == 0 || key.version == 0 {
            return Err(invalid("integer codec ID and version must be non-zero"));
        }
        let name = codec.name();
        if name.is_empty()
            || name.len() > 48
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte)
            })
        {
            return Err(invalid("integer codec name is not a bounded stable token"));
        }
        if self.codecs.len() >= MAX_CODECS || self.codecs.contains_key(&key) {
            return Err(invalid(
                "integer codec registry capacity or uniqueness violation",
            ));
        }
        codec.maximum_encoded_bytes(0)?;
        self.codecs.insert(key, codec);
        Ok(())
    }
}

impl Default for IntegerCodecRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_INTEGER_CODEC", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Extension(IntegerCodecKey);

    impl IntegerCodec for Extension {
        fn key(&self) -> IntegerCodecKey {
            self.0
        }

        fn name(&self) -> &'static str {
            "test_extension"
        }

        fn maximum_encoded_bytes(&self, values: usize) -> Result<usize> {
            values
                .checked_mul(8)
                .ok_or_else(|| StableError::new("TEST_LIMIT", "test bound overflow"))
        }

        fn encode(
            &self,
            values: &[u64],
            limits: &IntegerCodecLimits,
        ) -> Result<EncodedIntegerColumn> {
            crate::encode_integer_column(values, limits)
        }

        fn decode(
            &self,
            bytes: &[u8],
            limits: &IntegerCodecLimits,
        ) -> Result<(Vec<u64>, IntegerCodecReceipt)> {
            crate::decode_integer_column(bytes, limits)
        }
    }

    #[test]
    fn extension_namespace_and_dynamic_dispatch_are_bounded() {
        let mut registry = IntegerCodecRegistry::with_builtins();
        assert_eq!(registry.len(), 1);
        assert_eq!(
            registry
                .register(Arc::new(Extension(IntegerCodecKey { id: 2, version: 1 })))
                .unwrap_err()
                .code,
            "INVALID_INTEGER_CODEC"
        );
        let key = IntegerCodecKey {
            id: FIRST_EXTENSION_CODEC_ID,
            version: 7,
        };
        registry.register(Arc::new(Extension(key))).unwrap();
        assert_eq!(registry.require(key).unwrap().name(), "test_extension");
        assert_eq!(
            registry
                .register(Arc::new(Extension(key)))
                .unwrap_err()
                .code,
            "INVALID_INTEGER_CODEC"
        );
        assert_eq!(
            registry
                .require(IntegerCodecKey {
                    id: FIRST_EXTENSION_CODEC_ID + 1,
                    version: 1,
                })
                .unwrap_err()
                .code,
            "INTEGER_CODEC_UNAVAILABLE"
        );
    }
}
