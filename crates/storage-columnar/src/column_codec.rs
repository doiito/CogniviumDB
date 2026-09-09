use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_membership::{FilterAlgorithm, FilterRegistry};

pub const CODEC_DICTIONARY: u16 = 1;
pub const CODEC_U32: u16 = 2;
pub const CODEC_DELTA_VARINT: u16 = 3;
pub const CODEC_RLE: u16 = 4;
pub const CODEC_BITMAP: u16 = 5;
pub const CODEC_U64_OFFSETS: u16 = 6;
pub const CODEC_PAGED_BYTES: u16 = 7;
pub const CODEC_MEMBERSHIP: u16 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnCodecCapability {
    Dictionary,
    FixedWidth,
    DeltaInteger,
    RunLength,
    Bitmap,
    Offset,
    PagedBytes,
    Extension,
}

pub trait ColumnCodec: Debug + Send + Sync {
    fn id(&self) -> u16;

    fn version(&self) -> u16;

    fn capability(&self) -> ColumnCodecCapability;

    fn validate_parameters(&self, parameters: &[u8]) -> Result<()>;
}

#[derive(Debug, Clone, Default)]
pub struct ColumnCodecRegistry {
    codecs: BTreeMap<u16, Arc<dyn ColumnCodec>>,
    filters: FilterRegistry,
}

impl ColumnCodecRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry.filters = FilterRegistry::with_builtins();
        for (id, capability) in [
            (CODEC_DICTIONARY, ColumnCodecCapability::Dictionary),
            (CODEC_U32, ColumnCodecCapability::FixedWidth),
            (CODEC_DELTA_VARINT, ColumnCodecCapability::DeltaInteger),
            (CODEC_RLE, ColumnCodecCapability::RunLength),
            (CODEC_BITMAP, ColumnCodecCapability::Bitmap),
            (CODEC_U64_OFFSETS, ColumnCodecCapability::Offset),
            (CODEC_PAGED_BYTES, ColumnCodecCapability::PagedBytes),
            (CODEC_MEMBERSHIP, ColumnCodecCapability::Extension),
        ] {
            registry
                .register(Arc::new(BuiltinCodec { id, capability }))
                .expect("built-in column codec IDs are unique and non-zero");
        }
        registry
    }

    pub fn register_filter(&mut self, algorithm: Arc<dyn FilterAlgorithm>) -> Result<()> {
        self.filters.register(algorithm)
    }

    pub fn filters(&self) -> &FilterRegistry {
        &self.filters
    }

    pub fn register(&mut self, codec: Arc<dyn ColumnCodec>) -> Result<()> {
        if codec.id() == 0 || codec.version() == 0 {
            return Err(invalid("column codec ID and version must be non-zero"));
        }
        codec.validate_parameters(&[])?;
        if self.codecs.contains_key(&codec.id()) {
            return Err(invalid("column codec ID is already registered"));
        }
        self.codecs.insert(codec.id(), codec);
        Ok(())
    }

    pub fn codec(&self, id: u16) -> Option<&Arc<dyn ColumnCodec>> {
        self.codecs.get(&id)
    }

    pub(crate) fn require(
        &self,
        id: u16,
        expected: ColumnCodecCapability,
    ) -> Result<&dyn ColumnCodec> {
        let codec = self.codecs.get(&id).ok_or_else(|| {
            StableError::new(
                "INCOMPATIBLE_FORMAT",
                format!("required column codec {id} is not registered"),
            )
        })?;
        if codec.capability() != expected {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                format!("column codec {id} has an incompatible capability"),
            ));
        }
        codec.validate_parameters(&[])?;
        Ok(codec.as_ref())
    }
}

#[derive(Debug)]
struct BuiltinCodec {
    id: u16,
    capability: ColumnCodecCapability,
}

impl ColumnCodec for BuiltinCodec {
    fn id(&self) -> u16 {
        self.id
    }

    fn version(&self) -> u16 {
        1
    }

    fn capability(&self) -> ColumnCodecCapability {
        self.capability
    }

    fn validate_parameters(&self, parameters: &[u8]) -> Result<()> {
        if parameters.is_empty() {
            Ok(())
        } else {
            Err(invalid("built-in column codec parameters must be empty"))
        }
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_COLUMN_CODEC", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct ExtensionCodec;

    impl ColumnCodec for ExtensionCodec {
        fn id(&self) -> u16 {
            1024
        }

        fn version(&self) -> u16 {
            1
        }

        fn capability(&self) -> ColumnCodecCapability {
            ColumnCodecCapability::Extension
        }

        fn validate_parameters(&self, parameters: &[u8]) -> Result<()> {
            if parameters.is_empty() {
                Ok(())
            } else {
                Err(invalid("extension parameters are invalid"))
            }
        }
    }

    #[test]
    fn registry_rejects_duplicates_and_preserves_dynamic_dispatch() {
        let mut registry = ColumnCodecRegistry::with_builtins();
        registry.register(Arc::new(ExtensionCodec)).unwrap();
        assert_eq!(
            registry.codec(1024).unwrap().capability(),
            ColumnCodecCapability::Extension
        );
        assert_eq!(
            registry
                .register(Arc::new(ExtensionCodec))
                .unwrap_err()
                .code,
            "INVALID_COLUMN_CODEC"
        );
        assert_eq!(
            registry
                .require(CODEC_PAGED_BYTES, ColumnCodecCapability::Dictionary)
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
    }
}
