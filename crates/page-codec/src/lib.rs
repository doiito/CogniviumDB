//! Versioned, bounded page-codec dispatch shared by persistent formats.
#![forbid(unsafe_code)]

mod builtins;
mod pool;
mod registry;

pub use pool::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecUsage};
pub use registry::{
    BUILTIN_CODEC_VERSION, CODEC_RAW, CODEC_ZSTD_LEVEL1, FIRST_EXTENSION_CODEC_ID, PageCodec,
    PageCodecDecoder, PageCodecEncoder, PageCodecKey, PageCodecRegistry,
};
