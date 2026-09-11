//! Versioned, bounded page-codec dispatch shared by persistent formats.
#![forbid(unsafe_code)]

mod builtins;
mod lz4_fast;
mod pool;
mod registry;
mod runtime;

pub use pool::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecUsage};
pub use registry::{
    BUILTIN_CODEC_VERSION, CODEC_LZ4_FAST, CODEC_RAW, CODEC_ZSTD_LEVEL1, FIRST_EXTENSION_CODEC_ID,
    PageCodec, PageCodecDecoder, PageCodecEncoder, PageCodecKey, PageCodecRegistry,
};
pub use runtime::{
    DEFAULT_ISOLATED_SESSION_MEMORY_BYTES, PageCodecMemorySnapshot, PageCodecRuntime,
};
