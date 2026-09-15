#![forbid(unsafe_code)]

mod format;
mod portable;
mod registry;
mod runtime;

pub use format::{
    EncodedIntegerColumn, IntegerCodecLimits, IntegerCodecReceipt, decode_integer_column,
    decode_integer_selection, encode_integer_column, verify_integer_column,
};
pub use registry::{
    BUILTIN_CODEC_VERSION, CODEC_FOR_BITPACK, FIRST_EXTENSION_CODEC_ID, IntegerCodec,
    IntegerCodecKey, IntegerCodecRegistry,
};
pub use runtime::{IntegerKernelInfo, IntegerKernelPolicy, IntegerKernelRuntime};

#[cfg(test)]
mod bench;
