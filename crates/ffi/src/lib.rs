#![deny(unsafe_op_in_unsafe_fn)]

mod abi;
mod arrow_stream;
mod budget;
mod dispatch;
mod failure;
mod registry;
mod security;
mod types;

pub use abi::{
    cognivium_abi_version, cognivium_v1_buffer_free, cognivium_v1_close, cognivium_v1_execute_json,
    cognivium_v1_open, cognivium_v1_query_arrow, cognivium_v1_refresh_security,
};
pub use arrow_stream::ArrowArrayStream;
pub use types::{CogniviumBuffer, CogniviumHandle, Operation, Status};
