use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::slice;

use crate::arrow_stream::{self, ArrowArrayStream};
use crate::budget::OwnedInput;
use crate::dispatch;
use crate::failure::Failure;
use crate::registry;
use crate::types::{ABI_VERSION, MAX_EXECUTE_BYTES, MAX_OPEN_CONFIG_BYTES};
use crate::{CogniviumBuffer, CogniviumHandle, Operation, Status};

#[unsafe(no_mangle)]
pub extern "C" fn cognivium_abi_version() -> u32 {
    ABI_VERSION
}

/// # Safety
///
/// Non-null input pointers must reference `config_len` readable bytes for the duration of this
/// call. `handle_out` and `error_out` must be valid, writable, non-overlapping pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cognivium_v1_open(
    config: *const u8,
    config_len: usize,
    handle_out: *mut CogniviumHandle,
    error_out: *mut CogniviumBuffer,
) -> u32 {
    if handle_out.is_null() || error_out.is_null() {
        return Status::InvalidArgument.code();
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: This function's caller contract requires the input range to be readable.
        let config = unsafe { copy_input(config, config_len, MAX_OPEN_CONFIG_BYTES) }?;
        let database = dispatch::open_database(config.as_slice())?;
        registry::insert_database(database)
    }));
    match result {
        Ok(Ok(handle)) => {
            // SAFETY: Non-null writable outputs are required by this function's caller contract.
            unsafe {
                ptr::write(handle_out, handle);
                ptr::write(error_out, CogniviumBuffer::empty());
            }
            Status::Ok.code()
        }
        Ok(Err(failure)) => {
            // SAFETY: Non-null writable handle output is checked above.
            unsafe { ptr::write(handle_out, 0) };
            // SAFETY: Non-null writable buffer output is checked above.
            unsafe { install_failure(error_out, failure) }
        }
        Err(_) => {
            // SAFETY: Non-null writable handle output is checked above.
            unsafe { ptr::write(handle_out, 0) };
            // SAFETY: Non-null writable buffer output is checked above.
            unsafe { install_panic(error_out) }
        }
    }
}

/// # Safety
///
/// `error_out` must point to writable storage and must not alias internal database state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cognivium_v1_close(
    handle: CogniviumHandle,
    error_out: *mut CogniviumBuffer,
) -> u32 {
    if error_out.is_null() {
        return Status::InvalidArgument.code();
    }
    match catch_unwind(AssertUnwindSafe(|| registry::remove_database(handle))) {
        Ok(Ok(())) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { ptr::write(error_out, CogniviumBuffer::empty()) };
            Status::Ok.code()
        }
        Ok(Err(failure)) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_failure(error_out, failure) }
        }
        Err(_) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_panic(error_out) }
        }
    }
}

/// # Safety
///
/// Non-null input pointers must reference `input_len` readable bytes for this call. `output` must
/// point to writable storage and must not overlap the input range.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cognivium_v1_execute_json(
    handle: CogniviumHandle,
    operation: u32,
    input: *const u8,
    input_len: usize,
    output: *mut CogniviumBuffer,
) -> u32 {
    if output.is_null() {
        return Status::InvalidArgument.code();
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let operation = Operation::try_from(operation).map_err(|()| {
            Failure::invalid("INVALID_OPERATION", "operation ID is not defined by ABI v1")
                .with_status(Status::InvalidOperation)
        })?;
        // SAFETY: This function's caller contract requires the input range to be readable.
        let input = unsafe { copy_input(input, input_len, MAX_EXECUTE_BYTES) }?;
        let database = registry::database(handle)?;
        dispatch::execute(&database, operation, input.as_slice())
    }));
    match result {
        Ok(Ok(bytes)) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_bytes(output, bytes, Status::Ok) }
        }
        Ok(Err(failure)) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_failure(output, failure) }
        }
        Err(_) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_panic(output) }
        }
    }
}

/// # Safety
///
/// `output` must point to writable storage and must not alias internal database state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cognivium_v1_refresh_security(
    handle: CogniviumHandle,
    output: *mut CogniviumBuffer,
) -> u32 {
    if output.is_null() {
        return Status::InvalidArgument.code();
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let database = registry::database(handle)?;
        dispatch::refresh_security(&database)
    }));
    match result {
        Ok(Ok(bytes)) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_bytes(output, bytes, Status::Ok) }
        }
        Ok(Err(failure)) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_failure(output, failure) }
        }
        Err(_) => {
            // SAFETY: Non-null writable output is checked above.
            unsafe { install_panic(output) }
        }
    }
}

/// # Safety
///
/// Non-null `input` must reference `input_len` readable bytes for this call.
/// `stream_out` and `error_out` must be distinct writable, uninitialized
/// storage. A successful stream must be released through its C Stream callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cognivium_v1_query_arrow(
    handle: CogniviumHandle,
    input: *const u8,
    input_len: usize,
    stream_out: *mut ArrowArrayStream,
    error_out: *mut CogniviumBuffer,
) -> u32 {
    if stream_out.is_null() || error_out.is_null() {
        return Status::InvalidArgument.code();
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The caller promises a bounded readable input range.
        let input = unsafe { copy_input(input, input_len, MAX_EXECUTE_BYTES) }?;
        let database = registry::database(handle)?;
        arrow_stream::open(database, input)
    }));
    match result {
        Ok(Ok(stream)) => {
            // SAFETY: Both non-null outputs are distinct writable storage.
            unsafe {
                ptr::write(stream_out, stream);
                ptr::write(error_out, CogniviumBuffer::empty());
            }
            Status::Ok.code()
        }
        Ok(Err(failure)) => {
            // SAFETY: Both non-null outputs are distinct writable storage.
            unsafe {
                ptr::write(stream_out, ArrowArrayStream::empty());
                install_failure(error_out, failure)
            }
        }
        Err(_) => {
            // SAFETY: Both non-null outputs are distinct writable storage.
            unsafe {
                ptr::write(stream_out, ArrowArrayStream::empty());
                install_panic(error_out)
            }
        }
    }
}

/// # Safety
///
/// `buffer` must be writable and either empty or an unchanged value returned by this library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cognivium_v1_buffer_free(buffer: *mut CogniviumBuffer) -> u32 {
    if buffer.is_null() {
        return Status::InvalidArgument.code();
    }
    // SAFETY: The caller contract requires a readable and writable buffer structure.
    let value = unsafe { ptr::read(buffer) };
    match catch_unwind(AssertUnwindSafe(|| registry::release_buffer(value))) {
        Ok(Ok(())) => {
            // SAFETY: The caller contract requires a writable buffer structure.
            unsafe { ptr::write(buffer, CogniviumBuffer::empty()) };
            Status::Ok.code()
        }
        Ok(Err(failure)) => failure.status.code(),
        Err(_) => Status::Panic.code(),
    }
}

unsafe fn copy_input(
    pointer: *const u8,
    length: usize,
    maximum: usize,
) -> Result<OwnedInput, Failure> {
    if length > maximum || length > isize::MAX as usize {
        return Err(Failure::invalid(
            "INPUT_TOO_LARGE",
            format!("input exceeds {maximum} bytes"),
        ));
    }
    if length == 0 {
        return OwnedInput::copy_from(&[]);
    }
    if pointer.is_null() {
        return Err(Failure::invalid(
            "INVALID_POINTER",
            "non-empty input requires a non-null pointer",
        ));
    }
    // SAFETY: Length is non-zero, bounded by isize::MAX, and the caller promises a readable range.
    OwnedInput::copy_from(unsafe { slice::from_raw_parts(pointer, length) })
}

unsafe fn install_failure(output: *mut CogniviumBuffer, failure: Failure) -> u32 {
    let status = failure.status;
    // SAFETY: Callers validate the writable output pointer before invoking this helper.
    unsafe { install_bytes(output, failure.json(), status) }
}

unsafe fn install_panic(output: *mut CogniviumBuffer) -> u32 {
    let failure = Failure {
        status: Status::Panic,
        code: "PANIC".to_owned(),
        retryable: false,
        message: "panic contained at the C ABI boundary".to_owned(),
    };
    // SAFETY: Callers validate the writable output pointer before invoking this helper.
    unsafe { install_failure(output, failure) }
}

unsafe fn install_bytes(output: *mut CogniviumBuffer, bytes: Vec<u8>, status: Status) -> u32 {
    match registry::allocate_buffer(bytes) {
        Ok(buffer) => {
            // SAFETY: Callers validate the writable output pointer before invoking this helper.
            unsafe { ptr::write(output, buffer) };
            status.code()
        }
        Err(failure) => {
            // SAFETY: Callers validate the writable output pointer before invoking this helper.
            unsafe { ptr::write(output, CogniviumBuffer::empty()) };
            failure.status.code()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    fn bytes(buffer: &CogniviumBuffer) -> &[u8] {
        if buffer.len == 0 {
            return &[];
        }
        // SAFETY: The test only reads live buffers returned by the ABI before freeing them.
        unsafe { slice::from_raw_parts(buffer.data, buffer.len) }
    }

    #[test]
    fn abi_rejects_nulls_unknown_operations_and_invalid_handles() {
        let mut output = CogniviumBuffer::empty();
        // SAFETY: Output points to writable storage and the empty input permits a null pointer.
        let status = unsafe { cognivium_v1_execute_json(1, 999, ptr::null(), 0, &raw mut output) };
        assert_eq!(status, Status::InvalidOperation.code());
        assert!(String::from_utf8_lossy(bytes(&output)).contains("INVALID_OPERATION"));
        // SAFETY: Buffer is the unchanged value returned by this library.
        assert_eq!(unsafe { cognivium_v1_buffer_free(&raw mut output) }, 0);

        // SAFETY: Output points to writable storage; non-empty null input is intentionally invalid.
        let status = unsafe {
            cognivium_v1_execute_json(1, Operation::Query as u32, ptr::null(), 1, &raw mut output)
        };
        assert_eq!(status, Status::InvalidArgument.code());
        assert!(String::from_utf8_lossy(bytes(&output)).contains("INVALID_POINTER"));
        // SAFETY: Buffer is the unchanged value returned by this library.
        assert_eq!(unsafe { cognivium_v1_buffer_free(&raw mut output) }, 0);

        let input = br#"{"tenant":"tenant-a","request":{"cypher":"RETURN 1"}}"#;
        // SAFETY: Input and output point to valid, non-overlapping storage.
        let status = unsafe {
            cognivium_v1_execute_json(
                u64::MAX,
                Operation::Query as u32,
                input.as_ptr(),
                input.len(),
                &raw mut output,
            )
        };
        assert_eq!(status, Status::InvalidHandle.code());
        // SAFETY: Buffer is the unchanged value returned by this library.
        assert_eq!(unsafe { cognivium_v1_buffer_free(&raw mut output) }, 0);
    }

    #[test]
    fn open_execute_close_and_buffer_lifecycle_are_stable() {
        let directory = tempfile::tempdir().unwrap();
        let config =
            serde_json::to_vec(&serde_json::json!({"data_dir": directory.path()})).unwrap();
        let mut handle = 0;
        let mut output = CogniviumBuffer::empty();
        // SAFETY: All pointers refer to valid, non-overlapping storage for this call.
        assert_eq!(
            unsafe {
                cognivium_v1_open(
                    config.as_ptr(),
                    config.len(),
                    &raw mut handle,
                    &raw mut output,
                )
            },
            0
        );
        assert_ne!(handle, 0);
        assert_eq!(output.len, 0);

        let request = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-resource-1",
          "request":{"id":"ffi-resource","payload":{"kind":"resource","iri":"urn:ffi","scope":"test"}}
        }"#;
        // SAFETY: All pointers refer to valid, non-overlapping storage for this call.
        assert_eq!(
            unsafe {
                cognivium_v1_execute_json(
                    handle,
                    Operation::UpsertResource as u32,
                    request.as_ptr(),
                    request.len(),
                    &raw mut output,
                )
            },
            0
        );
        assert!(String::from_utf8_lossy(bytes(&output)).contains("ffi-resource"));
        let copied = output;
        // SAFETY: Buffer is the unchanged value returned by this library.
        assert_eq!(unsafe { cognivium_v1_buffer_free(&raw mut output) }, 0);
        assert_eq!(
            registry::release_buffer(copied).unwrap_err().status,
            Status::InvalidBuffer
        );

        // SAFETY: Error output points to writable storage.
        assert_eq!(unsafe { cognivium_v1_close(handle, &raw mut output) }, 0);
        // SAFETY: Error output points to writable storage.
        assert_eq!(
            unsafe { cognivium_v1_close(handle, &raw mut output) },
            Status::InvalidHandle.code()
        );
        // SAFETY: Buffer is the unchanged value returned by this library.
        assert_eq!(unsafe { cognivium_v1_buffer_free(&raw mut output) }, 0);
    }

    #[test]
    fn execute_and_close_race_returns_only_defined_statuses() {
        static REQUEST: &[u8] = br#"{"tenant":"tenant-a","request":{"id":"missing-resource"}}"#;
        let directory = tempfile::tempdir().unwrap();
        let config =
            serde_json::to_vec(&serde_json::json!({"data_dir": directory.path()})).unwrap();
        let mut handle = 0;
        let mut output = CogniviumBuffer::empty();
        // SAFETY: All pointers refer to valid, non-overlapping storage for this call.
        assert_eq!(
            unsafe {
                cognivium_v1_open(
                    config.as_ptr(),
                    config.len(),
                    &raw mut handle,
                    &raw mut output,
                )
            },
            0
        );
        let barrier = Arc::new(Barrier::new(2));
        let worker_barrier = barrier.clone();
        let worker = std::thread::spawn(move || {
            worker_barrier.wait();
            for _ in 0..100 {
                let mut output = CogniviumBuffer::empty();
                // SAFETY: Static input and local output are valid and non-overlapping.
                let status = unsafe {
                    cognivium_v1_execute_json(
                        handle,
                        Operation::GetResource as u32,
                        REQUEST.as_ptr(),
                        REQUEST.len(),
                        &raw mut output,
                    )
                };
                assert!(matches!(
                    status,
                    value if value == Status::DatabaseError.code()
                        || value == Status::InvalidHandle.code()
                ));
                // SAFETY: Output is the unchanged value returned by this library.
                assert_eq!(unsafe { cognivium_v1_buffer_free(&raw mut output) }, 0);
            }
        });
        barrier.wait();
        // SAFETY: Error output points to writable storage.
        assert_eq!(unsafe { cognivium_v1_close(handle, &raw mut output) }, 0);
        worker.join().unwrap();
    }
}
