//! Authenticated, bounded Arrow C Stream adapter. The C caller owns structure
//! storage; each exported array independently owns its governed batch lease.
use std::ffi::{CString, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{Array, StructArray};
use arrow_data::ffi::FFI_ArrowArray;
use arrow_schema::SchemaRef;
use arrow_schema::ffi::FFI_ArrowSchema;
use cogniviumdb::model::{QueryPageExecution, QueryRequest};
use cogniviumdb::{AuthorizedQueryBatch, Deadline, GovernedQueryBatchCursor};
use serde::Deserialize;
use zeroize::{Zeroize, Zeroizing};

use crate::budget::OwnedInput;
use crate::dispatch::FfiDatabase;
use crate::failure::Failure;

#[repr(C)]
pub struct ArrowArrayStream {
    pub get_schema:
        Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut FFI_ArrowSchema) -> c_int>,
    pub get_next: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut FFI_ArrowArray) -> c_int>,
    pub get_last_error: Option<unsafe extern "C" fn(*mut ArrowArrayStream) -> *const c_char>,
    pub release: Option<unsafe extern "C" fn(*mut ArrowArrayStream)>,
    pub private_data: *mut c_void,
}

impl std::fmt::Debug for ArrowArrayStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowArrayStream")
            .field("released", &self.release.is_none())
            .finish_non_exhaustive()
    }
}

impl ArrowArrayStream {
    pub const fn empty() -> Self {
        Self {
            get_schema: None,
            get_next: None,
            get_last_error: None,
            release: None,
            private_data: ptr::null_mut(),
        }
    }
}

// C Stream is five pointers on all supported ABIs. This assertion catches
// upstream layout changes before our C header or Rust consumer can drift.
const _: [(); std::mem::size_of::<FFI_ArrowArrayStream>()] =
    [(); std::mem::size_of::<ArrowArrayStream>()];
const _: [(); std::mem::align_of::<FFI_ArrowArrayStream>()] =
    [(); std::mem::align_of::<ArrowArrayStream>()];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    initiator_bearer_token: SensitiveString,
    #[serde(default)]
    purpose: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
    request: QueryRequest,
    #[serde(default = "default_page_rows")]
    page_rows: usize,
    #[serde(default)]
    execution: QueryPageExecution,
}

const fn default_page_rows() -> usize {
    256
}

#[derive(Deserialize)]
#[serde(transparent)]
struct SensitiveString(String);

impl Drop for SensitiveString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

struct StreamState {
    database: Arc<FfiDatabase>,
    cursor: Option<GovernedQueryBatchCursor>,
    schema: SchemaRef,
    credential: Zeroizing<Vec<u8>>,
    purpose: Option<String>,
    workspace: Option<String>,
    deadline: Deadline,
    last_error: Option<CString>,
    _input: OwnedInput,
}

struct ArrayOwner {
    original_release: unsafe extern "C" fn(*mut FFI_ArrowArray),
    original_private_data: *mut c_void,
    _batch: AuthorizedQueryBatch,
}

pub(crate) fn open(
    database: Arc<FfiDatabase>,
    input: OwnedInput,
) -> Result<ArrowArrayStream, Failure> {
    let request: Request = serde_json::from_slice(input.as_slice())?;
    let millis = request.request.deadline_ms;
    if !(1..=30_000).contains(&millis) {
        return Err(Failure::invalid(
            "INVALID_DEADLINE",
            "Arrow stream deadline must be 1..=30000 ms",
        ));
    }
    let deadline = Deadline::after(Duration::from_millis(millis));
    // Authenticate before compiling the user query or creating page state.
    database.authorize_query(
        request.initiator_bearer_token.0.as_bytes(),
        request.purpose.as_deref(),
        request.workspace.as_deref(),
        deadline,
    )?;
    let cursor = database
        .governed_query_batch_cursor(request.request, request.page_rows, request.execution)
        .map_err(Failure::from)?;
    let schema = cursor.schema();
    let state = Box::new(StreamState {
        database,
        cursor: Some(cursor),
        schema,
        credential: Zeroizing::new(request.initiator_bearer_token.0.as_bytes().to_vec()),
        purpose: request.purpose,
        workspace: request.workspace,
        deadline,
        last_error: None,
        _input: input,
    });
    Ok(ArrowArrayStream {
        get_schema: Some(get_schema),
        get_next: Some(get_next),
        get_last_error: Some(get_last_error),
        release: Some(release_stream),
        private_data: Box::into_raw(state).cast(),
    })
}

unsafe fn state(stream: *mut ArrowArrayStream) -> Option<&'static mut StreamState> {
    if stream.is_null() {
        return None;
    }
    // SAFETY: The caller supplies live stream storage and callbacks are serialized.
    let private = unsafe { (*stream).private_data.cast::<StreamState>() };
    if private.is_null() {
        return None;
    }
    // SAFETY: `open` owns this Box until `release_stream` clears private_data.
    Some(unsafe { &mut *private })
}

unsafe extern "C" fn get_schema(stream: *mut ArrowArrayStream, out: *mut FFI_ArrowSchema) -> c_int {
    if out.is_null() {
        return libc::EINVAL;
    }
    // SAFETY: The caller provides writable, uninitialized ArrowSchema storage.
    unsafe { ptr::write(out, FFI_ArrowSchema::empty()) };
    let Some(state) = (unsafe { state(stream) }) else {
        return libc::EINVAL;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        FFI_ArrowSchema::try_from(state.schema.as_ref())
            .map_err(|_| Failure::internal("Arrow schema export failed"))
    }));
    match result {
        Ok(Ok(schema)) => {
            state.last_error = None;
            // SAFETY: The caller provides writable, uninitialized ArrowSchema storage.
            unsafe { ptr::write(out, schema) };
            0
        }
        Ok(Err(error)) => fail(state, error),
        Err(_) => fail(state, Failure::internal("Arrow schema callback panicked")),
    }
}

unsafe extern "C" fn get_next(stream: *mut ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int {
    if out.is_null() {
        return libc::EINVAL;
    }
    // SAFETY: The caller provides writable, uninitialized ArrowArray storage.
    unsafe { ptr::write(out, FFI_ArrowArray::empty()) };
    let Some(state) = (unsafe { state(stream) }) else {
        return libc::EINVAL;
    };
    let result = catch_unwind(AssertUnwindSafe(|| next_array(state)));
    match result {
        Ok(Ok(Some(array))) => {
            state.last_error = None;
            // SAFETY: The caller provides writable, uninitialized ArrowArray storage.
            unsafe { ptr::write(out, array) };
            0
        }
        Ok(Ok(None)) => {
            state.last_error = None;
            // SAFETY: The caller provides writable, uninitialized ArrowArray storage.
            unsafe { ptr::write(out, FFI_ArrowArray::empty()) };
            0
        }
        Ok(Err(error)) => {
            state.cursor = None;
            fail(state, error)
        }
        Err(_) => {
            state.cursor = None;
            fail(state, Failure::internal("Arrow next callback panicked"))
        }
    }
}

fn next_array(state: &mut StreamState) -> Result<Option<FFI_ArrowArray>, Failure> {
    let Some(cursor) = &mut state.cursor else {
        return Ok(None);
    };
    let context = state.database.authorize_query(
        &state.credential,
        state.purpose.as_deref(),
        state.workspace.as_deref(),
        state.deadline,
    )?;
    let Some(batch) = cursor
        .next(&state.database, context)
        .map_err(Failure::from)?
    else {
        state.cursor = None;
        return Ok(None);
    };
    let data =
        StructArray::from(batch.value(&state.database).map_err(Failure::from)?.clone()).to_data();
    let mut array = FFI_ArrowArray::new(&data);
    let original_release = array
        .release()
        .ok_or_else(|| Failure::internal("Arrow exporter omitted array release"))?;
    let original_private_data = array.private_data();
    let owner = Box::new(ArrayOwner {
        original_release,
        original_private_data,
        _batch: batch,
    });
    // SAFETY: The wrapper callback restores both original fields before
    // chaining to Arrow's exporter release, then drops the batch lease.
    unsafe {
        array.set_private_data(Box::into_raw(owner).cast());
        array.set_release(Some(release_array));
    }
    Ok(Some(array))
}

unsafe extern "C" fn release_array(array: *mut FFI_ArrowArray) {
    if array.is_null() {
        return;
    }
    // SAFETY: The caller retains live ArrowArray storage until release.
    let array_ref = unsafe { &mut *array };
    if array_ref.release().is_none() || array_ref.private_data().is_null() {
        return;
    }
    // SAFETY: Only our wrapper callback is installed with an ArrayOwner pointer.
    let owner = unsafe { Box::from_raw(array_ref.private_data().cast::<ArrayOwner>()) };
    // SAFETY: Restore the exact callback/private_data pair from the exporter.
    unsafe {
        array_ref.set_private_data(owner.original_private_data);
        array_ref.set_release(Some(owner.original_release));
        (owner.original_release)(array);
    }
    drop(owner);
}

unsafe extern "C" fn get_last_error(stream: *mut ArrowArrayStream) -> *const c_char {
    let Some(state) = (unsafe { state(stream) }) else {
        return ptr::null();
    };
    state
        .last_error
        .as_ref()
        .map_or(ptr::null(), |value| value.as_ptr())
}

unsafe extern "C" fn release_stream(stream: *mut ArrowArrayStream) {
    if stream.is_null() {
        return;
    }
    // SAFETY: The C caller retains writable stream storage until release.
    let stream = unsafe { &mut *stream };
    if stream.release.is_none() || stream.private_data.is_null() {
        return;
    }
    let private = std::mem::replace(&mut stream.private_data, ptr::null_mut());
    stream.get_schema = None;
    stream.get_next = None;
    stream.get_last_error = None;
    stream.release = None;
    // SAFETY: `open` allocated exactly one StreamState for this pointer.
    drop(unsafe { Box::from_raw(private.cast::<StreamState>()) });
}

fn fail(state: &mut StreamState, error: Failure) -> c_int {
    state.last_error = CString::new(error.code).ok();
    match error.status {
        crate::Status::InvalidArgument | crate::Status::InvalidOperation => libc::EINVAL,
        crate::Status::ResourceExhausted => libc::ENOMEM,
        crate::Status::InvalidHandle => libc::EBADF,
        _ => libc::EIO,
    }
}
