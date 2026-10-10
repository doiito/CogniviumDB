//! Worker admission belongs to the actual queued/executing work, not its caller.
use std::sync::Arc;

use cognivium_common::MemoryReservation;

use crate::{Database, Error, api::ApiError};

pub(super) const DISPATCH_MEMORY_BYTES: usize = 8192;

pub(super) async fn run<T: Send + 'static>(
    db: Arc<Database>,
    input: MemoryReservation,
    worker: impl FnOnce(Arc<Database>, MemoryReservation) -> T + Send + 'static,
    worker_error: fn() -> Error,
) -> Result<T, ApiError> {
    let dispatch = db.reserve_retention_input(DISPATCH_MEMORY_BYTES)?;
    tokio::task::spawn_blocking(move || {
        let _input = input;
        // Explicit dispatch ownership lets progress-error bodies retain their
        // allocation after the worker exits. Normal closures simply drop it.
        worker(db, dispatch)
    })
    .await
    .map_err(|_| ApiError::from(worker_error()))
}
