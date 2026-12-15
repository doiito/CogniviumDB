//! Durable, HDD-seekable quarantine expiry for staged observations.

mod batch;
mod format;
mod policy;
mod read_work;
mod reaper;
mod selector;
mod verify;

pub use policy::ObservationQuarantineConfig;

pub(in crate::engine) use batch::{
    apply_expiry_batch, current_expiry_transitions, expiry_batch_idempotency_key,
    maximum_batch_size, prepare_expiry_batch, validate_batch_envelope, validate_batch_shape,
    validate_expiry_batch_request,
};
pub(in crate::engine) use format::append_schedule_transition;
pub(in crate::engine) use policy::{
    expire_observation, quarantine_for_status, validate_expiration_envelope,
    validate_expiration_predecessor, validate_observation_shape,
};
pub(in crate::engine) use read_work::ExpiryReadWork;
pub(in crate::engine) use reaper::internal_idempotency_prefix;
pub(in crate::engine) use selector::{ExpiryCandidate, ExpirySelectionContext};
pub(in crate::engine) use verify::{
    verify_persistent_schedule, verify_persistent_schedule_with_deadline,
};

mod lifecycle;
#[cfg(test)]
mod tests;
use lifecycle::ObservationLifecycle;
