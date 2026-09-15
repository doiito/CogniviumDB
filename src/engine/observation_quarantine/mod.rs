//! Durable, HDD-seekable quarantine expiry for staged observations.

mod format;
mod policy;
mod reaper;
mod selector;
mod verify;

pub use policy::ObservationQuarantineConfig;

pub(in crate::engine) use format::append_schedule_transition;
pub(in crate::engine) use policy::{
    expire_observation, quarantine_for_status, validate_expiration_envelope,
    validate_observation_shape,
};
pub(in crate::engine) use reaper::internal_idempotency_prefix;
pub(in crate::engine) use verify::verify_persistent_schedule;

#[cfg(test)]
mod tests;
