//! Original admitted storage ownership across an external preparation phase.

use super::*;
use crate::engine::persistence::OwnedStorageRecordBatch;
use cognivium_storage_local::{EncryptedPrepare, EncryptedPreparePressure};

pub(super) enum PreparedStorage {
    Admitted(Box<dyn PreparedWrite>),
    Detached(Box<cognivium_storage_local::DetachedPreparedWrite>),
    Pressure(Box<StoragePressure>),
    Refused,
}

pub(super) struct StoragePressure {
    ticket: Option<Box<EncryptedPreparePressure>>,
    batch: OwnedStorageRecordBatch,
    _security_history: Option<MemoryReservation>,
    _owner: MemoryReservation,
}

impl PreparedStorage {
    pub(super) fn from_prepare(
        prepared: EncryptedPrepare,
        security_history: Option<MemoryReservation>,
        batch: OwnedStorageRecordBatch,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        match prepared {
            EncryptedPrepare::Admitted(write) => {
                drop(batch);
                drop(security_history);
                Ok(Self::Admitted(write))
            }
            EncryptedPrepare::Pressure(ticket) => {
                let bytes = std::mem::size_of::<StoragePressure>()
                    .checked_add(4 * std::mem::size_of::<usize>())
                    .ok_or_else(|| Error::Conflict("pressure ownership overflow".into()))?;
                let owner = memory.reserve(bytes).map_err(storage_error)?;
                Ok(Self::Pressure(Box::new(StoragePressure {
                    ticket: Some(ticket),
                    batch,
                    _security_history: security_history,
                    _owner: owner,
                })))
            }
        }
    }

    pub(super) fn needs_pressure(&self) -> bool {
        matches!(self, Self::Pressure(_))
    }

    /// Keep the original tagged ticket available even on refusal: Index must
    /// still resolve a concurrent identical commit and its artifact ownership.
    pub(super) fn resume_pressure(
        &mut self,
        storage: &LocalStorage,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        let Self::Pressure(mut pressure) = std::mem::replace(self, Self::Refused) else {
            return Err(continuation_required());
        };
        let ticket = pressure.ticket.take().ok_or_else(continuation_required)?;
        // The box retains all original buffer fees through the actual external
        // work and its error/unwind paths. No batch is encoded or planned again.
        let admitted = storage
            .resume_encrypted_prepare(*ticket, pressure.batch.batch()?, deadline)
            .map_err(|error| {
                if matches!(
                    error.code.as_str(),
                    "DEADLINE_EXCEEDED" | "IO_ADMISSION_TIMEOUT"
                ) && deadline.is_some_and(|deadline| deadline.check().is_err())
                {
                    Error::DeadlineExceeded
                } else {
                    continuation_error(error)
                }
            })?;
        *self = Self::Admitted(admitted);
        Ok(())
    }

    pub(super) fn detach(self, storage: &LocalStorage, deadline: Option<Deadline>) -> Result<Self> {
        match self {
            Self::Admitted(write) => storage
                .detach_prepared_write_with_optional_deadline(write, deadline)
                .map(|write| Self::Detached(Box::new(write)))
                .map_err(continuation_error),
            Self::Detached(_) => Err(Error::Conflict(
                "storage candidate is already detached".into(),
            )),
            Self::Pressure(_) | Self::Refused => Err(continuation_required()),
        }
    }

    pub(super) fn reattach(
        self,
        storage: &LocalStorage,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        match self {
            Self::Detached(write) => storage
                .reattach_prepared_write_with_optional_deadline(*write, deadline)
                .map(Self::Admitted)
                .map_err(continuation_error),
            Self::Admitted(_) => Err(Error::Conflict("storage candidate was not detached".into())),
            Self::Pressure(_) | Self::Refused => Err(continuation_required()),
        }
    }

    pub(super) fn into_admitted(self) -> Result<Box<dyn PreparedWrite>> {
        match self {
            Self::Admitted(write) => Ok(write),
            Self::Detached(_) => Err(Error::Conflict(
                "detached storage candidate cannot commit".into(),
            )),
            Self::Pressure(_) | Self::Refused => Err(continuation_required()),
        }
    }
}

fn continuation_required() -> Error {
    Error::Backpressure {
        code: "STORAGE_PREPARE_CONTINUATION_REQUIRED".into(),
        message: "encrypted Storage pressure continuation has not admitted its original batch"
            .into(),
    }
}

fn continuation_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        storage_error(error)
    }
}
