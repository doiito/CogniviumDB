use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

#[derive(Debug, Clone)]
pub(crate) struct RequestGovernor {
    permits: Arc<Semaphore>,
}

#[derive(Debug)]
pub(crate) struct RequestPermit {
    _permit: OwnedSemaphorePermit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionError {
    Busy,
    Closed,
}

impl RequestGovernor {
    pub(crate) fn new(max_requests: usize) -> Self {
        debug_assert!(max_requests > 0);
        Self {
            permits: Arc::new(Semaphore::new(max_requests)),
        }
    }

    pub(crate) fn try_admit(&self) -> Result<RequestPermit, AdmissionError> {
        Arc::clone(&self.permits)
            .try_acquire_owned()
            .map(|permit| RequestPermit { _permit: permit })
            .map_err(|error| match error {
                TryAcquireError::NoPermits => AdmissionError::Busy,
                TryAcquireError::Closed => AdmissionError::Closed,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_is_exact_and_drop_restores_admission() {
        let governor = RequestGovernor::new(2);
        let first = governor.try_admit().unwrap();
        let second = governor.try_admit().unwrap();
        assert_eq!(governor.try_admit().unwrap_err(), AdmissionError::Busy);

        drop(first);
        let replacement = governor.try_admit().unwrap();
        assert_eq!(governor.try_admit().unwrap_err(), AdmissionError::Busy);

        drop((second, replacement));
        let first = governor.try_admit().unwrap();
        let second = governor.try_admit().unwrap();
        drop((first, second));
    }
}
