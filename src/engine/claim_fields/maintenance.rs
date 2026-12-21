use super::*;
use cognivium_common::StableError;

#[derive(Debug)]
pub struct ClaimFieldMaintenanceControl {
    target: std::sync::Weak<RwLock<directory::Directory>>,
    budget: Mutex<ResourceBudget>,
    cancelled: Arc<AtomicBool>,
    rows: usize,
    bytes: usize,
}

#[derive(Debug)]
pub struct ClaimFieldMaintenanceReceipt {
    pub maintenance: IndexMaintenanceResponse,
    pub completion_deferred: bool,
    pub covered_versions: usize,
    pub remaining_work: usize,
    pub remaining_bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ClaimFieldRebuildError {
    #[error("{0}")]
    Operation(StableError),
    #[error("{0}")]
    Database(Error),
}

impl From<Error> for ClaimFieldRebuildError {
    fn from(error: Error) -> Self {
        match error {
            Error::CodedConflict { code, message } | Error::Backpressure { code, message } => {
                Self::Operation(StableError::new(code, message))
            }
            Error::DeadlineExceeded => Self::Operation(StableError::new(
                "DEADLINE_EXCEEDED",
                "field maintenance deadline exceeded",
            )),
            other => Self::Database(other),
        }
    }
}

impl Database {
    /// The caller owns scheduling and cancellation. Reusing a control never
    /// replenishes its work, byte allowance or absolute deadline.
    pub fn claim_field_maintenance_control(
        &self,
        budget: ResourceBudget,
        cancelled: Arc<AtomicBool>,
        max_batch_rows: usize,
        max_batch_materialized_bytes: usize,
    ) -> cognivium_common::Result<ClaimFieldMaintenanceControl> {
        if cancelled.load(Ordering::Acquire) {
            return Err(StableError::new(
                "OPERATION_CANCELLED",
                "field maintenance cancelled",
            ));
        }
        budget.check_deadline()?;
        if max_batch_rows == 0 || max_batch_materialized_bytes == 0 {
            return Err(StableError::new(
                "INVALID_INPUT",
                "positive row and byte limits required",
            ));
        }
        Ok(ClaimFieldMaintenanceControl {
            target: Arc::downgrade(&self.claim_fields),
            budget: Mutex::new(budget),
            cancelled,
            rows: max_batch_rows.min(512),
            bytes: max_batch_materialized_bytes,
        })
    }

    /// Warm the same directory used by read_exact_page. A failed operation
    /// retains only completed rows, making progress resumable and observable.
    pub fn run_claim_field_maintenance_controlled(
        &self,
        tenant: &str,
        control: &ClaimFieldMaintenanceControl,
    ) -> std::result::Result<ClaimFieldMaintenanceReceipt, ClaimFieldRebuildError> {
        if tenant != "system" || !control.target.ptr_eq(&Arc::downgrade(&self.claim_fields)) {
            return Err(ClaimFieldRebuildError::Database(Error::Forbidden));
        }
        let mut budget = control.budget.try_lock().map_err(|_| {
            ClaimFieldRebuildError::Operation(StableError::new(
                "RESOURCE_BUDGET_BUSY",
                "maintenance control is in use",
            ))
        })?;
        directory::check(&budget, &control.cancelled)?;
        let end = read_before(&self.state, budget.deadline())?
            .knowledge
            .claim_versions
            .len();
        let attempted = directory::ensure(
            self,
            end,
            &mut budget,
            &control.cancelled,
            control.rows,
            control.bytes,
        )?;
        directory::check(&budget, &control.cancelled)?;
        Ok(ClaimFieldMaintenanceReceipt {
            maintenance: IndexMaintenanceResponse {
                attempted,
                success: true,
                index_id: Some("claim-fields".into()),
                previous_generation: None,
                current_generation: None,
                reason_code: None,
            },
            completion_deferred: false,
            covered_versions: end,
            remaining_work: budget.remaining_candidates(),
            remaining_bytes: budget.remaining_io_bytes(),
        })
    }
}
