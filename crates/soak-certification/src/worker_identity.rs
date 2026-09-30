use std::fs;
use std::path::Path;

use cognivium_common::Result;

use crate::error::{corrupt, invalid, io};
use crate::store::{load_control_identity, validate_root_namespace};
use crate::{SoakPlan, WorkloadPlan};

/// Immutable control identity available to a process-isolated soak worker.
///
/// This deliberately does not acquire the control-store lock or expose event,
/// diagnostic, report, or mutation APIs. The supervisor owns the writer lock
/// while the worker is alive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerControlIdentity {
    plan: SoakPlan,
    workload: WorkloadPlan,
    plan_digest: [u8; 32],
}

impl WorkerControlIdentity {
    pub fn load(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        if !root.is_absolute() {
            return Err(invalid("soak worker control root must be absolute"));
        }
        let canonical = fs::canonicalize(root)
            .map_err(|error| io("resolve soak worker control root", error))?;
        if canonical != root {
            return Err(invalid(
                "soak worker control root must be canonical and contain no symlink",
            ));
        }
        validate_root_namespace(root)?;
        crate::report_store::require_unsealed_for_writer(root)?;
        let first = load_control_identity(root)?;
        validate_root_namespace(root)?;
        crate::report_store::require_unsealed_for_writer(root)?;
        let second = load_control_identity(root)?;
        if first != second {
            return Err(corrupt(
                "immutable soak worker control identity changed while it was read",
            ));
        }
        Ok(Self {
            plan: first.0,
            workload: first.1,
            plan_digest: first.2,
        })
    }

    pub const fn plan(&self) -> &SoakPlan {
        &self.plan
    }

    pub const fn workload(&self) -> &WorkloadPlan {
        &self.workload
    }

    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }
}
