use cognivium_common::{Deadline, SharedResourceBudget};

/// One cumulative account for complete type scans of an immutable snapshot.
/// Providers admit all physical input rows plus one unit per source before
/// scanning, including history, tombstones and nonmatching types. Early stop
/// does not refund this conservative admission; it is not an actual-row count.
#[derive(Debug, Clone)]
pub struct TypeScanOptions {
    pub deadline: Deadline,
    pub work: SharedResourceBudget,
}
