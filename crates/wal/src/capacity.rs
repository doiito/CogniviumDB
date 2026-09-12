use cognivium_common::{Result, StableError};
use serde::Serialize;

/// Covers a new segment inode/directory entry and filesystem metadata changed
/// by rotation. Manifest payload bytes are accounted separately.
pub(crate) const ROTATION_METADATA_ENVELOPE_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AppendCapacityPlan {
    pub requested_bytes: u64,
    pub rotates: bool,
}

impl AppendCapacityPlan {
    pub fn new(frame_bytes: u64, rotates: bool, max_manifest_bytes: usize) -> Result<Self> {
        if frame_bytes == 0 {
            return Err(limit("WAL append capacity frame must be nonzero"));
        }
        let requested_bytes =
            if rotates {
                frame_bytes
                    .checked_add(u64::try_from(max_manifest_bytes).map_err(|_| {
                        limit("WAL Manifest capacity exceeds the byte address space")
                    })?)
                    .and_then(|bytes| bytes.checked_add(ROTATION_METADATA_ENVELOPE_BYTES))
                    .ok_or_else(|| limit("WAL append capacity plan overflow"))?
            } else {
                frame_bytes
            };
        Ok(Self {
            requested_bytes,
            rotates,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct WalCapacitySnapshot {
    pub admissions_total: u64,
    pub rejections_total: u64,
    pub rotation_admissions_total: u64,
    pub last_requested_bytes: u64,
    pub max_requested_bytes: u64,
}

#[derive(Debug, Default)]
pub(crate) struct WalCapacityState {
    snapshot: WalCapacitySnapshot,
}

impl WalCapacityState {
    pub fn begin(&mut self, plan: AppendCapacityPlan) {
        self.snapshot.last_requested_bytes = plan.requested_bytes;
        self.snapshot.max_requested_bytes =
            self.snapshot.max_requested_bytes.max(plan.requested_bytes);
    }

    pub fn admit(&mut self, rotates: bool) {
        self.snapshot.admissions_total = self.snapshot.admissions_total.saturating_add(1);
        if rotates {
            self.snapshot.rotation_admissions_total =
                self.snapshot.rotation_admissions_total.saturating_add(1);
        }
    }

    pub fn reject(&mut self) {
        self.snapshot.rejections_total = self.snapshot.rejections_total.saturating_add(1);
    }

    pub fn snapshot(&self) -> WalCapacitySnapshot {
        self.snapshot
    }
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("WAL_CAPACITY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_are_exact_for_append_and_conservative_for_rotation() {
        assert_eq!(
            AppendCapacityPlan::new(72, false, 123).unwrap(),
            AppendCapacityPlan {
                requested_bytes: 72,
                rotates: false,
            }
        );
        assert_eq!(
            AppendCapacityPlan::new(72, true, 123)
                .unwrap()
                .requested_bytes,
            72 + 123 + ROTATION_METADATA_ENVELOPE_BYTES
        );
        assert_eq!(
            AppendCapacityPlan::new(0, false, 1).unwrap_err().code,
            "WAL_CAPACITY_LIMIT"
        );
        if usize::BITS == u64::BITS {
            assert_eq!(
                AppendCapacityPlan::new(1, true, usize::MAX)
                    .unwrap_err()
                    .code,
                "WAL_CAPACITY_LIMIT"
            );
        }
    }

    #[test]
    fn metrics_saturate_and_preserve_rotation_shape() {
        let mut state = WalCapacityState::default();
        let normal = AppendCapacityPlan::new(40, false, 1024).unwrap();
        let rotation = AppendCapacityPlan::new(80, true, 1024).unwrap();
        state.begin(normal);
        state.admit(false);
        state.begin(rotation);
        state.admit(true);
        state.reject();
        assert_eq!(
            state.snapshot(),
            WalCapacitySnapshot {
                admissions_total: 2,
                rejections_total: 1,
                rotation_admissions_total: 1,
                last_requested_bytes: rotation.requested_bytes,
                max_requested_bytes: rotation.requested_bytes,
            }
        );
    }
}
