use super::*;

impl ObjectSecurityAnchorControl {
    pub(super) fn lifecycle_epoch(&self) -> Result<u64> {
        let epoch = self.lifecycle.load(Ordering::Acquire);
        if epoch & 1 == 0 {
            Err(unavailable())
        } else {
            Ok(epoch)
        }
    }

    pub(super) fn set_available(&self, available: bool) -> Result<()> {
        let _ = self
            .lifecycle
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                if epoch == 0 || (epoch & 1 == 1) == available {
                    None
                } else {
                    Some(epoch.checked_add(1).unwrap_or(0))
                }
            });
        if self.lifecycle.load(Ordering::Acquire) == 0 {
            Err(unavailable())
        } else {
            Ok(())
        }
    }

    pub(super) fn advance_binding_epoch(&self) -> Result<()> {
        let _ = self
            .lifecycle
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                (epoch != 0).then(|| epoch.checked_add(2).unwrap_or(0))
            });
        if self.lifecycle.load(Ordering::Acquire) == 0 {
            Err(unavailable())
        } else {
            Ok(())
        }
    }
}
