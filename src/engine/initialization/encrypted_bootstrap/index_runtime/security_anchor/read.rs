use super::*;
use crate::engine::object_policy::host::{CAPTURE_BYTES, CapturedSecurityHead, NativeSecurityHead};
use cognivium_common::Deadline;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn security_anchor_head(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<NativeSecurityHead> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let inner = self.lock_security_anchor()?;
        common_ready_head_locked(&inner)?;
        let result = NativeSecurityHead::from_state(&inner.replayed.state, tenant)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(result)
    }
    pub(in crate::engine) fn capture_security_anchor(
        &self,
        tenant: &str,
        deadline: Deadline,
        memory: &SharedMemoryBudget,
    ) -> Result<CapturedSecurityHead> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let frame = memory
            .reserve(CAPTURE_BYTES)
            .map_err(crate::wal::map_error)?;
        let inner = self.lock_security_anchor()?;
        common_ready_head_locked(&inner)?;
        let result = CapturedSecurityHead::capture(
            &inner.replayed.state,
            &inner.replayed.storage,
            tenant,
            frame,
        )?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(result)
    }
}
