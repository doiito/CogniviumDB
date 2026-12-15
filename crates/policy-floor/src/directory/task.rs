use super::*;
use cognivium_resource_governor::{IoOutcome, IoRequest};
use std::io::{Read, Write};
pub(super) struct Task<'a> {
    pub governor: &'a DeviceIoGovernor,
    pub work: &'a mut ResourceBudget,
}
impl Task<'_> {
    pub fn require_write(&mut self) -> Result<()> {
        let captured = self.governor.capture_write_operation().map_err(stable)?;
        self.work.tighten_deadline(
            captured
                .operation_deadline(self.work.deadline())
                .map_err(stable)?,
        );
        self.check()
    }
    pub fn meta<T>(&mut self, operation: impl FnOnce() -> std::io::Result<T>) -> Result<T> {
        self.work.consume_candidates(1).map_err(stable)?;
        cognivium_resource_governor::stream_io::metadata_operation_until(
            self.governor,
            IoContext::maintenance(),
            self.work.deadline(),
            operation,
        )
        .map_err(stable)
    }
    pub fn check(&self) -> Result<()> {
        self.work.check_deadline().map_err(stable)
    }
    pub fn read(&mut self, file: &mut File, b: &mut [u8]) -> Result<()> {
        self.work.consume_io(b.len() as u64).map_err(stable)?;
        let mut offset = 0;
        while offset < b.len() {
            self.check()?;
            let count = (b.len() - offset).min(self.governor.config().max_request_bytes as usize);
            let permit = self
                .governor
                .acquire(
                    IoRequest::read(
                        cognivium_resource_governor::IoClass::Maintenance,
                        cognivium_resource_governor::WorkloadId(0),
                        count as u64,
                    ),
                    self.work
                        .deadline()
                        .min(Deadline::after(Duration::from_millis(
                            self.governor.config().default_wait_millis,
                        ))),
                )
                .map_err(stable)?;
            let result = file.read(&mut b[offset..offset + count]);
            let actual = result.as_ref().copied().unwrap_or(0);
            permit
                .finish(
                    actual as u64,
                    if result.is_ok() && actual > 0 {
                        IoOutcome::Success
                    } else {
                        IoOutcome::Failed
                    },
                )
                .map_err(stable)?;
            match result {
                Ok(0) => return Err(AnchorError::InvalidSource),
                Ok(n) => offset += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return Err(AnchorError::SourceUnavailable),
            }
        }
        self.check()
    }
    pub fn write(&mut self, file: &mut File, b: &[u8]) -> Result<()> {
        self.work.consume_io(b.len() as u64).map_err(stable)?;
        let mut offset = 0;
        while offset < b.len() {
            self.check()?;
            let count = (b.len() - offset).min(self.governor.config().max_request_bytes as usize);
            let permit = self
                .governor
                .acquire(
                    IoRequest::write(
                        cognivium_resource_governor::IoClass::Maintenance,
                        cognivium_resource_governor::WorkloadId(0),
                        count as u64,
                    ),
                    self.work
                        .deadline()
                        .min(Deadline::after(Duration::from_millis(
                            self.governor.config().default_wait_millis,
                        ))),
                )
                .map_err(stable)?;
            let result = file.write(&b[offset..offset + count]);
            let actual = result.as_ref().copied().unwrap_or(0);
            permit
                .finish(
                    actual as u64,
                    if result.is_ok() && actual > 0 {
                        IoOutcome::Success
                    } else {
                        IoOutcome::Failed
                    },
                )
                .map_err(stable)?;
            match result {
                Ok(0) => return Err(AnchorError::SourceUnavailable),
                Ok(n) => offset += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return Err(AnchorError::SourceUnavailable),
            }
        }
        self.check()
    }
    pub fn capacity(
        &mut self,
        directory: &File,
        reserve: u64,
    ) -> Result<cognivium_resource_governor::DeviceCapacityPermit> {
        let s = self.meta(|| rustix::fs::fstatvfs(directory).map_err(io))?;
        let available = s
            .f_bavail
            .checked_mul(s.f_frsize)
            .ok_or(AnchorError::CapacityExceeded)?;
        let required = s
            .f_frsize
            .checked_mul(8)
            .filter(|n| *n > 0)
            .ok_or(AnchorError::CapacityExceeded)?;
        self.governor
            .reserve_capacity(available, required, reserve)
            .map_err(stable)
    }
}
pub(super) fn io(error: rustix::io::Errno) -> std::io::Error {
    std::io::Error::from_raw_os_error(error.raw_os_error())
}
