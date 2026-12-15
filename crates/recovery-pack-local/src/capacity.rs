use std::{
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceCapacityPermit, FilesystemCapacity, filesystem_capacity};
use serde::Serialize;

use crate::resources::RecoveryPackIo;

#[cfg(test)]
mod bench;

pub const DEFAULT_RECOVERY_PACK_CAPACITY_EMERGENCY_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;
const NAMESPACE_OBJECT_ENVELOPE_BYTES: u64 = 64 * 1024;
const NAMESPACE_OBJECTS: u64 = 3;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct RecoveryPackNamespaceCapacityPlan {
    pub requested_bytes: u64,
    pub namespace_objects: u64,
    pub namespace_envelope_bytes: u64,
}

impl RecoveryPackNamespaceCapacityPlan {
    pub fn new() -> Result<Self> {
        let namespace_envelope_bytes = NAMESPACE_OBJECTS
            .checked_mul(NAMESPACE_OBJECT_ENVELOPE_BYTES)
            .ok_or_else(|| limit("recovery pack namespace capacity envelope overflow"))?;
        Ok(Self {
            requested_bytes: namespace_envelope_bytes,
            namespace_objects: NAMESPACE_OBJECTS,
            namespace_envelope_bytes,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct RecoveryPackGrowthCapacityPlan {
    pub logical_bytes_before: u64,
    pub offered_bytes: u64,
    pub allocation_unit_bytes: u64,
    pub allocated_bytes_before: u64,
    pub allocated_bytes_after: u64,
    pub requested_bytes: u64,
}

impl RecoveryPackGrowthCapacityPlan {
    pub fn new(logical_bytes_before: u64, offered_bytes: u64, unit: u64) -> Result<Self> {
        let logical_bytes_after = logical_bytes_before
            .checked_add(offered_bytes)
            .ok_or_else(|| limit("recovery pack logical file growth overflow"))?;
        let allocated_bytes_before = round_up(logical_bytes_before, unit)?;
        let allocated_bytes_after = round_up(logical_bytes_after, unit)?;
        let requested_bytes = allocated_bytes_after
            .checked_sub(allocated_bytes_before)
            .ok_or_else(|| limit("recovery pack allocated growth underflow"))?;
        Ok(Self {
            logical_bytes_before,
            offered_bytes,
            allocation_unit_bytes: unit,
            allocated_bytes_before,
            allocated_bytes_after,
            requested_bytes,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct RecoveryPackCapacitySnapshot {
    pub namespace_admissions: u64,
    pub growth_admissions: u64,
    pub rejections: u64,
    pub last_growth_required_bytes: u64,
    pub max_growth_required_bytes: u64,
}

#[derive(Debug, Default)]
pub struct RecoveryPackCapacityCounters {
    namespace_admissions: AtomicU64,
    growth_admissions: AtomicU64,
    rejections: AtomicU64,
    last_growth_required_bytes: AtomicU64,
    max_growth_required_bytes: AtomicU64,
}

impl RecoveryPackCapacityCounters {
    pub fn snapshot(&self) -> RecoveryPackCapacitySnapshot {
        RecoveryPackCapacitySnapshot {
            namespace_admissions: self.namespace_admissions.load(Ordering::Relaxed),
            growth_admissions: self.growth_admissions.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
            last_growth_required_bytes: self.last_growth_required_bytes.load(Ordering::Relaxed),
            max_growth_required_bytes: self.max_growth_required_bytes.load(Ordering::Relaxed),
        }
    }

    fn record_namespace(&self, result: &Result<DeviceCapacityPermit>) {
        match result {
            Ok(_) => increment(&self.namespace_admissions),
            Err(error) if error.code == "DEVICE_CAPACITY" => increment(&self.rejections),
            Err(_) => {}
        }
    }

    fn record_growth(&self, requested_bytes: u64, result: &Result<DeviceCapacityPermit>) {
        self.last_growth_required_bytes
            .store(requested_bytes, Ordering::Relaxed);
        self.max_growth_required_bytes
            .fetch_max(requested_bytes, Ordering::Relaxed);
        match result {
            Ok(_) => increment(&self.growth_admissions),
            Err(error) if error.code == "DEVICE_CAPACITY" => increment(&self.rejections),
            Err(_) => {}
        }
    }
}

#[derive(Debug)]
pub(crate) struct NamespaceCapacityGuard {
    allocation_unit_bytes: u64,
    _permit: DeviceCapacityPermit,
}

impl NamespaceCapacityGuard {
    pub(crate) fn allocation_unit_bytes(&self) -> u64 {
        self.allocation_unit_bytes
    }
}

pub(crate) fn reserve_namespace(
    existing_parent: &Path,
    emergency_reserve_bytes: u64,
    io: RecoveryPackIo<'_>,
    counters: Option<&RecoveryPackCapacityCounters>,
) -> Result<NamespaceCapacityGuard> {
    let filesystem = observe(existing_parent, io)?;
    let plan = RecoveryPackNamespaceCapacityPlan::new()?;
    let permit = io.device_io.reserve_capacity(
        filesystem.available_bytes,
        plan.requested_bytes,
        emergency_reserve_bytes,
    );
    if let Some(counters) = counters {
        counters.record_namespace(&permit);
    }
    Ok(NamespaceCapacityGuard {
        allocation_unit_bytes: filesystem.allocation_unit_bytes,
        _permit: permit?,
    })
}

#[derive(Debug)]
pub(crate) struct CapacityWriter<'a, W> {
    inner: W,
    directory: &'a Path,
    io: RecoveryPackIo<'a>,
    emergency_reserve_bytes: u64,
    allocation_unit_bytes: u64,
    logical_bytes: u64,
    counters: Option<&'a RecoveryPackCapacityCounters>,
}

impl<'a, W> CapacityWriter<'a, W> {
    pub(crate) fn new(
        inner: W,
        directory: &'a Path,
        io: RecoveryPackIo<'a>,
        emergency_reserve_bytes: u64,
        allocation_unit_bytes: u64,
        counters: Option<&'a RecoveryPackCapacityCounters>,
    ) -> Self {
        Self {
            inner,
            directory,
            io,
            emergency_reserve_bytes,
            allocation_unit_bytes,
            logical_bytes: 0,
            counters,
        }
    }

    #[cfg(test)]
    pub(crate) fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }
}

impl<W: Write> Write for CapacityWriter<'_, W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let maximum =
            usize::try_from(self.io.device_io.config().max_request_bytes).map_err(|_| {
                stable_io_error(limit(
                    "recovery pack I/O request limit exceeds address space",
                ))
            })?;
        let length = buffer.len().min(maximum);
        let offered = u64::try_from(length)
            .map_err(|_| stable_io_error(limit("recovery pack write length exceeds u64")))?;
        let plan = RecoveryPackGrowthCapacityPlan::new(
            self.logical_bytes,
            offered,
            self.allocation_unit_bytes,
        )
        .map_err(stable_io_error)?;
        let _capacity = if plan.requested_bytes == 0 {
            None
        } else {
            Some(
                reserve_growth(
                    self.directory,
                    plan,
                    self.emergency_reserve_bytes,
                    self.io,
                    self.counters,
                )
                .map_err(stable_io_error)?,
            )
        };
        let written = self.inner.write(&buffer[..length])?;
        if written > length {
            return Err(io::Error::other(
                "recovery pack inner writer returned an invalid byte count",
            ));
        }
        self.logical_bytes = self
            .logical_bytes
            .checked_add(written as u64)
            .ok_or_else(|| stable_io_error(limit("recovery pack written byte count overflow")))?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

// The encrypted immutable sink only appends physical bytes; its seeks and
// reads authenticate staging frames and calculate the final file digest.
impl<W: Read> Read for CapacityWriter<'_, W> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.inner.read(buffer)
    }
}

impl<W: Seek> Seek for CapacityWriter<'_, W> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

fn reserve_growth(
    directory: &Path,
    plan: RecoveryPackGrowthCapacityPlan,
    emergency_reserve_bytes: u64,
    io: RecoveryPackIo<'_>,
    counters: Option<&RecoveryPackCapacityCounters>,
) -> Result<DeviceCapacityPermit> {
    if plan.requested_bytes == 0 {
        return Err(limit(
            "recovery pack zero growth does not require a capacity reservation",
        ));
    }
    let filesystem = observe(directory, io)?;
    if filesystem.allocation_unit_bytes != plan.allocation_unit_bytes {
        return Err(StableError::new(
            "DEVICE_CAPACITY_OBSERVATION",
            "recovery pack filesystem allocation unit changed during publication",
        ));
    }
    let permit = io.device_io.reserve_capacity(
        filesystem.available_bytes,
        plan.requested_bytes,
        emergency_reserve_bytes,
    );
    if let Some(counters) = counters {
        counters.record_growth(plan.requested_bytes, &permit);
    }
    permit
}

fn observe(path: &Path, io: RecoveryPackIo<'_>) -> Result<FilesystemCapacity> {
    io.metadata_result(|| filesystem_capacity(path))
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    if unit == 0 {
        return Err(limit(
            "recovery pack allocation rounding requires a nonzero unit",
        ));
    }
    if bytes == 0 {
        return Ok(0);
    }
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit * unit)
        .ok_or_else(|| limit("recovery pack allocation rounding overflow"))
}

fn stable_io_error(error: StableError) -> io::Error {
    let kind = if error.retryable {
        io::ErrorKind::WouldBlock
    } else {
        io::ErrorKind::Other
    };
    io::Error::new(kind, error)
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("RECOVERY_PACK_CAPACITY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

    #[test]
    fn namespace_and_growth_plans_cover_boundaries_and_overflow() {
        assert_eq!(
            RecoveryPackNamespaceCapacityPlan::new()
                .unwrap()
                .requested_bytes,
            3 * 64 * 1024
        );
        for unit in [1, 4096, 65_536] {
            assert_eq!(
                RecoveryPackGrowthCapacityPlan::new(0, 0, unit)
                    .unwrap()
                    .requested_bytes,
                0
            );
            assert_eq!(
                RecoveryPackGrowthCapacityPlan::new(0, 1, unit)
                    .unwrap()
                    .requested_bytes,
                unit
            );
            assert_eq!(
                RecoveryPackGrowthCapacityPlan::new(unit - 1, 1, unit)
                    .unwrap()
                    .requested_bytes,
                u64::from(unit == 1)
            );
            assert_eq!(
                RecoveryPackGrowthCapacityPlan::new(unit, 1, unit)
                    .unwrap()
                    .requested_bytes,
                unit
            );
        }
        assert_eq!(
            RecoveryPackGrowthCapacityPlan::new(0, 1, 0)
                .unwrap_err()
                .code,
            "RECOVERY_PACK_CAPACITY_LIMIT"
        );
        assert!(RecoveryPackGrowthCapacityPlan::new(u64::MAX, 1, 1).is_err());
        assert!(RecoveryPackGrowthCapacityPlan::new(0, u64::MAX, 2).is_err());
    }

    #[test]
    fn capacity_writer_tracks_only_successful_short_writes() {
        struct ShortWriter(Vec<u8>);
        impl Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                let accepted = bytes.len().min(3);
                self.0.extend_from_slice(&bytes[..accepted]);
                Ok(accepted)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let filesystem = filesystem_capacity(root.path()).unwrap();
        let mut writer = CapacityWriter::new(
            ShortWriter(Vec::new()),
            root.path(),
            RecoveryPackIo::unbounded(&governor, IoContext::maintenance(), None),
            1,
            filesystem.allocation_unit_bytes,
            None,
        );
        assert_eq!(writer.write(b"abcdef").unwrap(), 3);
        assert_eq!(writer.logical_bytes(), 3);
        assert_eq!(writer.write(b"def").unwrap(), 3);
        assert_eq!(writer.logical_bytes(), 6);
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }
}
