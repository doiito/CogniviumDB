use super::*;
use cognivium_common::{Result as ProviderResult, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

impl Wal {
    /// Stream decoded records before recovery synchronization and tail repair.
    pub fn open_with_visitor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<Self> {
        let inner = decoded_visit(visitor, |callback| {
            SegmentedWal::open_with_visitor(database_dir, config, mode, callback)
        })?;
        Ok(Self { inner })
    }

    pub fn open_with_visitor_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<Self> {
        let inner = decoded_visit(visitor, |callback| {
            SegmentedWal::open_with_visitor_and_governor(
                database_dir,
                config,
                mode,
                device_io,
                callback,
            )
        })?;
        Ok(Self { inner })
    }

    pub fn open_with_visitor_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
        recovery_memory: cognivium_wal::WalRecoveryMemory,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<Self> {
        let inner = decoded_visit(visitor, |callback| {
            SegmentedWal::open_with_visitor_and_resources(
                database_dir,
                config,
                mode,
                device_io,
                recovery_memory,
                callback,
            )
        })?;
        Ok(Self { inner })
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_visitor_and_faults(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<Self> {
        let inner = decoded_visit(visitor, |callback| {
            SegmentedWal::open_with_visitor_and_faults(
                database_dir,
                config,
                mode,
                controller,
                callback,
            )
        })?;
        Ok(Self { inner })
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_visitor_faults_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
        device_io: DeviceIoGovernor,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<Self> {
        let inner = decoded_visit(visitor, |callback| {
            SegmentedWal::open_with_visitor_faults_and_governor(
                database_dir,
                config,
                mode,
                controller,
                device_io,
                callback,
            )
        })?;
        Ok(Self { inner })
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_visitor_faults_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
        device_io: DeviceIoGovernor,
        recovery_memory: cognivium_wal::WalRecoveryMemory,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<Self> {
        let inner = decoded_visit(visitor, |callback| {
            SegmentedWal::open_with_visitor_faults_and_resources(
                database_dir,
                config,
                mode,
                controller,
                device_io,
                recovery_memory,
                callback,
            )
        })?;
        Ok(Self { inner })
    }
}

/// Read-only traversal over an externally pinned namespace. Effects must remain
/// transient until success, or be independently proven against a completed scan.
pub fn visit_records(
    database_dir: &Path,
    config: &WalConfig,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalStreamInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit(database_dir, config, callback)
    })
}

pub fn visit_records_with_governor(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalStreamInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_with_governor(database_dir, config, device_io, callback)
    })
}

pub fn visit_records_with_governor_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    context: IoContext,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalStreamInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_with_governor_and_context(
            database_dir,
            config,
            device_io,
            context,
            callback,
        )
    })
}

pub fn visit_records_with_resources_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    recovery_memory: &cognivium_wal::WalRecoveryMemory,
    context: IoContext,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalStreamInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_with_resources_and_context(
            database_dir,
            config,
            device_io,
            recovery_memory,
            context,
            callback,
        )
    })
}

/// Read and decode one closed commit range while the underlying WAL scanner
/// validates the complete externally pinned namespace.
pub fn visit_record_range(
    database_dir: &Path,
    config: &WalConfig,
    range: cognivium_wal::WalCommitRange,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalRangeInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_range(database_dir, config, range, callback)
    })
}

pub fn visit_record_range_with_governor(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    range: cognivium_wal::WalCommitRange,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalRangeInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_range_with_governor(database_dir, config, device_io, range, callback)
    })
}

pub fn visit_record_range_with_governor_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    context: IoContext,
    range: cognivium_wal::WalCommitRange,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalRangeInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_range_with_governor_and_context(
            database_dir,
            config,
            device_io,
            context,
            range,
            callback,
        )
    })
}

pub fn visit_record_range_with_resources_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    recovery_memory: &cognivium_wal::WalRecoveryMemory,
    context: IoContext,
    range: cognivium_wal::WalCommitRange,
    visitor: impl FnMut(DurableRecord) -> Result<()>,
) -> Result<cognivium_wal::WalRangeInspection> {
    decoded_visit(visitor, |callback| {
        cognivium_wal::visit_range_with_resources_and_context(
            database_dir,
            config,
            device_io,
            recovery_memory,
            context,
            range,
            callback,
        )
    })
}

fn decoded_visit<T>(
    mut visitor: impl FnMut(DurableRecord) -> Result<()>,
    run: impl FnOnce(&mut dyn FnMut(RecoveredFrame) -> ProviderResult<()>) -> ProviderResult<T>,
) -> Result<T> {
    let mut head = None;
    let mut callback_error = None;
    let result = run(&mut |frame| {
        let expected = head
            .and_then(|value: u64| value.checked_add(1))
            .unwrap_or(frame.commit_seq);
        let result = decode_frame(frame, Some(expected)).and_then(|record| {
            head = Some(record.commit_seq());
            visitor(record)
        });
        result.map_err(|error| {
            callback_error = Some(error);
            StableError::new("WAL_RECORD_VISITOR", "durable record validation failed")
        })
    });
    match callback_error {
        Some(error) => Err(error),
        None => result.map_err(map_error),
    }
}
