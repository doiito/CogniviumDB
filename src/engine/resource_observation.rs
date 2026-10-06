//! Read-only ownership evidence for opt-in benchmark and acceptance programs.
use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_resource_governor::{
    DeviceIoSnapshotObserver, ResourceGovernor, ResourceGovernorSnapshot,
};

use super::{Database, Error, Result, resource_error};

/// Observes the same ledgers without owning a database, model, cache or reservation.
/// This API is absent unless the explicit `hdd-benchmark` feature is enabled.
#[derive(Debug, Clone)]
pub struct DatabaseResourceObserver {
    config_digest: Digest,
    memory: SharedMemoryBudget,
    device: DeviceIoSnapshotObserver,
}

impl DatabaseResourceObserver {
    fn capture(resources: &ResourceGovernor) -> Result<Self> {
        if resources.retained_memory().is_prepaid() {
            return Err(Error::InvalidInput(
                "benchmark observer cannot retain a prepaid memory owner".into(),
            ));
        }
        Ok(Self {
            config_digest: resources.snapshot().map_err(resource_error)?.config_digest,
            memory: resources.retained_memory().clone(),
            device: resources.device_io().snapshot_observer(),
        })
    }

    pub fn snapshot(&self) -> Result<ResourceGovernorSnapshot> {
        Ok(ResourceGovernorSnapshot {
            config_digest: self.config_digest.clone(),
            retained_memory: self.memory.usage(),
            device_io: self.device.snapshot().map_err(resource_error)?,
        })
    }
}

impl Database {
    /// Capture outside the measured operation and observe again after `drop(Database)`.
    /// This is logical accounting, not RSS, and it never clears or refunds resources.
    pub fn benchmark_resource_observer(&self) -> Result<DatabaseResourceObserver> {
        DatabaseResourceObserver::capture(&self.resource_governor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DatabaseConfig;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn assert_zero(observer: &DatabaseResourceObserver) {
        let snapshot = observer.snapshot().unwrap();
        assert_eq!(snapshot.retained_memory.used, 0);
        assert_eq!(snapshot.device_io.inflight_operations, 0);
        assert_eq!(snapshot.device_io.inflight_bytes, 0);
        assert_eq!(snapshot.device_io.capacity.reserved_bytes, 0);
        assert!(
            snapshot
                .device_io
                .classes
                .values()
                .all(|class| class.queued == 0)
        );
    }

    #[test]
    fn observer_shares_the_ledger_without_retaining_database_owners() {
        let root = tempfile::tempdir().unwrap();
        let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
        let observer = database.benchmark_resource_observer().unwrap();
        let expected = database.metrics().unwrap().resource_governor;
        assert_eq!(observer.snapshot().unwrap(), expected);
        let reservation = database
            .resource_governor
            .retained_memory()
            .reserve(17)
            .unwrap();
        let clone = observer.clone();
        drop(database);
        assert_eq!(observer.snapshot().unwrap().retained_memory.used, 17);
        drop(reservation);
        assert_zero(&observer);
        drop(observer);
        assert_zero(&clone);
        // A monitor also cannot keep the database's lock alive.
        let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
        drop(reopened);
        assert_zero(&clone);
    }

    #[test]
    fn unwind_releases_database_ownership_while_observer_survives() {
        let root = tempfile::tempdir().unwrap();
        let mut observer = None;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
            observer = Some(database.benchmark_resource_observer().unwrap());
            let _reservation = database
                .resource_governor
                .retained_memory()
                .reserve(17)
                .unwrap();
            panic!("injected acceptance unwind");
        }));
        assert!(result.is_err());
        assert_zero(&observer.unwrap());
    }

    #[test]
    fn prepaid_ancestor_is_rejected_without_extending_the_reservation() {
        let config = cognivium_resource_governor::ResourceGovernorConfig::default();
        let parent = SharedMemoryBudget::new(config.retained_memory_hard_bytes);
        let prepaid = parent
            .reserve(config.retained_memory_hard_bytes)
            .unwrap()
            .into_prepaid_budget();
        let resources = ResourceGovernor::with_device_io_and_parent_memory(
            config.clone(),
            cognivium_resource_governor::DeviceIoGovernor::new(config.io.clone()).unwrap(),
            &prepaid,
        )
        .unwrap();
        assert!(DatabaseResourceObserver::capture(&resources).is_err());
        drop(resources);
        drop(prepaid);
        assert_eq!(parent.usage().used, 0);
    }
}
