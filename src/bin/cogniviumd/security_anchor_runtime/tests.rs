use super::*;
use cognivium_resource_governor::{DeviceIdentity, DeviceIoRegistry};
use cogniviumdb::{
    DatabaseConfig, DatabaseRuntime, DeviceIdentityResolutionContext, DeviceIdentityResolver,
    FilesystemDeviceIdentityResolver,
};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{Condvar, Mutex},
    time::Duration,
};

#[derive(Debug, Default)]
struct Gate {
    armed: AtomicBool,
    entered: tokio::sync::Notify,
    released: Mutex<bool>,
    wake: Condvar,
}
impl Gate {
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}
impl DeviceIdentityResolver for Gate {
    fn identify_directory(
        &self,
        path: &Path,
        context: &DeviceIdentityResolutionContext<'_>,
    ) -> cogniviumdb::Result<DeviceIdentity> {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            let released = self.released.lock().unwrap();
            let (released, terminal) = self
                .wake
                .wait_timeout_while(released, Duration::from_secs(5), |released| !*released)
                .unwrap();
            assert!(
                *released && !terminal.timed_out(),
                "test gate was abandoned"
            );
        }
        FilesystemDeviceIdentityResolver.identify_directory(path, context)
    }
}
struct ReleaseOnDrop(Arc<Gate>);
impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

async fn lifecycle(drop_task: bool) {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    fs::create_dir(&source).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("control.json");
    fs::write(
        &path,
        serde_json::json!({
            "format":"cognivium.security-anchor-control.v1",
            "source":source, "authority":"control-a", "mode":"publish",
            "refresh_interval_ms":250,
            "tenants":[{"tenant":"tenant-a","subject":"admin","identity_generation":7}]
        })
        .to_string(),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let gate = Arc::new(Gate::default());
    let _release = ReleaseOnDrop(gate.clone());
    let mut config = DatabaseConfig::new(root.path().join("db"));
    let segment = 16 * 1024 * 1024;
    config.storage.columnar.max_segment_bytes = segment;
    config.storage.columnar.max_cached_row_group_bytes = segment;
    config.storage.columnar.max_row_group_bytes = segment;
    config.storage.columnar.max_column_bytes = segment;
    config.storage.max_base_segment_bytes = segment;
    config.storage.base_segment_target_bytes = segment / 2;
    let db = Arc::new(
        Database::open_with_runtime(
            config,
            DatabaseRuntime::new(DeviceIoRegistry::new(64).unwrap(), gate.clone()),
        )
        .unwrap(),
    );
    let control = prepare(db.clone(), path, None).await.unwrap();
    let weak = Arc::downgrade(&db);
    gate.armed.store(true, Ordering::Release);
    let task = Task::spawn(&db, None, control.clone());
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    drop(db);
    assert!(
        weak.upgrade().is_some(),
        "in-flight operation must own its DB"
    );
    let mut shutdown = if drop_task {
        drop(task);
        None
    } else {
        Some(tokio::spawn(task.shutdown()))
    };
    if let Some(handle) = &mut shutdown {
        assert!(
            tokio::time::timeout(Duration::from_millis(40), handle)
                .await
                .is_err(),
            "shutdown returned while blocking work still owned the DB"
        );
    }
    assert!(weak.upgrade().is_some());
    gate.release();
    if let Some(handle) = shutdown {
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while weak.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker retained the original DB after its operation settled");
    assert_eq!(
        fs::read_dir(source).unwrap().count(),
        0,
        "serve initialized a missing source"
    );
    let weak_control = Arc::downgrade(&control);
    drop(control);
    tokio::time::timeout(Duration::from_secs(5), async {
        while weak_control.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker retained its configuration owner after cancellation");
}

#[tokio::test]
async fn shutdown_waits_for_actual_inflight_source_resolution_and_releases_database() {
    lifecycle(false).await;
}

#[tokio::test]
async fn dropping_task_cancels_owned_work_without_pinning_original_database_or_initializing_source()
{
    lifecycle(true).await;
}
