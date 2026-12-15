use super::security_anchor_options::Action;
use cogniviumdb::{Database, ManagedReplicaService, ObjectSecurityAnchorControl};
use std::{
    path::PathBuf,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tracing::warn;

#[cfg(test)]
#[path = "security_anchor_runtime/tests.rs"]
mod tests;

pub(super) async fn prepare(
    db: Arc<Database>,
    path: PathBuf,
    lifecycle_root: Option<PathBuf>,
) -> Result<Arc<ObjectSecurityAnchorControl>, Box<dyn std::error::Error>> {
    Ok(tokio::task::spawn_blocking(move || {
        let mut work = ObjectSecurityAnchorControl::startup_budget();
        let control = db.prepare_object_security_anchor_control(&path, &mut work)?;
        if let Some(root) = lifecycle_root {
            control.validate_lifecycle_root(&db, &root, &mut work)?;
        }
        Ok::<_, cogniviumdb::Error>(control)
    })
    .await??)
}
enum Target {
    Static(Weak<Database>),
    Managed(Arc<ManagedReplicaService>),
}
impl Target {
    fn acquire(&self) -> cogniviumdb::Result<Arc<Database>> {
        match self {
            Self::Static(db) => db.upgrade().ok_or(cogniviumdb::Error::NotFound),
            Self::Managed(service) => Ok(service.acquire()?.database().clone()),
        }
    }
}
pub(super) struct Task {
    control: Arc<ObjectSecurityAnchorControl>,
    cancel: Arc<AtomicBool>,
    stop: tokio::sync::watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
}
impl Task {
    pub(super) fn spawn(
        db: &Arc<Database>,
        service: Option<Arc<ManagedReplicaService>>,
        control: Arc<ObjectSecurityAnchorControl>,
    ) -> Self {
        let target = Arc::new(match service {
            Some(service) => Target::Managed(service),
            None => Target::Static(Arc::downgrade(db)),
        });
        let cancel = Arc::new(AtomicBool::new(false));
        let for_task = cancel.clone();
        let (stop, mut stopped) = tokio::sync::watch::channel(false);
        let task_control = control.clone();
        let handle = tokio::spawn(async move {
            let control = task_control;
            loop {
                if for_task.load(Ordering::Acquire) {
                    break;
                }
                let target = target.clone();
                let controller = control.clone();
                let cancellation = for_task.clone();
                match tokio::task::spawn_blocking(move || {
                    let db = target.acquire()?;
                    controller.refresh(&db, &cancellation)
                })
                .await
                {
                    Ok(Ok(report)) if report.failed > 0 => warn!(
                        failed = report.failed,
                        tenants = report.tenants,
                        "security anchor activation remains staged"
                    ),
                    Ok(Err(_)) => warn!("security anchor source unavailable"),
                    Err(_) => {
                        control.invalidate();
                        warn!("security anchor control task failed");
                    }
                    Ok(Ok(_)) => {}
                }
                if for_task.load(Ordering::Acquire) {
                    break;
                }
                tokio::select! { _=tokio::time::sleep(control.refresh_interval())=>{}, _=stopped.changed()=>{break;} }
            }
            control.invalidate();
        });
        Self {
            control,
            cancel,
            stop,
            handle: Some(handle),
        }
    }
    pub(super) async fn shutdown(mut self) {
        self.control.invalidate();
        self.cancel.store(true, Ordering::Release);
        let _ = self.stop.send(true);
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}
impl Drop for Task {
    fn drop(&mut self) {
        self.control.invalidate();
        self.cancel.store(true, Ordering::Release);
        let _ = self.stop.send(true);
    }
}
pub(super) async fn run_operator(
    db: Arc<Database>,
    path: PathBuf,
    action: Action,
) -> Result<(), Box<dyn std::error::Error>> {
    let control = prepare(db.clone(), path, None).await?;
    let value = tokio::task::spawn_blocking(move || -> cogniviumdb::Result<serde_json::Value> {
        let mut work = control.operation_budget();
        Ok(match action {
            Action::InitializeSource => {
                control.initialize_source(&db, &mut work)?;
                serde_json::json!({"initialized":true})
            }
            Action::BindTenant {
                tenant,
                idempotency_key,
            } => serde_json::to_value(control.bind_tenant(&db, &tenant, &idempotency_key)?)?,
            Action::BootstrapTenant { tenant } => {
                control.bootstrap_tenant(&db, &tenant, &mut work)?;
                serde_json::json!({"bootstrapped":true})
            }
            Action::PublishPolicy {
                tenant,
                document,
                expected_generation,
                idempotency_key,
                bootstrap,
            } => serde_json::to_value(control.publish_policy_file(
                &db,
                &tenant,
                &document,
                cogniviumdb::ObjectPolicyFilePublishOptions {
                    expected_generation,
                    idempotency_key: &idempotency_key,
                    bootstrap,
                },
                &mut work,
            )?)?,
            Action::Refresh => {
                let report = control.refresh(&db, &AtomicBool::new(false))?;
                if report.failed > 0 {
                    return Err(cogniviumdb::Error::Conflict(
                        "security anchor activation remains staged".into(),
                    ));
                }
                serde_json::to_value(report)?
            }
        })
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}
