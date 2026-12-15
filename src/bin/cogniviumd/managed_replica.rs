use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cogniviumdb::api::{self, HotRouter, SharedAuthorizer};
use cogniviumdb::{Error, ManagedReplicaService};
use tracing::{info, warn};

#[cfg(test)]
#[path = "managed_replica/tests.rs"]
mod tests;

pub(super) struct ManagedReplicaTaskConfig {
    pub refresh_interval: Duration,
    pub reclaim_interval: Option<Duration>,
    pub reclaim_max_generations: usize,
    pub max_body_bytes: usize,
    pub runtime_security: api::RouterRuntimeSecurity,
}

pub(super) fn spawn(
    service: Arc<ManagedReplicaService>,
    hot_router: HotRouter,
    authorizer: SharedAuthorizer,
    readiness: Arc<AtomicBool>,
    config: ManagedReplicaTaskConfig,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let scrub_config = service.scrub_config();
        let scrub_integrity_failed = Arc::new(AtomicBool::new(false));
        let mut next_refresh = tokio::time::Instant::now() + config.refresh_interval;
        let mut next_reclaim = config
            .reclaim_interval
            .map(|duration| tokio::time::Instant::now() + duration);
        let mut next_scrub = scrub_config
            .enabled
            .then(|| tokio::time::Instant::now() + scrub_config.interval());
        loop {
            let deadline = [Some(next_refresh), next_reclaim, next_scrub]
                .into_iter()
                .flatten()
                .min()
                .expect("managed replica refresh schedule is always present");
            tokio::time::sleep_until(deadline).await;

            if tokio::time::Instant::now() >= next_refresh {
                run_refresh(
                    &service,
                    &hot_router,
                    &authorizer,
                    &readiness,
                    &scrub_integrity_failed,
                    &config,
                )
                .await;
                // Schedule from completion so slow HDD maintenance never creates a
                // catch-up burst of immediately repeated scans.
                next_refresh = tokio::time::Instant::now() + config.refresh_interval;
            }
            if next_reclaim.is_some_and(|reclaim| tokio::time::Instant::now() >= reclaim) {
                run_reclamation(&service, &config).await;
                next_reclaim = config
                    .reclaim_interval
                    .map(|duration| tokio::time::Instant::now() + duration);
            }
            if next_scrub.is_some_and(|scrub| tokio::time::Instant::now() >= scrub) {
                let succeeded = run_scrub(&service, &readiness, &scrub_integrity_failed).await;
                let delay = if succeeded {
                    scrub_config.interval()
                } else {
                    scrub_config.failure_backoff()
                };
                next_scrub = Some(tokio::time::Instant::now() + delay);
            }
        }
    })
}

async fn run_refresh(
    service: &Arc<ManagedReplicaService>,
    hot_router: &HotRouter,
    authorizer: &SharedAuthorizer,
    readiness: &Arc<AtomicBool>,
    scrub_integrity_failed: &Arc<AtomicBool>,
    config: &ManagedReplicaTaskConfig,
) {
    let service_for_refresh = service.clone();
    match tokio::task::spawn_blocking(move || service_for_refresh.refresh()).await {
        Ok(Ok(receipt)) => {
            if receipt.switched {
                // The candidate received a complete activation proof before
                // route switching, so a previous generation's scrub failure
                // must not poison the new active generation.
                scrub_integrity_failed.store(false, Ordering::Release);
            }
            if receipt.switched || !readiness.load(Ordering::Acquire) {
                readiness.store(false, Ordering::Release);
                let lease = match service.acquire() {
                    Ok(lease) => lease,
                    Err(error) => {
                        warn!(%error, "replica query lease acquisition failed");
                        return;
                    }
                };
                if let Err(error) = hot_router.swap(api::router_with_runtime_security(
                    lease.database().clone(),
                    authorizer.clone(),
                    config.max_body_bytes,
                    api::RouterRuntimeSecurity {
                        readiness: Some(readiness.clone()),
                        ..config.runtime_security.clone()
                    },
                )) {
                    warn!(error, "replica HTTP route switch failed");
                    return;
                }
                readiness.store(
                    !scrub_integrity_failed.load(Ordering::Acquire),
                    Ordering::Release,
                );
            }
            if receipt.switched {
                info!(
                    previous_head = receipt.previous_head,
                    active_head = receipt.active_head,
                    previous_generation = %receipt.previous_generation_digest.value,
                    active_generation = %receipt.active_generation_digest.value,
                    "managed replica generation switched"
                );
            }
        }
        Ok(Err(error)) => {
            readiness.store(false, Ordering::Release);
            warn!(%error, "managed replica refresh failed");
        }
        Err(error) => {
            readiness.store(false, Ordering::Release);
            warn!(%error, "managed replica refresh task failed");
        }
    }
}

async fn run_scrub(
    service: &Arc<ManagedReplicaService>,
    readiness: &Arc<AtomicBool>,
    scrub_integrity_failed: &Arc<AtomicBool>,
) -> bool {
    let service = service.clone();
    match tokio::task::spawn_blocking(move || service.run_scrub_batch()).await {
        Ok(Ok(receipt)) => {
            if receipt.cycle_completed {
                info!(
                    cycle = receipt.cycle,
                    cursor_revision = receipt.cursor_revision,
                    payload_bytes = receipt.governed_completed_bytes,
                    "managed replica progressive scrub cycle completed"
                );
            }
            true
        }
        Ok(Err(error)) => {
            if matches!(error, Error::Corruption { .. }) {
                scrub_integrity_failed.store(true, Ordering::Release);
                readiness.store(false, Ordering::Release);
            }
            warn!(%error, "managed replica progressive scrub failed");
            false
        }
        Err(error) => {
            warn!(%error, "managed replica progressive scrub task failed");
            false
        }
    }
}

async fn run_reclamation(service: &Arc<ManagedReplicaService>, config: &ManagedReplicaTaskConfig) {
    let service = service.clone();
    let maximum = config.reclaim_max_generations;
    match tokio::task::spawn_blocking(move || service.reclaim_retired(maximum)).await {
        Ok(Ok(receipt)) if receipt.reclaimed_generations > 0 => info!(
            reclaimed_generations = receipt.reclaimed_generations,
            reclaimed_files = receipt.reclaimed_files,
            reclaimed_payload_bytes = receipt.reclaimed_payload_bytes,
            lease_skips = receipt.lease_skips,
            "managed replica retired generations reclaimed"
        ),
        Ok(Ok(_)) => {}
        Ok(Err(error)) => warn!(%error, "managed replica generation reclamation deferred"),
        Err(error) => warn!(%error, "managed replica generation reclamation task failed"),
    }
}
