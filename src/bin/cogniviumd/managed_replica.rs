use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cogniviumdb::ManagedReplicaService;
use cogniviumdb::api::{self, ApiKeys, HotRouter};
use tracing::{info, warn};

pub(super) struct ManagedReplicaTaskConfig {
    pub refresh_interval: Duration,
    pub reclaim_interval: Option<Duration>,
    pub reclaim_max_generations: usize,
    pub max_body_bytes: usize,
}

pub(super) fn spawn(
    service: Arc<ManagedReplicaService>,
    hot_router: HotRouter,
    keys: ApiKeys,
    readiness: Arc<AtomicBool>,
    config: ManagedReplicaTaskConfig,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut next_refresh = tokio::time::Instant::now() + config.refresh_interval;
        let mut next_reclaim = config
            .reclaim_interval
            .map(|duration| tokio::time::Instant::now() + duration);
        loop {
            let deadline = next_reclaim.map_or(next_refresh, |reclaim| reclaim.min(next_refresh));
            tokio::time::sleep_until(deadline).await;

            if tokio::time::Instant::now() >= next_refresh {
                run_refresh(&service, &hot_router, &keys, &readiness, &config).await;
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
        }
    })
}

async fn run_refresh(
    service: &Arc<ManagedReplicaService>,
    hot_router: &HotRouter,
    keys: &ApiKeys,
    readiness: &Arc<AtomicBool>,
    config: &ManagedReplicaTaskConfig,
) {
    let service_for_refresh = service.clone();
    match tokio::task::spawn_blocking(move || service_for_refresh.refresh()).await {
        Ok(Ok(receipt)) => {
            if receipt.switched || !readiness.load(Ordering::Acquire) {
                readiness.store(false, Ordering::Release);
                let lease = match service.acquire() {
                    Ok(lease) => lease,
                    Err(error) => {
                        warn!(%error, "replica query lease acquisition failed");
                        return;
                    }
                };
                if let Err(error) = hot_router.swap(api::router_with_readiness(
                    lease.database().clone(),
                    keys.clone(),
                    config.max_body_bytes,
                    readiness.clone(),
                )) {
                    warn!(error, "replica HTTP route switch failed");
                    return;
                }
                readiness.store(true, Ordering::Release);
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
