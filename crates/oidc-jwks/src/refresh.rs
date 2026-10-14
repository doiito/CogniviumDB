use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cognivium_auth_token::SignatureAlgorithmRegistry;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::cache::{CacheRecord, CachedIssuer, PreparedCacheRecord, prepare_cache_record};
use crate::config::{IssuerConfig, OidcConfig, RefreshConfig};
use crate::error::{OidcError, refresh};
use crate::fetch::{FetchKind, FetchPayload, FetchRequest, OidcFetch};
use crate::validate_discovery;

pub struct RefreshRound {
    prepared: PreparedCacheRecord,
    revalidate_after: Duration,
}

impl fmt::Debug for RefreshRound {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RefreshRound")
            .field("prepared", &self.prepared)
            .field("revalidate_after", &self.revalidate_after)
            .finish()
    }
}

impl RefreshRound {
    #[must_use]
    pub const fn prepared(&self) -> &PreparedCacheRecord {
        &self.prepared
    }
    #[must_use]
    pub const fn revalidate_after(&self) -> Duration {
        self.revalidate_after
    }
    #[must_use]
    pub fn into_prepared(self) -> PreparedCacheRecord {
        self.prepared
    }
}

pub struct RefreshCoordinator {
    fetcher: Arc<dyn OidcFetch>,
    algorithms: Arc<SignatureAlgorithmRegistry>,
    active: AtomicBool,
}

impl fmt::Debug for RefreshCoordinator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RefreshCoordinator")
            .field("active", &self.active.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl RefreshCoordinator {
    #[must_use]
    pub fn new(fetcher: Arc<dyn OidcFetch>, algorithms: Arc<SignatureAlgorithmRegistry>) -> Self {
        Self {
            fetcher,
            algorithms,
            active: AtomicBool::new(false),
        }
    }

    pub async fn refresh(
        &self,
        config: &OidcConfig,
        previous: Option<&CacheRecord>,
        validated_at_unix_seconds: u64,
    ) -> Result<RefreshRound, OidcError> {
        if self
            .active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(refresh("OIDC refresh round is already active"));
        }
        let _guard = ActiveGuard(&self.active);
        self.refresh_inner(config, previous, validated_at_unix_seconds)
            .await
    }

    async fn refresh_inner(
        &self,
        config: &OidcConfig,
        previous: Option<&CacheRecord>,
        validated_at_unix_seconds: u64,
    ) -> Result<RefreshRound, OidcError> {
        let parallelism = config.refresh().maximum_parallel_fetches();
        let permits = Arc::new(Semaphore::new(parallelism));
        let mut tasks = JoinSet::new();
        for policy in config.issuers() {
            let policy = policy.clone();
            let fetcher = self.fetcher.clone();
            let permit_pool = permits.clone();
            let previous = previous.and_then(|record| record.issuer(policy.issuer()).cloned());
            tasks.spawn(async move {
                let _permit = permit_pool
                    .acquire_owned()
                    .await
                    .map_err(|_| refresh("OIDC refresh concurrency gate is closed"))?;
                refresh_issuer(fetcher.as_ref(), &policy, previous.as_ref()).await
            });
        }

        let mut material = Vec::with_capacity(config.issuers().len());
        let mut revalidate_after = config.refresh().maximum();
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(Ok(refreshed)) => {
                    revalidate_after = revalidate_after.min(refreshed.revalidate_after);
                    material.push(refreshed.material);
                }
                Ok(Err(error)) => {
                    abort_and_drain(&mut tasks).await;
                    return Err(error);
                }
                Err(_) => {
                    abort_and_drain(&mut tasks).await;
                    return Err(refresh("OIDC refresh worker did not complete"));
                }
            }
        }
        if material.len() != config.issuers().len() {
            return Err(refresh(
                "OIDC refresh round returned an incomplete issuer set",
            ));
        }
        revalidate_after = clamp_refresh(revalidate_after, config.refresh());
        let prepared = prepare_cache_record(
            config,
            previous,
            material,
            validated_at_unix_seconds,
            &self.algorithms,
        )?;
        Ok(RefreshRound {
            prepared,
            revalidate_after,
        })
    }
}

async fn abort_and_drain(tasks: &mut JoinSet<Result<RefreshedIssuer, OidcError>>) {
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

struct ActiveGuard<'a>(&'a AtomicBool);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct RefreshedIssuer {
    material: CachedIssuer,
    revalidate_after: Duration,
}

async fn refresh_issuer(
    fetcher: &dyn OidcFetch,
    policy: &IssuerConfig,
    previous: Option<&CachedIssuer>,
) -> Result<RefreshedIssuer, OidcError> {
    let previous_discovery = previous.and_then(|cached| {
        validate_discovery(cached.discovery(), policy)
            .ok()
            .map(|value| (cached, value))
    });
    let requested_discovery_etag = previous_discovery
        .as_ref()
        .and_then(|(cached, _)| cached.discovery_etag())
        .map(str::to_owned);
    let discovery = fetcher
        .fetch(FetchRequest::new(
            FetchKind::Discovery,
            policy.discovery_url().clone(),
            requested_discovery_etag.clone(),
        )?)
        .await?;
    let (discovery_payload, response_discovery_etag, discovery_after) = discovery.into_parts();
    let discovery_not_modified = discovery_payload == FetchPayload::NotModified;
    let discovery_etag = response_discovery_etag.or_else(|| {
        discovery_not_modified
            .then_some(requested_discovery_etag)
            .flatten()
    });
    let discovery_body = match discovery_payload {
        FetchPayload::Modified(body) => body,
        FetchPayload::NotModified => previous_discovery
            .as_ref()
            .map(|(cached, _)| cached.discovery().to_vec())
            .ok_or_else(|| refresh("OIDC Discovery returned 304 without reusable material"))?,
    };
    let discovered = validate_discovery(&discovery_body, policy)?;

    let reusable_jwks = previous_discovery
        .as_ref()
        .filter(|(_, old_discovery)| old_discovery.uri() == discovered.uri());
    let requested_jwks_etag = reusable_jwks
        .and_then(|(cached, _)| cached.jwks_etag())
        .map(str::to_owned);
    let jwks = fetcher
        .fetch(FetchRequest::new(
            FetchKind::Jwks,
            discovered.uri().clone(),
            requested_jwks_etag.clone(),
        )?)
        .await?;
    let (jwks_payload, response_jwks_etag, jwks_after) = jwks.into_parts();
    let jwks_not_modified = jwks_payload == FetchPayload::NotModified;
    let jwks_etag =
        response_jwks_etag.or_else(|| jwks_not_modified.then_some(requested_jwks_etag).flatten());
    let jwks_body = match jwks_payload {
        FetchPayload::Modified(body) => body,
        FetchPayload::NotModified => reusable_jwks
            .map(|(cached, _)| cached.jwks().to_vec())
            .ok_or_else(|| refresh("OIDC JWKS returned 304 without reusable material"))?,
    };
    let material = CachedIssuer::new(
        policy.issuer(),
        discovery_body,
        jwks_body,
        discovery_etag,
        jwks_etag,
    )?;
    Ok(RefreshedIssuer {
        material,
        revalidate_after: discovery_after.min(jwks_after),
    })
}

fn clamp_refresh(value: Duration, config: &RefreshConfig) -> Duration {
    value.max(config.minimum()).min(config.maximum())
}

#[cfg(test)]
#[path = "refresh/tests.rs"]
mod tests;
