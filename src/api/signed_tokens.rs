use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_auth_token::{TokenErrorKind, TrustSnapshot, VerifiedCapability};

use super::{
    Action, AuthorizationDenial, AuthorizationMetrics, AuthorizationObservation,
    AuthorizationProvider, AuthorizedPrincipal, DenialReason, RequestSecurityContext,
    SharedAuthorizer,
};
use crate::Error;

const DEFAULT_CACHE_ENTRIES: usize = 4_096;
const DEFAULT_CACHE_SHARDS: usize = 16;
const DEFAULT_MAXIMUM_VERIFICATIONS: usize = 64;
const MAXIMUM_CACHE_ENTRIES: usize = 65_536;
const MAXIMUM_CACHE_SHARDS: usize = 64;
const MAXIMUM_VERIFICATIONS: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignedTokenOptions {
    pub cache_entries: usize,
    pub cache_shards: usize,
    pub maximum_concurrent_verifications: usize,
}

impl Default for SignedTokenOptions {
    fn default() -> Self {
        Self {
            cache_entries: DEFAULT_CACHE_ENTRIES,
            cache_shards: DEFAULT_CACHE_SHARDS,
            maximum_concurrent_verifications: DEFAULT_MAXIMUM_VERIFICATIONS,
        }
    }
}

/// Low-cardinality counters shared by every immutable provider generation.
/// Sharing this sink is what keeps reload-visible cryptographic work metrics
/// monotonic while in-flight requests retain an older provider snapshot.
#[derive(Default)]
pub struct SignedTokenMetricSink {
    signature_verifications: AtomicU64,
    cache_hits: AtomicU64,
    verification_overloads: AtomicU64,
}

impl fmt::Debug for SignedTokenMetricSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SignedTokenMetricSink { .. }")
    }
}

#[derive(Default)]
struct RequestMetrics {
    attempts: AtomicU64,
    authenticated: AtomicU64,
    authorized: AtomicU64,
    unauthorized: AtomicU64,
    forbidden: AtomicU64,
    expired: AtomicU64,
    constraint_denied: AtomicU64,
    unavailable: AtomicU64,
}

impl fmt::Debug for RequestMetrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RequestMetrics { .. }")
    }
}

pub struct SignedTokenProvider {
    snapshot: Arc<TrustSnapshot>,
    cache: SuccessCache,
    in_flight_verifications: AtomicUsize,
    maximum_concurrent_verifications: usize,
    request_metrics: RequestMetrics,
    work_metrics: Arc<SignedTokenMetricSink>,
}

impl SignedTokenProvider {
    pub fn new(snapshot: TrustSnapshot, options: SignedTokenOptions) -> Result<Self, Error> {
        Self::with_metric_sink(
            snapshot,
            options,
            Arc::new(SignedTokenMetricSink::default()),
        )
    }

    pub fn with_metric_sink(
        snapshot: TrustSnapshot,
        options: SignedTokenOptions,
        work_metrics: Arc<SignedTokenMetricSink>,
    ) -> Result<Self, Error> {
        validate_options(options)?;
        validate_policy_vocabulary(&snapshot)?;
        Ok(Self {
            snapshot: Arc::new(snapshot),
            cache: SuccessCache::new(options.cache_entries, options.cache_shards),
            in_flight_verifications: AtomicUsize::new(0),
            maximum_concurrent_verifications: options.maximum_concurrent_verifications,
            request_metrics: RequestMetrics::default(),
            work_metrics,
        })
    }

    #[must_use]
    pub fn authorizer(self) -> SharedAuthorizer {
        Arc::new(self)
    }

    #[must_use]
    pub fn metric_sink(&self) -> Arc<SignedTokenMetricSink> {
        self.work_metrics.clone()
    }

    fn verify_or_lookup(
        &self,
        credential: &[u8],
        now_seconds: u64,
    ) -> Result<Arc<CacheValue>, AuthorizationDenial> {
        if cognivium_credentials::validate_bearer(credential).is_err() {
            return Err(AuthorizationDenial::new(DenialReason::InvalidCredential));
        }
        let digest = *blake3::hash(credential).as_bytes();
        if let Some(value) = self.cache.lookup(&digest)? {
            if let Err(error) = self.snapshot.revalidate_at(&value.capability, now_seconds) {
                self.cache.evict(&digest)?;
                return Err(map_token_error(error.kind));
            }
            increment(&self.work_metrics.cache_hits);
            return Ok(value);
        }

        let _permit = self.try_acquire_verification_permit()?;
        increment(&self.work_metrics.signature_verifications);
        let compact = std::str::from_utf8(credential)
            .map_err(|_| AuthorizationDenial::new(DenialReason::InvalidCredential))?;
        let capability = self
            .snapshot
            .verify_at(compact, now_seconds)
            .map_err(|error| map_token_error(error.kind))?;
        let effective_capabilities = validate_token_vocabulary(&capability)?;
        let value = Arc::new(CacheValue {
            capability,
            effective_capabilities,
        });
        self.cache.insert(digest, value.clone())?;
        Ok(value)
    }

    fn try_acquire_verification_permit(
        &self,
    ) -> Result<VerificationPermit<'_>, AuthorizationDenial> {
        let acquired = self
            .in_flight_verifications
            .fetch_update(Ordering::Acquire, Ordering::Relaxed, |current| {
                (current < self.maximum_concurrent_verifications).then_some(current + 1)
            })
            .is_ok();
        if !acquired {
            increment(&self.work_metrics.verification_overloads);
            return Err(AuthorizationDenial::new(DenialReason::ProviderUnavailable));
        }
        Ok(VerificationPermit {
            in_flight: &self.in_flight_verifications,
        })
    }

    fn snapshot_metrics(&self) -> AuthorizationMetrics {
        AuthorizationMetrics {
            attempts: self.request_metrics.attempts.load(Ordering::Relaxed),
            authenticated: self.request_metrics.authenticated.load(Ordering::Relaxed),
            authorized: self.request_metrics.authorized.load(Ordering::Relaxed),
            unauthorized: self.request_metrics.unauthorized.load(Ordering::Relaxed),
            forbidden: self.request_metrics.forbidden.load(Ordering::Relaxed),
            expired: self.request_metrics.expired.load(Ordering::Relaxed),
            constraint_denied: self
                .request_metrics
                .constraint_denied
                .load(Ordering::Relaxed),
            unavailable: self.request_metrics.unavailable.load(Ordering::Relaxed),
            configuration_generation: self.snapshot.policy_generation(),
            configuration_reload_successes: 0,
            configuration_reload_failures: 0,
            configuration_available: true,
            signature_verifications: self
                .work_metrics
                .signature_verifications
                .load(Ordering::Relaxed),
            signature_cache_hits: self.work_metrics.cache_hits.load(Ordering::Relaxed),
            signature_verification_overloads: self
                .work_metrics
                .verification_overloads
                .load(Ordering::Relaxed),
            ..AuthorizationMetrics::default()
        }
    }
}

impl fmt::Debug for SignedTokenProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SignedTokenProvider")
            .field("policy_generation", &self.snapshot.policy_generation())
            .field("cache_entries", &self.cache.capacity())
            .field(
                "maximum_concurrent_verifications",
                &self.maximum_concurrent_verifications,
            )
            .finish_non_exhaustive()
    }
}

impl AuthorizationProvider for SignedTokenProvider {
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        Some(*self.snapshot.source_digest())
    }
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now_ms: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        let value = self.verify_or_lookup(credential, now_ms / 1_000)?;
        if context.resource_domain != context.action.resource_domain() {
            return Err(AuthorizationDenial::new(DenialReason::ConstraintDenied));
        }
        value
            .capability
            .authorize(
                context.action.as_str(),
                context.resource_domain,
                context.workspace.as_deref(),
                context.purpose.as_deref(),
            )
            .map_err(|error| map_token_error(error.kind))?;
        let expires_at_ms = value
            .capability
            .expires_at_seconds
            .checked_mul(1_000)
            .ok_or_else(|| AuthorizationDenial::new(DenialReason::ConstraintDenied))?;
        Ok(AuthorizedPrincipal::new(
            value.capability.tenant.clone(),
            value.capability.subject.clone(),
            value.effective_capabilities,
            value.capability.policy_generation,
            context_digest(
                &value.capability,
                value.effective_capabilities,
                self.snapshot.source_digest(),
                context,
            ),
        )
        .with_credential_expiry(Some(expires_at_ms)))
    }

    fn policy_generation(&self) -> u64 {
        self.snapshot.policy_generation()
    }

    fn metrics(&self) -> AuthorizationMetrics {
        self.snapshot_metrics()
    }

    fn observe(&self, observation: AuthorizationObservation) {
        match observation {
            AuthorizationObservation::Attempt => increment(&self.request_metrics.attempts),
            AuthorizationObservation::Authorized => {
                increment(&self.request_metrics.authenticated);
                increment(&self.request_metrics.authorized);
            }
            AuthorizationObservation::Denied(DenialReason::ProviderUnavailable) => {
                increment(&self.request_metrics.unavailable);
            }
            AuthorizationObservation::Denied(reason) if reason.is_unauthorized() => {
                increment(&self.request_metrics.unauthorized);
            }
            AuthorizationObservation::Denied(reason) => {
                increment(&self.request_metrics.authenticated);
                increment(&self.request_metrics.forbidden);
                if reason == DenialReason::Expired {
                    increment(&self.request_metrics.expired);
                }
                if reason == DenialReason::ConstraintDenied {
                    increment(&self.request_metrics.constraint_denied);
                }
            }
        }
    }
}

struct CacheValue {
    capability: VerifiedCapability,
    effective_capabilities: u64,
}

struct CacheEntry {
    digest: [u8; 32],
    value: Arc<CacheValue>,
}

struct CacheShard {
    slots: Mutex<Box<[Option<CacheEntry>]>>,
}

struct SuccessCache {
    shards: Box<[CacheShard]>,
    capacity: usize,
    slots_per_shard: usize,
}

impl SuccessCache {
    fn new(capacity: usize, shard_count: usize) -> Self {
        if capacity == 0 {
            return Self {
                shards: Box::new([]),
                capacity: 0,
                slots_per_shard: 0,
            };
        }
        let slots_per_shard = capacity / shard_count;
        let shards = (0..shard_count)
            .map(|_| CacheShard {
                slots: Mutex::new(
                    (0..slots_per_shard)
                        .map(|_| None)
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                ),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            capacity,
            slots_per_shard,
        }
    }

    const fn capacity(&self) -> usize {
        self.capacity
    }

    fn lookup(&self, digest: &[u8; 32]) -> Result<Option<Arc<CacheValue>>, AuthorizationDenial> {
        let Some((shard, slot)) = self.position(digest) else {
            return Ok(None);
        };
        let slots = self.shards[shard]
            .slots
            .lock()
            .map_err(|_| AuthorizationDenial::new(DenialReason::ProviderUnavailable))?;
        Ok(slots[slot]
            .as_ref()
            .filter(|entry| entry.digest == *digest)
            .map(|entry| entry.value.clone()))
    }

    fn insert(&self, digest: [u8; 32], value: Arc<CacheValue>) -> Result<(), AuthorizationDenial> {
        let Some((shard, slot)) = self.position(&digest) else {
            return Ok(());
        };
        let mut slots = self.shards[shard]
            .slots
            .lock()
            .map_err(|_| AuthorizationDenial::new(DenialReason::ProviderUnavailable))?;
        slots[slot] = Some(CacheEntry { digest, value });
        Ok(())
    }

    fn evict(&self, digest: &[u8; 32]) -> Result<(), AuthorizationDenial> {
        let Some((shard, slot)) = self.position(digest) else {
            return Ok(());
        };
        let mut slots = self.shards[shard]
            .slots
            .lock()
            .map_err(|_| AuthorizationDenial::new(DenialReason::ProviderUnavailable))?;
        if slots[slot]
            .as_ref()
            .is_some_and(|entry| entry.digest == *digest)
        {
            slots[slot] = None;
        }
        Ok(())
    }

    fn position(&self, digest: &[u8; 32]) -> Option<(usize, usize)> {
        if self.shards.is_empty() {
            return None;
        }
        let shard_hash = u64::from_le_bytes(digest[..8].try_into().expect("fixed digest slice"));
        let slot_hash = u64::from_le_bytes(digest[8..16].try_into().expect("fixed digest slice"));
        let shard = usize::try_from(shard_hash % self.shards.len() as u64)
            .expect("shard modulo fits usize");
        let slot = usize::try_from(slot_hash % self.slots_per_shard as u64)
            .expect("slot modulo fits usize");
        Some((shard, slot))
    }
}

struct VerificationPermit<'a> {
    in_flight: &'a AtomicUsize,
}

impl Drop for VerificationPermit<'_> {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Release);
    }
}

fn validate_options(options: SignedTokenOptions) -> Result<(), Error> {
    if options.maximum_concurrent_verifications == 0
        || options.maximum_concurrent_verifications > MAXIMUM_VERIFICATIONS
    {
        return Err(invalid(
            "signed token verification concurrency is outside its boundary",
        ));
    }
    if options.cache_entries == 0 {
        if options.cache_shards != 1 {
            return Err(invalid(
                "a disabled signed token cache requires one empty shard",
            ));
        }
        return Ok(());
    }
    if options.cache_entries < 16
        || options.cache_entries > MAXIMUM_CACHE_ENTRIES
        || !options.cache_entries.is_power_of_two()
        || options.cache_shards == 0
        || options.cache_shards > MAXIMUM_CACHE_SHARDS
        || !options.cache_shards.is_power_of_two()
        || options.cache_shards > options.cache_entries
        || !options.cache_entries.is_multiple_of(options.cache_shards)
    {
        return Err(invalid("signed token cache geometry is invalid"));
    }
    Ok(())
}

fn validate_policy_vocabulary(snapshot: &TrustSnapshot) -> Result<(), Error> {
    if snapshot
        .issuer_policies()
        .flat_map(|policy| policy.capability_ceiling())
        .any(|capability| Action::parse(capability).is_none())
    {
        return Err(invalid(
            "signed token issuer ceiling contains an unknown capability",
        ));
    }
    Ok(())
}

fn validate_token_vocabulary(capability: &VerifiedCapability) -> Result<u64, AuthorizationDenial> {
    let mut effective = 0_u64;
    for value in &capability.capabilities {
        let action = Action::parse(value)
            .ok_or_else(|| AuthorizationDenial::new(DenialReason::CapabilityDenied))?;
        effective |= action.bit();
    }
    if capability.resources.iter().any(|resource| {
        !Action::ALL
            .into_iter()
            .any(|action| action.resource_domain() == resource)
    }) {
        return Err(AuthorizationDenial::new(DenialReason::ConstraintDenied));
    }
    Ok(effective)
}

fn map_token_error(kind: TokenErrorKind) -> AuthorizationDenial {
    let reason = match kind {
        TokenErrorKind::NotYetValid => DenialReason::NotYetValid,
        TokenErrorKind::Expired => DenialReason::Expired,
        TokenErrorKind::CapabilityDenied => DenialReason::CapabilityDenied,
        TokenErrorKind::ConstraintDenied => DenialReason::ConstraintDenied,
        TokenErrorKind::Configuration
        | TokenErrorKind::Malformed
        | TokenErrorKind::InvalidSignature
        | TokenErrorKind::InvalidIssuer
        | TokenErrorKind::InvalidAudience
        | TokenErrorKind::Revoked => DenialReason::InvalidCredential,
    };
    AuthorizationDenial::new(reason)
}

fn context_digest(
    capability: &VerifiedCapability,
    effective_capabilities: u64,
    snapshot_digest: &[u8; 32],
    context: &RequestSecurityContext,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    append(&mut hasher, b"cognivium.authorization-context.v1");
    append(&mut hasher, b"signed-token");
    append(&mut hasher, &capability.policy_generation.to_le_bytes());
    append(&mut hasher, snapshot_digest);
    append(&mut hasher, capability.issuer.as_bytes());
    append(&mut hasher, capability.tenant.as_bytes());
    append(&mut hasher, capability.subject.as_bytes());
    append(&mut hasher, &effective_capabilities.to_le_bytes());
    append_set(&mut hasher, &capability.resources);
    append_set(&mut hasher, &capability.workspaces);
    append_set(&mut hasher, &capability.purposes);
    append(&mut hasher, &capability.issued_at_seconds.to_le_bytes());
    append_optional_u64(&mut hasher, capability.not_before_seconds);
    append(&mut hasher, &capability.expires_at_seconds.to_le_bytes());
    append(&mut hasher, context.action.as_str().as_bytes());
    append(&mut hasher, context.resource_domain.as_bytes());
    append_optional(&mut hasher, context.purpose.as_deref());
    append_optional(&mut hasher, context.workspace.as_deref());
    *hasher.finalize().as_bytes()
}

fn append_set(hasher: &mut blake3::Hasher, values: &std::collections::BTreeSet<String>) {
    append(hasher, &(values.len() as u64).to_le_bytes());
    for value in values {
        append(hasher, value.as_bytes());
    }
}

fn append_optional(hasher: &mut blake3::Hasher, value: Option<&str>) {
    match value {
        Some(value) => {
            append(hasher, &[1]);
            append(hasher, value.as_bytes());
        }
        None => append(hasher, &[0]),
    }
}

fn append_optional_u64(hasher: &mut blake3::Hasher, value: Option<u64>) {
    match value {
        Some(value) => {
            append(hasher, &[1]);
            append(hasher, &value.to_le_bytes());
        }
        None => append(hasher, &[0]),
    }
}

fn append(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.to_owned())
}

#[cfg(test)]
mod tests;
