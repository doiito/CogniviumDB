//! Bounded failure-only observations; no identity, path, digest or payload log.
use super::*;
use cognivium_policy_floor::{FloorError, directory::DirectorySecurityAnchors};

pub(super) fn floor_failure(
    phase: &'static str,
    receipt: CachedAnchorState,
    source: &DirectorySecurityAnchors,
    tenant: &str,
    deadline: Deadline,
    error: FloorError,
) {
    let now = Instant::now();
    // Cache-only read after the original failure. It cannot establish which
    // earlier internal branch failed; original error/expiry are logged apart.
    let current = source.cached_anchor_state(tenant, now + deadline.remaining());
    let cache_error = current.as_ref().err();
    let same_state = current.as_ref().ok().map(|c| c.state == receipt.state);
    let current_ttl_ms = current.as_ref().ok().map(|c| {
        c.floor
            .valid_until
            .saturating_duration_since(now)
            .as_millis()
    });
    eprintln!(
        "neutral-floor phase={phase} raw={error:?} original_ttl_ms={} original_overdue_ms={} verification_remaining_us={} cache_after_error={cache_error:?} same_state={same_state:?} current_ttl_ms={current_ttl_ms:?}",
        receipt
            .floor
            .valid_until
            .saturating_duration_since(now)
            .as_millis(),
        now.saturating_duration_since(receipt.floor.valid_until)
            .as_millis(),
        deadline.remaining().as_micros(),
    );
}
