use std::fmt;
use std::time::Duration;

use crate::config::RefreshConfig;
use crate::error::{OidcError, refresh};

const MINIMUM_RETRY_DELAY: Duration = Duration::from_millis(1);

/// A persisted-wall-clock plus process-monotonic freshness boundary.
///
/// Callers pass elapsed process time from one captured `Instant`; the type does
/// not read clocks itself, which keeps policy deterministic and testable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshnessWindow {
    validated_at_unix_seconds: u64,
    opened_age: Duration,
    stale_if_error: Duration,
}

impl FreshnessWindow {
    pub fn open(
        validated_at_unix_seconds: u64,
        now_unix_seconds: u64,
        stale_if_error: Duration,
    ) -> Result<Self, OidcError> {
        if validated_at_unix_seconds == 0
            || stale_if_error.is_zero()
            || now_unix_seconds < validated_at_unix_seconds
        {
            return Err(refresh("OIDC freshness clock boundary is invalid"));
        }
        let opened_age = Duration::from_secs(now_unix_seconds - validated_at_unix_seconds);
        if opened_age >= stale_if_error {
            return Err(refresh("OIDC trust snapshot is beyond its stale boundary"));
        }
        Ok(Self {
            validated_at_unix_seconds,
            opened_age,
            stale_if_error,
        })
    }

    #[must_use]
    pub const fn validated_at_unix_seconds(&self) -> u64 {
        self.validated_at_unix_seconds
    }

    /// Returns remaining usable time. A backward wall-clock step fails closed;
    /// a forward step or monotonic process time can only shorten the window.
    #[must_use]
    pub fn remaining(&self, now_unix_seconds: u64, process_elapsed: Duration) -> Option<Duration> {
        let wall_age = now_unix_seconds
            .checked_sub(self.validated_at_unix_seconds)
            .map(Duration::from_secs)?;
        let monotonic_age = self.opened_age.checked_add(process_elapsed)?;
        self.stale_if_error
            .checked_sub(wall_age.max(monotonic_age))
            .filter(|remaining| !remaining.is_zero())
    }
}

/// Bounded exponential failure delay with deterministic, domain-separated
/// jitter. It owns no clock and never schedules beyond the stale deadline.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RefreshBackoff {
    consecutive_failures: u32,
}

impl fmt::Debug for RefreshBackoff {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RefreshBackoff")
            .field("consecutive_failures", &self.consecutive_failures)
            .finish()
    }
}

impl Default for RefreshBackoff {
    fn default() -> Self {
        Self::new()
    }
}

impl RefreshBackoff {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            consecutive_failures: 0,
        }
    }

    #[must_use]
    pub const fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    pub fn reset(&mut self) {
        self.consecutive_failures = 0;
    }

    /// Records one failure and returns the next bounded delay. `None` means no
    /// usable stale time remains and the caller must fail closed immediately.
    pub fn fail(
        &mut self,
        config: &RefreshConfig,
        seed: &[u8; 32],
        remaining_stale: Duration,
    ) -> Option<Duration> {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if remaining_stale.is_zero() {
            return None;
        }
        let shift = self.consecutive_failures.saturating_sub(1).min(63);
        let multiplier = 1_u128.checked_shl(shift).unwrap_or(u128::MAX);
        let initial = config.failure_backoff_initial().as_millis();
        let maximum = config.failure_backoff_maximum().as_millis();
        let base = initial.saturating_mul(multiplier).min(maximum);
        let jitter = u128::from(config.failure_jitter_percent());
        let span = base.saturating_mul(jitter) / 100;
        let offset = deterministic_offset(seed, self.consecutive_failures, span);
        let delay_millis = base.saturating_sub(span).saturating_add(offset);
        let delay = duration_from_millis(delay_millis).max(MINIMUM_RETRY_DELAY);
        Some(delay.min(remaining_stale))
    }
}

fn deterministic_offset(seed: &[u8; 32], attempt: u32, span: u128) -> u128 {
    if span == 0 {
        return 0;
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-oidc-refresh-jitter-v1\0");
    hasher.update(seed);
    hasher.update(&attempt.to_le_bytes());
    let bytes = hasher.finalize();
    let sample = u64::from_le_bytes(bytes.as_bytes()[..8].try_into().expect("fixed slice"));
    u128::from(sample) % span.saturating_mul(2).saturating_add(1)
}

fn duration_from_millis(value: u128) -> Duration {
    Duration::from_millis(u64::try_from(value).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use cognivium_auth_token::SignatureAlgorithmRegistry;
    use serde_json::json;

    use super::*;
    use crate::OidcConfig;

    fn refresh() -> RefreshConfig {
        let source = json!({
            "format":"cognivium.authorization-oidc.v1", "policy_epoch":1,
            "refresh": {
                "minimum_seconds":30, "maximum_seconds":300,
                "stale_if_error_seconds":3600, "connect_timeout_millis":1000,
                "request_timeout_millis":5000, "failure_backoff_initial_millis":500,
                "failure_backoff_maximum_seconds":60, "failure_jitter_percent":20,
                "maximum_parallel_fetches":1
            },
            "network":{"address_scope":"public","cache_directory":"/var/lib/cognivium/oidc"},
            "issuers":[{
                "issuer":"https://identity.example", "audiences":["db"],
                "algorithms":["EdDSA"], "maximum_lifetime_seconds":300,
                "clock_skew_seconds":0, "capability_ceiling":["knowledge.read"],
                "workspace_required":false, "purpose_required":false
            }]
        });
        OidcConfig::from_json(
            &serde_json::to_vec(&source).unwrap(),
            &SignatureAlgorithmRegistry::production().unwrap(),
        )
        .unwrap()
        .refresh()
        .clone()
    }

    #[test]
    fn freshness_uses_the_stricter_clock_and_rejects_rollback() {
        let window = FreshnessWindow::open(1_000, 1_100, Duration::from_secs(300)).unwrap();
        assert_eq!(
            window.remaining(1_150, Duration::from_secs(20)),
            Some(Duration::from_secs(150))
        );
        assert_eq!(window.remaining(1_101, Duration::from_secs(250)), None);
        assert_eq!(window.remaining(999, Duration::ZERO), None);
        assert!(FreshnessWindow::open(1_000, 999, Duration::from_secs(1)).is_err());
        assert!(FreshnessWindow::open(1_000, 1_002, Duration::from_secs(1)).is_err());
    }

    #[test]
    fn exponential_backoff_is_deterministic_bounded_and_resettable() {
        let config = refresh();
        let seed = [7; 32];
        let mut first = RefreshBackoff::new();
        let mut second = RefreshBackoff::new();
        for attempt in 1..=20 {
            let left = first
                .fail(&config, &seed, Duration::from_secs(3_600))
                .unwrap();
            let right = second
                .fail(&config, &seed, Duration::from_secs(3_600))
                .unwrap();
            assert_eq!(left, right);
            assert!(left >= Duration::from_millis(400));
            assert!(left <= Duration::from_secs(72));
            assert_eq!(first.consecutive_failures(), attempt);
        }
        assert_eq!(
            first.fail(&config, &seed, Duration::from_millis(17)),
            Some(Duration::from_millis(17))
        );
        assert_eq!(first.fail(&config, &seed, Duration::ZERO), None);
        first.reset();
        assert_eq!(first.consecutive_failures(), 0);
    }
}
