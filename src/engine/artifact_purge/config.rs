use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtifactPurgeConfig {
    /// Opt-in until the new default has its independent performance evidence.
    pub enabled: bool,
    /// Global cutoff policy, not a persisted per-generation retention promise.
    pub grace_seconds: u64,
    pub window_candidates: usize,
    pub batch_limit: u32,
    /// Monotonic cooldown between completed cycles and after execution errors.
    pub cycle_interval_millis: u64,
}

impl Default for ArtifactPurgeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            grace_seconds: 31_536_000,
            window_candidates: 256,
            batch_limit: 16,
            cycle_interval_millis: 60_000,
        }
    }
}

impl ArtifactPurgeConfig {
    pub fn validate(self) -> Result<()> {
        if !(3_600..=31_536_000).contains(&self.grace_seconds)
            || !(1..=65_536).contains(&self.window_candidates)
            || !(1..=4096).contains(&self.batch_limit)
            || !(1_000..=86_400_000).contains(&self.cycle_interval_millis)
        {
            return Err(Error::InvalidInput(
                "background artifact purge policy is outside its bounds".into(),
            ));
        }
        Ok(())
    }
}
