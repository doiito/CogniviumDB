//! Bounded in-memory projection of signed durable Hook changes.
//! WAL ownership and authorization belong to the database caller.

use crate::{HookError, Stage, TrustedKeys, VerifiedRule, valid_tenant};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

mod trust;
pub use trust::PreparedTrustTransition;
use trust::TrustAuthority;

pub const MAX_HOOK_ENTRIES: usize = 128;
pub const HOOK_CATALOG_MEMORY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleStamp {
    pub generation: u64,
    pub digest: [u8; 32],
}

struct Entry {
    stamp: RuleStamp,
    rule: Option<VerifiedRule>,
    _reservation: MemoryReservation,
}

pub struct PreparedChange {
    key: (String, Stage),
    expected_previous: Option<RuleStamp>,
    expected_trust_head: Option<crate::TrustHead>,
    entry: Entry,
}

impl fmt::Debug for PreparedChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PreparedChange([REDACTED])")
    }
}

pub struct HookCatalog {
    roots: TrustedKeys,
    authority: TrustAuthority,
    memory: SharedMemoryBudget,
    entries: BTreeMap<(String, Stage), Entry>,
}

impl fmt::Debug for HookCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HookCatalog")
            .field("entries", &self.entries.len())
            .field("charged_bytes", &self.memory.usage().used)
            .finish()
    }
}

impl Default for HookCatalog {
    fn default() -> Self {
        Self::new(
            TrustedKeys::default(),
            &SharedMemoryBudget::new(HOOK_CATALOG_MEMORY_BYTES),
        )
    }
}

impl HookCatalog {
    pub fn new(roots: TrustedKeys, retained_parent: &SharedMemoryBudget) -> Self {
        Self {
            roots,
            authority: TrustAuthority::Legacy,
            memory: retained_parent.child(HOOK_CATALOG_MEMORY_BYTES),
            entries: BTreeMap::new(),
        }
    }

    pub fn charged_bytes(&self) -> usize {
        self.memory.usage().used
    }

    pub fn stamp(&self, tenant: &str, stage: Stage) -> Option<RuleStamp> {
        self.entries
            .get(&(tenant.to_owned(), stage))
            .map(|entry| entry.stamp)
    }

    pub fn current(
        &self,
        tenant: &str,
        stage: Stage,
        now_unix_ms: u64,
    ) -> Result<Option<&VerifiedRule>, HookError> {
        if !valid_tenant(tenant) {
            return Err(HookError::Invalid);
        }
        match self.entries.get(&(tenant.to_owned(), stage)) {
            None => Ok(None),
            Some(entry) => {
                let rule = entry.rule.as_ref().ok_or(HookError::Revoked)?;
                if now_unix_ms >= rule.expires_at_unix_ms() {
                    return Err(HookError::Expired);
                }
                Ok(Some(rule))
            }
        }
    }

    /// Prepare must run before WAL append. The returned memory owner makes
    /// application allocation-bounded and releases itself if WAL does not start.
    pub fn prepare(
        &self,
        bytes: &[u8],
        signature: &[u8],
        tenant: &str,
        key_id: &str,
        stage: Stage,
        committed_at_unix_ms: u64,
    ) -> Result<PreparedChange, HookError> {
        if !self.authority.accepts_rule_key(tenant, key_id) {
            return Err(HookError::Signature);
        }
        let rule = self.roots.verify_rule(
            bytes,
            signature,
            tenant,
            key_id,
            stage,
            committed_at_unix_ms,
        )?;
        let previous = self.stamp(tenant, stage);
        let signed_previous = rule
            .expected_previous()
            .map(|(generation, digest)| RuleStamp { generation, digest });
        let valid_generation = match previous {
            None => rule.generation() == 1 && signed_previous.is_none(),
            Some(previous) => {
                previous.generation.checked_add(1) == Some(rule.generation())
                    && signed_previous == Some(previous)
            }
        };
        if !valid_generation || (previous.is_none() && self.entries.len() >= MAX_HOOK_ENTRIES) {
            return Err(HookError::Invalid);
        }
        let charge = bytes
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(1024))
            .ok_or(HookError::Exhausted)?;
        let reservation = self
            .memory
            .reserve(charge)
            .map_err(|_| HookError::Exhausted)?;
        let stamp = RuleStamp {
            generation: rule.generation(),
            digest: *rule.digest(),
        };
        let entry = Entry {
            stamp,
            rule: (!rule.is_revocation()).then_some(rule),
            _reservation: reservation,
        };
        Ok(PreparedChange {
            key: (tenant.to_owned(), stage),
            expected_previous: previous,
            expected_trust_head: self.authority.rule_head(tenant).cloned(),
            entry,
        })
    }

    pub fn apply(&mut self, prepared: PreparedChange) -> Result<RuleStamp, HookError> {
        if self.stamp(&prepared.key.0, prepared.key.1) != prepared.expected_previous
            || self.authority.rule_head(&prepared.key.0) != prepared.expected_trust_head.as_ref()
        {
            return Err(HookError::Invalid);
        }
        let stamp = prepared.entry.stamp;
        self.entries.insert(prepared.key, prepared.entry);
        Ok(stamp)
    }
}

#[cfg(test)]
mod tests;
