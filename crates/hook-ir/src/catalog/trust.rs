//! Per-tenant signing-authority projection for Hook rule replay and rotation.

use super::{HOOK_CATALOG_MEMORY_BYTES, HookCatalog};
use crate::{
    HOOK_TRUST_STAGES, HookError, HookTrustSnapshotV2, TrustHead, TrustLineage, hook_catalog_digest,
};
use cognivium_common::SharedMemoryBudget;
use std::{collections::BTreeMap, fmt};

pub struct PreparedTrustTransition {
    tenant: String,
    expected_head: TrustHead,
    expected_catalog_digest: [u8; 32],
    next_head: TrustHead,
}

impl fmt::Debug for PreparedTrustTransition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PreparedTrustTransition([REDACTED])")
    }
}

pub(super) enum TrustAuthority {
    Legacy,
    Rotating {
        lineages: BTreeMap<String, TrustLineage>,
        heads: BTreeMap<String, TrustHead>,
    },
}

impl TrustAuthority {
    pub(super) fn rule_head(&self, tenant: &str) -> Option<&TrustHead> {
        match self {
            Self::Legacy => None,
            Self::Rotating { heads, .. } => heads.get(tenant),
        }
    }

    pub(super) fn accepts_rule_key(&self, tenant: &str, key_id: &str) -> bool {
        matches!(self, Self::Legacy)
            || self.rule_head(tenant).map(TrustHead::active_key_id) == Some(key_id)
    }
}

impl HookCatalog {
    pub fn new_with_snapshot(
        snapshot: HookTrustSnapshotV2,
        retained_parent: &SharedMemoryBudget,
    ) -> Self {
        let (roots, lineages) = snapshot.into_parts();
        let heads = lineages
            .iter()
            .map(|(tenant, lineage)| (tenant.clone(), lineage.genesis_head()))
            .collect();
        Self {
            roots,
            authority: TrustAuthority::Rotating { lineages, heads },
            memory: retained_parent.child(HOOK_CATALOG_MEMORY_BYTES),
            entries: BTreeMap::new(),
        }
    }

    pub fn trust_head(&self, tenant: &str) -> Option<&TrustHead> {
        match &self.authority {
            TrustAuthority::Legacy => None,
            TrustAuthority::Rotating { heads, .. } => heads.get(tenant),
        }
    }

    pub fn finish_recovery(&self) -> Result<(), HookError> {
        let TrustAuthority::Rotating { lineages, heads } = &self.authority else {
            return Ok(());
        };
        if lineages.len() != heads.len()
            || lineages.iter().any(|(tenant, lineage)| {
                heads.get(tenant).is_none_or(|head| !lineage.accepts(head))
            })
        {
            return Err(HookError::Invalid);
        }
        Ok(())
    }

    pub fn prepare_trust_transition(
        &self,
        document_bytes: &[u8],
        previous_signature: &[u8],
        next_signature: &[u8],
        tenant: &str,
    ) -> Result<PreparedTrustTransition, HookError> {
        self.prepare_trust_transition_inner(
            document_bytes,
            previous_signature,
            next_signature,
            tenant,
            true,
        )
    }

    pub fn prepare_trust_transition_for_replay(
        &self,
        document_bytes: &[u8],
        previous_signature: &[u8],
        next_signature: &[u8],
        tenant: &str,
    ) -> Result<PreparedTrustTransition, HookError> {
        self.prepare_trust_transition_inner(
            document_bytes,
            previous_signature,
            next_signature,
            tenant,
            false,
        )
    }

    fn prepare_trust_transition_inner(
        &self,
        document_bytes: &[u8],
        previous_signature: &[u8],
        next_signature: &[u8],
        tenant: &str,
        require_planned_pair: bool,
    ) -> Result<PreparedTrustTransition, HookError> {
        let TrustAuthority::Rotating { lineages, heads } = &self.authority else {
            return Err(HookError::Invalid);
        };
        let lineage = lineages.get(tenant).ok_or(HookError::Invalid)?;
        let expected_head = heads.get(tenant).cloned().ok_or(HookError::Invalid)?;
        let stamps = HOOK_TRUST_STAGES.map(|stage| self.stamp(tenant, stage));
        let catalog_digest = hook_catalog_digest(tenant, stamps)?;
        let verified = self.roots.verify_trust_transition(
            document_bytes,
            previous_signature,
            next_signature,
            tenant,
            &expected_head,
            catalog_digest,
        )?;
        let next_head = verified.next_head();
        if require_planned_pair {
            let planned = [expected_head.clone(), next_head.clone()];
            if lineage.accepted_heads() != planned {
                return Err(HookError::Invalid);
            }
        }
        Ok(PreparedTrustTransition {
            tenant: tenant.to_owned(),
            expected_head,
            expected_catalog_digest: catalog_digest,
            next_head,
        })
    }

    pub fn apply_trust_transition(
        &mut self,
        prepared: PreparedTrustTransition,
    ) -> Result<TrustHead, HookError> {
        let stamps = HOOK_TRUST_STAGES.map(|stage| self.stamp(&prepared.tenant, stage));
        if hook_catalog_digest(&prepared.tenant, stamps)? != prepared.expected_catalog_digest {
            return Err(HookError::Invalid);
        }
        let TrustAuthority::Rotating { heads, .. } = &mut self.authority else {
            return Err(HookError::Invalid);
        };
        let current = heads.get_mut(&prepared.tenant).ok_or(HookError::Invalid)?;
        if *current != prepared.expected_head {
            return Err(HookError::Invalid);
        }
        *current = prepared.next_head.clone();
        Ok(prepared.next_head)
    }
}
