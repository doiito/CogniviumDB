//! Bounded, domain-separated trust-authority transition primitives.
//!
//! This module validates operator-provided roots and signatures only. Durable
//! publication, authorization and recovery fencing remain database concerns.

use crate::{
    HookError, MAX_TRUST_ROOTS, RuleStamp, Stage, TrustedKeys, valid_key_id, valid_tenant,
};
use cognivium_common::Digest;
use ring::{digest, signature};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

pub const MAX_TRUST_TRANSITION_BYTES: usize = 4 * 1024;
pub const HOOK_TRUST_STAGES: [Stage; 5] = [
    Stage::ResourceWrite,
    Stage::ResourceTrigger,
    Stage::KnowledgePromotion,
    Stage::Query,
    Stage::Event,
];

const TRANSITION_SIGNING_DOMAIN: &[u8] = b"cognivium-hook-trust-transition-v1\0";
const TRANSITION_DIGEST_DOMAIN: &[u8] = b"cognivium-hook-trust-transition-digest-v1\0";
const PUBLIC_KEY_DIGEST_DOMAIN: &[u8] = b"cognivium-hook-trust-public-key-v1\0";
const CATALOG_DIGEST_DOMAIN: &[u8] = b"cognivium-hook-trust-catalog-v1\0";
const LEGACY_SNAPSHOT_DIGEST_DOMAIN: &[u8] = b"cognivium-hook-trust-roots-v1-digest-v1\0";
const SNAPSHOT_DIGEST_DOMAIN: &[u8] = b"cognivium-hook-trust-snapshot-v2-digest-v1\0";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustTransitionDocument {
    pub format: String,
    pub tenant: String,
    pub generation: u64,
    pub expected_previous_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_previous_digest: Option<[u8; 32]>,
    pub previous_key_id: String,
    pub next_key_id: String,
    pub next_public_key_digest: [u8; 32],
    pub catalog_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustHead {
    generation: u64,
    transition_digest: Option<[u8; 32]>,
    active_key_id: String,
}

impl TrustHead {
    pub fn genesis(active_key_id: impl Into<String>) -> Self {
        Self {
            generation: 0,
            transition_digest: None,
            active_key_id: active_key_id.into(),
        }
    }

    pub fn from_transition(
        generation: u64,
        transition_digest: [u8; 32],
        active_key_id: impl Into<String>,
    ) -> Self {
        Self {
            generation,
            transition_digest: Some(transition_digest),
            active_key_id: active_key_id.into(),
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn transition_digest(&self) -> Option<&[u8; 32]> {
        self.transition_digest.as_ref()
    }

    pub fn active_key_id(&self) -> &str {
        &self.active_key_id
    }

    fn well_formed_for(&self, tenant: &str, roots: &TrustedKeys) -> bool {
        valid_tenant(tenant)
            && valid_key_id(&self.active_key_id)
            && roots.contains_key(tenant, &self.active_key_id)
            && if self.generation == 0 {
                self.transition_digest.is_none()
            } else {
                self.transition_digest.is_some_and(|value| value != [0; 32])
            }
    }

    fn valid_for(&self, tenant: &str, genesis_key_id: &str, roots: &TrustedKeys) -> bool {
        self.well_formed_for(tenant, roots)
            && (self.generation != 0 || self.active_key_id == genesis_key_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustLineage {
    tenant: String,
    genesis_key_id: String,
    accepted_heads: Vec<TrustHead>,
}

impl TrustLineage {
    pub fn new(
        tenant: impl Into<String>,
        genesis_key_id: impl Into<String>,
        accepted_heads: Vec<TrustHead>,
        roots: &TrustedKeys,
    ) -> Result<Self, HookError> {
        let lineage = Self {
            tenant: tenant.into(),
            genesis_key_id: genesis_key_id.into(),
            accepted_heads,
        };
        if !lineage.valid_against(roots) {
            return Err(HookError::Invalid);
        }
        Ok(lineage)
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub fn genesis_key_id(&self) -> &str {
        &self.genesis_key_id
    }

    pub fn genesis_head(&self) -> TrustHead {
        TrustHead::genesis(self.genesis_key_id.clone())
    }

    pub fn accepted_heads(&self) -> &[TrustHead] {
        &self.accepted_heads
    }

    pub fn accepts(&self, head: &TrustHead) -> bool {
        self.accepted_heads.iter().any(|accepted| accepted == head)
    }

    fn valid_against(&self, roots: &TrustedKeys) -> bool {
        if !valid_tenant(&self.tenant)
            || !valid_key_id(&self.genesis_key_id)
            || !roots.contains_key(&self.tenant, &self.genesis_key_id)
            || !(1..=2).contains(&self.accepted_heads.len())
            || self
                .accepted_heads
                .iter()
                .any(|head| !head.valid_for(&self.tenant, &self.genesis_key_id, roots))
        {
            return false;
        }
        if let [previous, next] = self.accepted_heads.as_slice() {
            return previous.generation.checked_add(1) == Some(next.generation)
                && previous.active_key_id != next.active_key_id
                && roots
                    .entries
                    .get(&(self.tenant.clone(), previous.active_key_id.clone()))
                    != roots
                        .entries
                        .get(&(self.tenant.clone(), next.active_key_id.clone()));
        }
        true
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct HookTrustSnapshotV2 {
    roots: TrustedKeys,
    lineages: BTreeMap<String, TrustLineage>,
}

impl fmt::Debug for HookTrustSnapshotV2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HookTrustSnapshotV2")
            .field("root_count", &self.roots.entries.len())
            .field("lineage_count", &self.lineages.len())
            .finish()
    }
}

impl HookTrustSnapshotV2 {
    pub fn new(
        roots: TrustedKeys,
        lineages: impl IntoIterator<Item = TrustLineage>,
    ) -> Result<Self, HookError> {
        let mut by_tenant = BTreeMap::new();
        for lineage in lineages {
            if by_tenant.len() >= MAX_TRUST_ROOTS
                || !lineage.valid_against(&roots)
                || by_tenant.insert(lineage.tenant.clone(), lineage).is_some()
            {
                return Err(HookError::Invalid);
            }
        }
        let mut root_tenant_count = 0_usize;
        let mut previous_tenant: Option<&str> = None;
        for (tenant, _) in roots.entries.keys() {
            if previous_tenant != Some(tenant.as_str()) {
                root_tenant_count = root_tenant_count
                    .checked_add(1)
                    .ok_or(HookError::Exhausted)?;
                previous_tenant = Some(tenant);
                if !by_tenant.contains_key(tenant) {
                    return Err(HookError::Invalid);
                }
            }
        }
        if root_tenant_count != by_tenant.len() {
            return Err(HookError::Invalid);
        }
        Ok(Self {
            roots,
            lineages: by_tenant,
        })
    }

    pub fn roots(&self) -> &TrustedKeys {
        &self.roots
    }

    pub fn lineage(&self, tenant: &str) -> Option<&TrustLineage> {
        self.lineages.get(tenant)
    }

    pub fn lineage_count(&self) -> usize {
        self.lineages.len()
    }

    pub fn lineages(&self) -> impl ExactSizeIterator<Item = (&str, &TrustLineage)> {
        self.lineages
            .iter()
            .map(|(tenant, lineage)| (tenant.as_str(), lineage))
    }

    /// Canonical semantic identity of the complete operator acceptance
    /// snapshot. JSON ordering and whitespace are deliberately outside this
    /// identity; every validated root, lineage and accepted head is included.
    pub fn canonical_digest(&self) -> Result<Digest, HookError> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(SNAPSHOT_DIGEST_DOMAIN);
        hasher.update(
            &u32::try_from(self.roots.entries.len())
                .map_err(|_| HookError::Exhausted)?
                .to_be_bytes(),
        );
        for ((tenant, key_id), public_key) in &self.roots.entries {
            hash_length_prefixed(&mut hasher, tenant.as_bytes())?;
            hash_length_prefixed(&mut hasher, key_id.as_bytes())?;
            hasher.update(public_key);
        }
        hasher.update(
            &u32::try_from(self.lineages.len())
                .map_err(|_| HookError::Exhausted)?
                .to_be_bytes(),
        );
        for (tenant, lineage) in &self.lineages {
            hash_length_prefixed(&mut hasher, tenant.as_bytes())?;
            hash_length_prefixed(&mut hasher, lineage.genesis_key_id.as_bytes())?;
            hasher.update(&[
                u8::try_from(lineage.accepted_heads.len()).map_err(|_| HookError::Exhausted)?
            ]);
            for head in &lineage.accepted_heads {
                hasher.update(&head.generation.to_be_bytes());
                match head.transition_digest {
                    Some(value) => {
                        hasher.update(&[1]);
                        hasher.update(&value);
                    }
                    None => {
                        hasher.update(&[0]);
                    }
                }
                hash_length_prefixed(&mut hasher, head.active_key_id.as_bytes())?;
            }
        }
        Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
    }

    pub fn into_parts(self) -> (TrustedKeys, BTreeMap<String, TrustLineage>) {
        (self.roots, self.lineages)
    }

    /// Validates a v1-to-v2 migration candidate. Every operator root must be
    /// preserved exactly and every tenant must explicitly select one genesis
    /// head; no durable transition is implied by this plan.
    pub fn plan_migration_from(
        &self,
        legacy: &TrustedKeys,
    ) -> Result<HookTrustSnapshotPlan, HookError> {
        if legacy.is_empty()
            || self.roots != *legacy
            || self
                .lineages
                .values()
                .any(|lineage| lineage.accepted_heads.as_slice() != [lineage.genesis_head()])
        {
            return Err(HookError::Invalid);
        }
        Ok(HookTrustSnapshotPlan::new(
            HookTrustSnapshotPlanKind::Migrate,
            None,
            legacy.canonical_digest()?,
            self.canonical_digest()?,
            None,
        ))
    }

    /// Validates an offline single-to-dual prepare candidate and both
    /// transition signatures. Exactly one new root and one tenant lineage may
    /// change; the signed catalog digest remains bound for the online commit.
    pub fn plan_prepare_to(
        &self,
        candidate: &Self,
        document_bytes: &[u8],
        previous_signature: &[u8],
        next_signature: &[u8],
    ) -> Result<HookTrustSnapshotPlan, HookError> {
        if document_bytes.is_empty()
            || document_bytes.len() > MAX_TRUST_TRANSITION_BYTES
            || self.lineages.len() != candidate.lineages.len()
            || self
                .lineages
                .values()
                .any(|lineage| lineage.accepted_heads.len() != 1)
            || candidate.roots.entries.len()
                != self
                    .roots
                    .entries
                    .len()
                    .checked_add(1)
                    .ok_or(HookError::Exhausted)?
        {
            return Err(HookError::Invalid);
        }
        for (identity, public_key) in &self.roots.entries {
            if candidate.roots.entries.get(identity) != Some(public_key) {
                return Err(HookError::Invalid);
            }
        }
        let mut added = candidate
            .roots
            .entries
            .iter()
            .filter(|(identity, _)| !self.roots.entries.contains_key(*identity));
        let (added_identity, _) = added.next().ok_or(HookError::Invalid)?;
        if added.next().is_some() {
            return Err(HookError::Invalid);
        }

        let mut changed: Option<(&str, &TrustHead, &TrustHead)> = None;
        for (tenant, current) in &self.lineages {
            let planned = candidate.lineages.get(tenant).ok_or(HookError::Invalid)?;
            if planned == current {
                continue;
            }
            let [current_head] = current.accepted_heads.as_slice() else {
                return Err(HookError::Invalid);
            };
            let [planned_previous, planned_next] = planned.accepted_heads.as_slice() else {
                return Err(HookError::Invalid);
            };
            if planned.genesis_key_id != current.genesis_key_id
                || planned_previous != current_head
                || changed
                    .replace((tenant.as_str(), current_head, planned_next))
                    .is_some()
            {
                return Err(HookError::Invalid);
            }
        }
        let (tenant, current_head, planned_next) = changed.ok_or(HookError::Invalid)?;
        let document: TrustTransitionDocument =
            serde_json::from_slice(document_bytes).map_err(|_| HookError::Invalid)?;
        if document.tenant != tenant
            || added_identity.0 != tenant
            || added_identity.1 != document.next_key_id
        {
            return Err(HookError::Invalid);
        }
        let verified = candidate.roots.verify_trust_transition(
            document_bytes,
            previous_signature,
            next_signature,
            tenant,
            current_head,
            document.catalog_digest,
        )?;
        if &verified.next_head() != planned_next {
            return Err(HookError::Invalid);
        }
        Ok(HookTrustSnapshotPlan::new(
            HookTrustSnapshotPlanKind::Prepare,
            Some(tenant.to_owned()),
            self.canonical_digest()?,
            candidate.canonical_digest()?,
            Some(verified),
        ))
    }

    /// Validates a dual-to-next-single harden candidate. Roots are retained
    /// byte-for-byte and exactly one planned lineage drops only its previous
    /// accepted head.
    pub fn plan_harden_to(&self, candidate: &Self) -> Result<HookTrustSnapshotPlan, HookError> {
        if self.roots != candidate.roots || self.lineages.len() != candidate.lineages.len() {
            return Err(HookError::Invalid);
        }
        let mut changed: Option<String> = None;
        for (tenant, current) in &self.lineages {
            let planned = candidate.lineages.get(tenant).ok_or(HookError::Invalid)?;
            match current.accepted_heads.as_slice() {
                [_] if planned == current => {}
                [_, next]
                    if planned.genesis_key_id == current.genesis_key_id
                        && planned.accepted_heads.as_slice() == std::slice::from_ref(next)
                        && changed.replace(tenant.clone()).is_none() => {}
                _ => return Err(HookError::Invalid),
            }
        }
        let tenant = changed.ok_or(HookError::Invalid)?;
        Ok(HookTrustSnapshotPlan::new(
            HookTrustSnapshotPlanKind::Harden,
            Some(tenant),
            self.canonical_digest()?,
            candidate.canonical_digest()?,
            None,
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookTrustSnapshotPlanKind {
    Migrate,
    Prepare,
    Harden,
}

#[derive(Clone)]
pub struct HookTrustSnapshotPlan {
    kind: HookTrustSnapshotPlanKind,
    tenant: Option<String>,
    source_digest: Digest,
    candidate_digest: Digest,
    verified_transition: Option<VerifiedTrustTransition>,
}

impl fmt::Debug for HookTrustSnapshotPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HookTrustSnapshotPlan")
            .field("kind", &self.kind)
            .field("tenant", &self.tenant)
            .field("source_digest", &self.source_digest)
            .field("candidate_digest", &self.candidate_digest)
            .field(
                "verified_transition",
                &self.verified_transition.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl HookTrustSnapshotPlan {
    fn new(
        kind: HookTrustSnapshotPlanKind,
        tenant: Option<String>,
        source_digest: Digest,
        candidate_digest: Digest,
        verified_transition: Option<VerifiedTrustTransition>,
    ) -> Self {
        Self {
            kind,
            tenant,
            source_digest,
            candidate_digest,
            verified_transition,
        }
    }

    pub fn kind(&self) -> HookTrustSnapshotPlanKind {
        self.kind
    }

    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }

    pub fn source_digest(&self) -> &Digest {
        &self.source_digest
    }

    pub fn candidate_digest(&self) -> &Digest {
        &self.candidate_digest
    }

    pub fn verified_transition(&self) -> Option<&VerifiedTrustTransition> {
        self.verified_transition.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedTrustTransition {
    document: TrustTransitionDocument,
    digest: [u8; 32],
}

impl VerifiedTrustTransition {
    pub fn document(&self) -> &TrustTransitionDocument {
        &self.document
    }

    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }

    pub fn next_head(&self) -> TrustHead {
        TrustHead::from_transition(
            self.document.generation,
            self.digest,
            self.document.next_key_id.clone(),
        )
    }
}

impl TrustedKeys {
    pub fn canonical_digest(&self) -> Result<Digest, HookError> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(LEGACY_SNAPSHOT_DIGEST_DOMAIN);
        hasher.update(
            &u32::try_from(self.entries.len())
                .map_err(|_| HookError::Exhausted)?
                .to_be_bytes(),
        );
        for ((tenant, key_id), public_key) in &self.entries {
            hash_length_prefixed(&mut hasher, tenant.as_bytes())?;
            hash_length_prefixed(&mut hasher, key_id.as_bytes())?;
            hasher.update(public_key);
        }
        Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
    }

    pub fn operator_roots(&self) -> impl ExactSizeIterator<Item = (&str, &str, &[u8; 32])> {
        self.entries
            .iter()
            .map(|((tenant, key_id), public_key)| (tenant.as_str(), key_id.as_str(), public_key))
    }

    pub fn contains_key(&self, tenant: &str, key_id: &str) -> bool {
        valid_tenant(tenant)
            && valid_key_id(key_id)
            && self
                .entries
                .contains_key(&(tenant.to_owned(), key_id.to_owned()))
    }

    pub fn public_key_digest(&self, tenant: &str, key_id: &str) -> Result<[u8; 32], HookError> {
        if !valid_tenant(tenant) || !valid_key_id(key_id) {
            return Err(HookError::Invalid);
        }
        let key = self
            .entries
            .get(&(tenant.to_owned(), key_id.to_owned()))
            .ok_or(HookError::Signature)?;
        Ok(public_key_digest(tenant, key_id, key))
    }

    pub fn verify_trust_transition(
        &self,
        document_bytes: &[u8],
        previous_signature: &[u8],
        next_signature: &[u8],
        expected_tenant: &str,
        expected_head: &TrustHead,
        expected_catalog_digest: [u8; 32],
    ) -> Result<VerifiedTrustTransition, HookError> {
        if document_bytes.is_empty()
            || document_bytes.len() > MAX_TRUST_TRANSITION_BYTES
            || previous_signature.len() != 64
            || next_signature.len() != 64
            || !valid_tenant(expected_tenant)
            || !expected_head.well_formed_for(expected_tenant, self)
            || expected_catalog_digest == [0; 32]
        {
            return Err(HookError::Invalid);
        }
        let document: TrustTransitionDocument =
            serde_json::from_slice(document_bytes).map_err(|_| HookError::Invalid)?;
        let expected_generation = expected_head
            .generation
            .checked_add(1)
            .ok_or(HookError::Invalid)?;
        if document.format != "cognivium.hook-trust-transition.v1"
            || document.tenant != expected_tenant
            || document.generation != expected_generation
            || document.expected_previous_generation != expected_head.generation
            || document.expected_previous_digest != expected_head.transition_digest
            || document.previous_key_id != expected_head.active_key_id
            || document.previous_key_id == document.next_key_id
            || !valid_key_id(&document.previous_key_id)
            || !valid_key_id(&document.next_key_id)
            || document.catalog_digest != expected_catalog_digest
        {
            return Err(HookError::Invalid);
        }
        let previous_key = self
            .entries
            .get(&(expected_tenant.to_owned(), document.previous_key_id.clone()))
            .ok_or(HookError::Signature)?;
        let next_key = self
            .entries
            .get(&(expected_tenant.to_owned(), document.next_key_id.clone()))
            .ok_or(HookError::Signature)?;
        if previous_key == next_key
            || document.next_public_key_digest
                != public_key_digest(expected_tenant, &document.next_key_id, next_key)
        {
            return Err(HookError::Invalid);
        }
        let mut signed = Vec::new();
        signed
            .try_reserve_exact(TRANSITION_SIGNING_DOMAIN.len() + document_bytes.len())
            .map_err(|_| HookError::Exhausted)?;
        signed.extend_from_slice(TRANSITION_SIGNING_DOMAIN);
        signed.extend_from_slice(document_bytes);
        signature::UnparsedPublicKey::new(&signature::ED25519, previous_key)
            .verify(&signed, previous_signature)
            .map_err(|_| HookError::Signature)?;
        signature::UnparsedPublicKey::new(&signature::ED25519, next_key)
            .verify(&signed, next_signature)
            .map_err(|_| HookError::Signature)?;
        let digest = sha256(&[
            TRANSITION_DIGEST_DOMAIN,
            document_bytes,
            previous_signature,
            next_signature,
        ]);
        Ok(VerifiedTrustTransition { document, digest })
    }
}

pub fn hook_catalog_digest(
    tenant: &str,
    stamps: [Option<RuleStamp>; HOOK_TRUST_STAGES.len()],
) -> Result<[u8; 32], HookError> {
    if !valid_tenant(tenant) || stamps.iter().flatten().any(|stamp| stamp.generation == 0) {
        return Err(HookError::Invalid);
    }
    let mut encoded = Vec::new();
    encoded
        .try_reserve_exact(
            CATALOG_DIGEST_DOMAIN.len() + tenant.len() + HOOK_TRUST_STAGES.len() * (1 + 1 + 8 + 32),
        )
        .map_err(|_| HookError::Exhausted)?;
    encoded.extend_from_slice(CATALOG_DIGEST_DOMAIN);
    push_length_prefixed(&mut encoded, tenant.as_bytes())?;
    for (ordinal, stamp) in stamps.into_iter().enumerate() {
        encoded.push(u8::try_from(ordinal).map_err(|_| HookError::Invalid)?);
        match stamp {
            Some(stamp) => {
                encoded.push(1);
                encoded.extend_from_slice(&stamp.generation.to_be_bytes());
                encoded.extend_from_slice(&stamp.digest);
            }
            None => {
                encoded.push(0);
                encoded.extend_from_slice(&0_u64.to_be_bytes());
                encoded.extend_from_slice(&[0; 32]);
            }
        }
    }
    Ok(sha256(&[&encoded]))
}

fn public_key_digest(tenant: &str, key_id: &str, public_key: &[u8; 32]) -> [u8; 32] {
    let mut encoded = Vec::with_capacity(
        PUBLIC_KEY_DIGEST_DOMAIN.len() + tenant.len() + key_id.len() + public_key.len() + 4,
    );
    encoded.extend_from_slice(PUBLIC_KEY_DIGEST_DOMAIN);
    // Length conversion cannot fail because tenant/key IDs have much smaller public caps.
    encoded.extend_from_slice(&(tenant.len() as u16).to_be_bytes());
    encoded.extend_from_slice(tenant.as_bytes());
    encoded.extend_from_slice(&(key_id.len() as u16).to_be_bytes());
    encoded.extend_from_slice(key_id.as_bytes());
    encoded.extend_from_slice(public_key);
    sha256(&[&encoded])
}

fn push_length_prefixed(target: &mut Vec<u8>, value: &[u8]) -> Result<(), HookError> {
    let length = u16::try_from(value.len()).map_err(|_| HookError::Invalid)?;
    target.extend_from_slice(&length.to_be_bytes());
    target.extend_from_slice(value);
    Ok(())
}

fn hash_length_prefixed(hasher: &mut blake3::Hasher, value: &[u8]) -> Result<(), HookError> {
    let length = u16::try_from(value.len()).map_err(|_| HookError::Invalid)?;
    hasher.update(&length.to_be_bytes());
    hasher.update(value);
    Ok(())
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut context = digest::Context::new(&digest::SHA256);
    for part in parts {
        context.update(part);
    }
    let mut value = [0; 32];
    value.copy_from_slice(context.finish().as_ref());
    value
}

#[cfg(test)]
mod tests;
