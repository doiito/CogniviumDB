//! Snapshot-safe logical-identity ordering index.
#![forbid(unsafe_code)]

use std::sync::{RwLock, RwLockReadGuard};

use cognivium_common::{MemoryUsage, Result, SharedMemoryBudget, StableError};
use cognivium_persistent_map::PersistentMap;
use cognivium_types::{CommitSeq, ResourceId, TenantId};

mod provider;
pub use provider::{
    BUILTIN_ORDERED_IDENTITY_PROVIDER, OrderedIdentityProvider, OrderedIdentityProviderKey,
    OrderedIdentityProviderRegistry, PersistentAvlOrderedIdentityProvider,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OrderedIdentityDomain {
    Claim,
    Resource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedIdentity {
    pub domain: OrderedIdentityDomain,
    pub tenant: TenantId,
    pub id: ResourceId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderedIdentityVisitReceipt {
    pub visited: usize,
    pub exhausted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedIdentityIndexSnapshot {
    pub provider: OrderedIdentityProviderKey,
    pub watermark: CommitSeq,
    pub entries: usize,
    pub memory: MemoryUsage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedRelationshipTarget {
    pub tenant: TenantId,
    pub link: String,
    pub id: ResourceId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedRelationshipTargetIndexSnapshot {
    pub provider: OrderedIdentityProviderKey,
    pub watermark: CommitSeq,
    pub entries: usize,
    /// Total memory shared by identity and relationship-target roots.
    pub memory: MemoryUsage,
}

/// Algorithm-neutral mutable directory contract used by the Engine. Providers
/// own their layout and may be resident, paged, or hybrid as long as snapshots
/// preserve the same logical ordering and contiguous-watermark semantics.
pub trait OrderedIdentityDirectory: std::fmt::Debug + Send + Sync {
    fn apply_commit_fallible(
        &self,
        commit: CommitSeq,
        identities: &mut dyn Iterator<Item = Result<OrderedIdentity>>,
    ) -> Result<OrderedIdentityIndexSnapshot>;

    fn capture(&self, expected: CommitSeq) -> Result<Box<dyn OrderedIdentityReadSnapshot>>;

    fn snapshot(&self) -> Result<OrderedIdentityIndexSnapshot>;

    /// Rebuilds the optional relationship-target root at an already recovered
    /// authority watermark. Implementations publish only after the entire
    /// iterator has been validated and admitted.
    fn rebuild_relationship_targets_fallible(
        &self,
        _watermark: CommitSeq,
        _targets: &mut dyn Iterator<Item = Result<OrderedRelationshipTarget>>,
    ) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        Err(relationship_unsupported())
    }

    /// Adds the relationship targets introduced by one contiguous commit.
    fn apply_relationship_targets_fallible(
        &self,
        _commit: CommitSeq,
        _targets: &mut dyn Iterator<Item = Result<OrderedRelationshipTarget>>,
    ) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        Err(relationship_unsupported())
    }

    fn capture_relationship_targets(
        &self,
        _expected: CommitSeq,
    ) -> Result<Box<dyn OrderedRelationshipTargetReadSnapshot>> {
        Err(relationship_unsupported())
    }

    fn relationship_snapshot(&self) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        Err(relationship_unsupported())
    }
}

pub trait OrderedIdentityReadSnapshot: std::fmt::Debug + Send + Sync {
    fn watermark(&self) -> CommitSeq;

    fn visit_after(
        &self,
        domain: OrderedIdentityDomain,
        tenant: &TenantId,
        exclusive: Option<&str>,
        maximum: usize,
        visitor: &mut dyn FnMut(&str) -> bool,
    ) -> Result<OrderedIdentityVisitReceipt>;
}

pub trait OrderedRelationshipTargetReadSnapshot: std::fmt::Debug + Send + Sync {
    fn watermark(&self) -> CommitSeq;

    fn visit_targets_after(
        &self,
        tenant: &TenantId,
        link: &str,
        exclusive: Option<&str>,
        maximum: usize,
        visitor: &mut dyn FnMut(&str) -> bool,
    ) -> Result<OrderedIdentityVisitReceipt>;
}

#[derive(Debug)]
pub struct OrderedIdentityIndex {
    state: RwLock<State>,
    memory: SharedMemoryBudget,
    provider: OrderedIdentityProviderKey,
}

#[derive(Debug)]
struct State {
    entries: PersistentMap<IdentityKey, ()>,
    watermark: CommitSeq,
    relationship_targets: PersistentMap<RelationshipTargetKey, ()>,
    relationship_watermark: CommitSeq,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct IdentityKey {
    domain: OrderedIdentityDomain,
    tenant: String,
    id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RelationshipTargetKey {
    tenant: String,
    link: String,
    id: String,
}

#[derive(Debug, Clone)]
pub struct OrderedIdentitySnapshot {
    entries: PersistentMap<IdentityKey, ()>,
    watermark: CommitSeq,
}

#[derive(Debug, Clone)]
pub struct OrderedRelationshipTargetSnapshot {
    entries: PersistentMap<RelationshipTargetKey, ()>,
    watermark: CommitSeq,
}

impl OrderedIdentityIndex {
    pub fn empty(memory: SharedMemoryBudget) -> Self {
        Self::empty_for_provider(memory, OrderedIdentityProviderKey::builtin())
    }

    pub(crate) fn empty_for_provider(
        memory: SharedMemoryBudget,
        provider: OrderedIdentityProviderKey,
    ) -> Self {
        Self {
            state: RwLock::new(State {
                entries: PersistentMap::new(memory.clone()),
                watermark: CommitSeq(0),
                relationship_targets: PersistentMap::new(memory.clone()),
                relationship_watermark: CommitSeq(0),
            }),
            memory,
            provider,
        }
    }

    pub fn rebuild(
        memory: SharedMemoryBudget,
        watermark: CommitSeq,
        identities: impl IntoIterator<Item = OrderedIdentity>,
    ) -> Result<Self> {
        Self::rebuild_fallible(memory, watermark, identities.into_iter().map(Ok))
    }

    pub fn rebuild_fallible(
        memory: SharedMemoryBudget,
        watermark: CommitSeq,
        identities: impl IntoIterator<Item = Result<OrderedIdentity>>,
    ) -> Result<Self> {
        Self::rebuild_for_provider(
            memory,
            OrderedIdentityProviderKey::builtin(),
            watermark,
            identities,
        )
    }

    pub(crate) fn rebuild_for_provider(
        memory: SharedMemoryBudget,
        provider: OrderedIdentityProviderKey,
        watermark: CommitSeq,
        identities: impl IntoIterator<Item = Result<OrderedIdentity>>,
    ) -> Result<Self> {
        let mut entries = PersistentMap::new(memory.clone());
        for identity in identities {
            insert_if_absent(&mut entries, IdentityKey::from(identity?))?;
        }
        Ok(Self {
            state: RwLock::new(State {
                entries,
                watermark,
                relationship_targets: PersistentMap::new(memory.clone()),
                relationship_watermark: CommitSeq(0),
            }),
            memory,
            provider,
        })
    }

    /// Atomically adds every identity from one contiguous commit and advances
    /// the watermark. Identities are deliberately never removed.
    pub fn apply_commit(
        &self,
        commit: CommitSeq,
        identities: impl IntoIterator<Item = OrderedIdentity>,
    ) -> Result<OrderedIdentityIndexSnapshot> {
        self.apply_commit_fallible(commit, identities.into_iter().map(Ok))
    }

    pub fn apply_commit_fallible(
        &self,
        commit: CommitSeq,
        identities: impl IntoIterator<Item = Result<OrderedIdentity>>,
    ) -> Result<OrderedIdentityIndexSnapshot> {
        let mut state = self.state.write().map_err(lock_error)?;
        if commit == state.watermark {
            for identity in identities {
                let identity = IdentityKey::from(identity?);
                if state.entries.get(&identity).is_none() {
                    return Err(contract(
                        "same-watermark ordered identity replay contains an unknown identity",
                    ));
                }
            }
            return Ok(snapshot_of(&state, self.memory.usage(), &self.provider));
        }
        let expected = state
            .watermark
            .0
            .checked_add(1)
            .ok_or_else(|| contract("ordered identity watermark overflowed"))?;
        if commit.0 != expected {
            return Err(StableError {
                code: "ORDERED_IDENTITY_STALE".into(),
                message: "ordered identity index cannot advance across a commit gap".into(),
                retryable: true,
            });
        }
        let mut next = state.entries.clone();
        for identity in identities {
            insert_if_absent(&mut next, IdentityKey::from(identity?))?;
        }
        state.entries = next;
        state.watermark = commit;
        Ok(snapshot_of(&state, self.memory.usage(), &self.provider))
    }

    pub fn capture(&self, expected: CommitSeq) -> Result<OrderedIdentitySnapshot> {
        let state = self.read()?;
        if state.watermark != expected {
            return Err(StableError {
                code: "ORDERED_IDENTITY_STALE".into(),
                message: "ordered identity index is not at the requested commit".into(),
                retryable: true,
            });
        }
        Ok(OrderedIdentitySnapshot {
            entries: state.entries.clone(),
            watermark: state.watermark,
        })
    }

    pub fn snapshot(&self) -> Result<OrderedIdentityIndexSnapshot> {
        let state = self.read()?;
        Ok(snapshot_of(&state, self.memory.usage(), &self.provider))
    }

    pub fn rebuild_relationship_targets_fallible(
        &self,
        watermark: CommitSeq,
        targets: impl IntoIterator<Item = Result<OrderedRelationshipTarget>>,
    ) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        let mut state = self.state.write().map_err(lock_error)?;
        if state.relationship_watermark != CommitSeq(0) || !state.relationship_targets.is_empty() {
            return Err(relationship_contract(
                "relationship target root was already initialized",
            ));
        }
        let mut next = PersistentMap::new(self.memory.clone());
        for target in targets {
            insert_relationship_target_if_absent(&mut next, target?.into())?;
        }
        state.relationship_targets = next;
        state.relationship_watermark = watermark;
        Ok(relationship_snapshot_of(
            &state,
            self.memory.usage(),
            &self.provider,
        ))
    }

    pub fn apply_relationship_targets_fallible(
        &self,
        commit: CommitSeq,
        targets: impl IntoIterator<Item = Result<OrderedRelationshipTarget>>,
    ) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        let mut state = self.state.write().map_err(lock_error)?;
        if commit == state.relationship_watermark {
            for target in targets {
                let target = RelationshipTargetKey::from(target?);
                if state.relationship_targets.get(&target).is_none() {
                    return Err(relationship_contract(
                        "same-watermark relationship replay contains an unknown target",
                    ));
                }
            }
            return Ok(relationship_snapshot_of(
                &state,
                self.memory.usage(),
                &self.provider,
            ));
        }
        let expected = state
            .relationship_watermark
            .0
            .checked_add(1)
            .ok_or_else(|| relationship_contract("relationship target watermark overflowed"))?;
        if commit.0 != expected {
            return Err(StableError {
                code: "ORDERED_RELATIONSHIP_TARGET_STALE".into(),
                message: "relationship target index cannot advance across a commit gap".into(),
                retryable: true,
            });
        }
        let mut next = state.relationship_targets.clone();
        for target in targets {
            insert_relationship_target_if_absent(&mut next, target?.into())?;
        }
        state.relationship_targets = next;
        state.relationship_watermark = commit;
        Ok(relationship_snapshot_of(
            &state,
            self.memory.usage(),
            &self.provider,
        ))
    }

    pub fn capture_relationship_targets(
        &self,
        expected: CommitSeq,
    ) -> Result<OrderedRelationshipTargetSnapshot> {
        let state = self.read()?;
        if state.relationship_watermark != expected {
            return Err(StableError {
                code: "ORDERED_RELATIONSHIP_TARGET_STALE".into(),
                message: "relationship target index is not at the requested commit".into(),
                retryable: true,
            });
        }
        Ok(OrderedRelationshipTargetSnapshot {
            entries: state.relationship_targets.clone(),
            watermark: state.relationship_watermark,
        })
    }

    pub fn relationship_snapshot(&self) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        let state = self.read()?;
        Ok(relationship_snapshot_of(
            &state,
            self.memory.usage(),
            &self.provider,
        ))
    }

    fn read(&self) -> Result<RwLockReadGuard<'_, State>> {
        self.state.read().map_err(lock_error)
    }
}

impl OrderedRelationshipTargetSnapshot {
    pub const fn watermark(&self) -> CommitSeq {
        self.watermark
    }

    pub fn visit_targets_after(
        &self,
        tenant: &TenantId,
        link: &str,
        exclusive: Option<&str>,
        maximum: usize,
        visitor: &mut dyn FnMut(&str) -> bool,
    ) -> Result<OrderedIdentityVisitReceipt> {
        if maximum == 0 {
            return Ok(OrderedIdentityVisitReceipt {
                visited: 0,
                exhausted: false,
            });
        }
        let start = RelationshipTargetKey {
            tenant: tenant.as_str().to_owned(),
            link: link.to_owned(),
            id: exclusive.unwrap_or_default().to_owned(),
        };
        let cursor = self.entries.lower_bound_cursor(&start);
        let mut visited = 0usize;
        for entry in cursor {
            let key = &entry.key;
            if key.tenant != tenant.as_str() || key.link != link {
                return Ok(OrderedIdentityVisitReceipt {
                    visited,
                    exhausted: true,
                });
            }
            if exclusive.is_some_and(|exclusive| key.id.as_str() <= exclusive) {
                continue;
            }
            if visited == maximum {
                return Ok(OrderedIdentityVisitReceipt {
                    visited,
                    exhausted: false,
                });
            }
            visited = visited
                .checked_add(1)
                .ok_or_else(|| relationship_contract("relationship target visit overflowed"))?;
            if !visitor(&key.id) {
                return Ok(OrderedIdentityVisitReceipt {
                    visited,
                    exhausted: false,
                });
            }
        }
        Ok(OrderedIdentityVisitReceipt {
            visited,
            exhausted: true,
        })
    }
}

impl OrderedIdentitySnapshot {
    pub const fn watermark(&self) -> CommitSeq {
        self.watermark
    }

    /// Visits at most `maximum` identities strictly after `exclusive`.
    /// Returning false from the visitor stops before the directory is exhausted.
    pub fn visit_after(
        &self,
        domain: OrderedIdentityDomain,
        tenant: &TenantId,
        exclusive: Option<&str>,
        maximum: usize,
        visitor: &mut dyn FnMut(&str) -> bool,
    ) -> Result<OrderedIdentityVisitReceipt> {
        if maximum == 0 {
            return Ok(OrderedIdentityVisitReceipt {
                visited: 0,
                exhausted: false,
            });
        }
        let start = IdentityKey {
            domain,
            tenant: tenant.as_str().to_owned(),
            id: exclusive.unwrap_or_default().to_owned(),
        };
        let cursor = self.entries.lower_bound_cursor(&start);
        let mut visited = 0usize;
        for entry in cursor {
            let key = &entry.key;
            if key.domain != domain || key.tenant != tenant.as_str() {
                return Ok(OrderedIdentityVisitReceipt {
                    visited,
                    exhausted: true,
                });
            }
            if exclusive.is_some_and(|exclusive| key.id.as_str() <= exclusive) {
                continue;
            }
            if visited == maximum {
                return Ok(OrderedIdentityVisitReceipt {
                    visited,
                    exhausted: false,
                });
            }
            visited = visited
                .checked_add(1)
                .ok_or_else(|| contract("ordered identity visit counter overflowed"))?;
            if !visitor(&key.id) {
                return Ok(OrderedIdentityVisitReceipt {
                    visited,
                    exhausted: false,
                });
            }
        }
        Ok(OrderedIdentityVisitReceipt {
            visited,
            exhausted: true,
        })
    }
}

impl OrderedIdentityDirectory for OrderedIdentityIndex {
    fn apply_commit_fallible(
        &self,
        commit: CommitSeq,
        identities: &mut dyn Iterator<Item = Result<OrderedIdentity>>,
    ) -> Result<OrderedIdentityIndexSnapshot> {
        OrderedIdentityIndex::apply_commit_fallible(self, commit, identities)
    }

    fn capture(&self, expected: CommitSeq) -> Result<Box<dyn OrderedIdentityReadSnapshot>> {
        Ok(Box::new(OrderedIdentityIndex::capture(self, expected)?))
    }

    fn snapshot(&self) -> Result<OrderedIdentityIndexSnapshot> {
        OrderedIdentityIndex::snapshot(self)
    }

    fn rebuild_relationship_targets_fallible(
        &self,
        watermark: CommitSeq,
        targets: &mut dyn Iterator<Item = Result<OrderedRelationshipTarget>>,
    ) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        OrderedIdentityIndex::rebuild_relationship_targets_fallible(self, watermark, targets)
    }

    fn apply_relationship_targets_fallible(
        &self,
        commit: CommitSeq,
        targets: &mut dyn Iterator<Item = Result<OrderedRelationshipTarget>>,
    ) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        OrderedIdentityIndex::apply_relationship_targets_fallible(self, commit, targets)
    }

    fn capture_relationship_targets(
        &self,
        expected: CommitSeq,
    ) -> Result<Box<dyn OrderedRelationshipTargetReadSnapshot>> {
        Ok(Box::new(
            OrderedIdentityIndex::capture_relationship_targets(self, expected)?,
        ))
    }

    fn relationship_snapshot(&self) -> Result<OrderedRelationshipTargetIndexSnapshot> {
        OrderedIdentityIndex::relationship_snapshot(self)
    }
}

impl OrderedIdentityReadSnapshot for OrderedIdentitySnapshot {
    fn watermark(&self) -> CommitSeq {
        OrderedIdentitySnapshot::watermark(self)
    }

    fn visit_after(
        &self,
        domain: OrderedIdentityDomain,
        tenant: &TenantId,
        exclusive: Option<&str>,
        maximum: usize,
        visitor: &mut dyn FnMut(&str) -> bool,
    ) -> Result<OrderedIdentityVisitReceipt> {
        OrderedIdentitySnapshot::visit_after(self, domain, tenant, exclusive, maximum, visitor)
    }
}

impl OrderedRelationshipTargetReadSnapshot for OrderedRelationshipTargetSnapshot {
    fn watermark(&self) -> CommitSeq {
        OrderedRelationshipTargetSnapshot::watermark(self)
    }

    fn visit_targets_after(
        &self,
        tenant: &TenantId,
        link: &str,
        exclusive: Option<&str>,
        maximum: usize,
        visitor: &mut dyn FnMut(&str) -> bool,
    ) -> Result<OrderedIdentityVisitReceipt> {
        OrderedRelationshipTargetSnapshot::visit_targets_after(
            self, tenant, link, exclusive, maximum, visitor,
        )
    }
}

impl From<OrderedIdentity> for IdentityKey {
    fn from(value: OrderedIdentity) -> Self {
        Self {
            domain: value.domain,
            tenant: value.tenant.as_str().to_owned(),
            id: value.id.as_str().to_owned(),
        }
    }
}

impl From<OrderedRelationshipTarget> for RelationshipTargetKey {
    fn from(value: OrderedRelationshipTarget) -> Self {
        Self {
            tenant: value.tenant.as_str().to_owned(),
            link: value.link,
            id: value.id.as_str().to_owned(),
        }
    }
}

fn insert_if_absent(entries: &mut PersistentMap<IdentityKey, ()>, key: IdentityKey) -> Result<()> {
    if entries.get(&key).is_some() {
        return Ok(());
    }
    let heap_bytes = key
        .tenant
        .capacity()
        .checked_add(key.id.capacity())
        .ok_or_else(|| contract("ordered identity allocation size overflowed"))?;
    entries.try_insert_with(key, heap_bytes, || ())
}

fn insert_relationship_target_if_absent(
    entries: &mut PersistentMap<RelationshipTargetKey, ()>,
    key: RelationshipTargetKey,
) -> Result<()> {
    if entries.get(&key).is_some() {
        return Ok(());
    }
    let heap_bytes = key
        .tenant
        .capacity()
        .checked_add(key.link.capacity())
        .and_then(|bytes| bytes.checked_add(key.id.capacity()))
        .ok_or_else(|| relationship_contract("relationship target allocation size overflowed"))?;
    entries.try_insert_with(key, heap_bytes, || ())
}

fn snapshot_of(
    state: &State,
    memory: MemoryUsage,
    provider: &OrderedIdentityProviderKey,
) -> OrderedIdentityIndexSnapshot {
    OrderedIdentityIndexSnapshot {
        provider: provider.clone(),
        watermark: state.watermark,
        entries: state.entries.len(),
        memory,
    }
}

fn relationship_snapshot_of(
    state: &State,
    memory: MemoryUsage,
    provider: &OrderedIdentityProviderKey,
) -> OrderedRelationshipTargetIndexSnapshot {
    OrderedRelationshipTargetIndexSnapshot {
        provider: provider.clone(),
        watermark: state.relationship_watermark,
        entries: state.relationship_targets.len(),
        memory,
    }
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> StableError {
    StableError::new(
        "ORDERED_IDENTITY_LOCK_POISONED",
        "ordered identity index lock poisoned",
    )
}

fn contract(message: &'static str) -> StableError {
    StableError::new("ORDERED_IDENTITY_CONTRACT", message)
}

fn relationship_contract(message: &'static str) -> StableError {
    StableError::new("ORDERED_RELATIONSHIP_TARGET_CONTRACT", message)
}

fn relationship_unsupported() -> StableError {
    StableError::new(
        "ORDERED_RELATIONSHIP_TARGET_UNSUPPORTED",
        "ordered identity provider does not expose relationship target snapshots",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(domain: OrderedIdentityDomain, tenant: &str, id: &str) -> OrderedIdentity {
        OrderedIdentity {
            domain,
            tenant: TenantId::parse(tenant).unwrap(),
            id: ResourceId::parse(id).unwrap(),
        }
    }

    fn target(tenant: &str, link: &str, id: &str) -> OrderedRelationshipTarget {
        OrderedRelationshipTarget {
            tenant: TenantId::parse(tenant).unwrap(),
            link: link.to_owned(),
            id: ResourceId::parse(id).unwrap(),
        }
    }

    fn collect(
        snapshot: &OrderedIdentitySnapshot,
        domain: OrderedIdentityDomain,
        tenant: &str,
        after: Option<&str>,
        maximum: usize,
    ) -> (Vec<String>, OrderedIdentityVisitReceipt) {
        let mut ids = Vec::new();
        let receipt = snapshot
            .visit_after(
                domain,
                &TenantId::parse(tenant).unwrap(),
                after,
                maximum,
                &mut |id| {
                    ids.push(id.to_owned());
                    true
                },
            )
            .unwrap();
        (ids, receipt)
    }

    fn collect_targets(
        snapshot: &OrderedRelationshipTargetSnapshot,
        tenant: &str,
        link: &str,
        after: Option<&str>,
        maximum: usize,
    ) -> (Vec<String>, OrderedIdentityVisitReceipt) {
        let mut ids = Vec::new();
        let receipt = snapshot
            .visit_targets_after(
                &TenantId::parse(tenant).unwrap(),
                link,
                after,
                maximum,
                &mut |id| {
                    ids.push(id.to_owned());
                    true
                },
            )
            .unwrap();
        (ids, receipt)
    }

    #[test]
    fn relationship_prefixes_isolate_tenant_link_order_and_cursor() {
        let index = OrderedIdentityIndex::empty(SharedMemoryBudget::new(1024 * 1024));
        index
            .rebuild_relationship_targets_fallible(
                CommitSeq(7),
                [
                    Ok(target("b", "link", "a")),
                    Ok(target("a", "other", "z")),
                    Ok(target("a", "link", "c")),
                    Ok(target("a", "link", "a")),
                    Ok(target("a", "link", "b")),
                    Ok(target("a", "link", "b")),
                ],
            )
            .unwrap();
        let snapshot = index.capture_relationship_targets(CommitSeq(7)).unwrap();
        let (first, receipt) = collect_targets(&snapshot, "a", "link", None, 2);
        assert_eq!(first, ["a", "b"]);
        assert_eq!(receipt.visited, 2);
        assert!(!receipt.exhausted);
        let (second, receipt) = collect_targets(&snapshot, "a", "link", Some("b"), 2);
        assert_eq!(second, ["c"]);
        assert!(receipt.exhausted);
        assert_eq!(collect_targets(&snapshot, "a", "other", None, 2).0, ["z"]);
        assert!(
            collect_targets(&snapshot, "a", "link", None, 0)
                .0
                .is_empty()
        );
        assert_eq!(index.relationship_snapshot().unwrap().entries, 5);
    }

    #[test]
    fn relationship_commit_is_atomic_and_old_root_remains_fixed() {
        let index = OrderedIdentityIndex::empty(SharedMemoryBudget::new(1024 * 1024));
        index
            .rebuild_relationship_targets_fallible(
                CommitSeq(1),
                [Ok(target("tenant", "link", "a"))],
            )
            .unwrap();
        let old = index.capture_relationship_targets(CommitSeq(1)).unwrap();
        index
            .apply_relationship_targets_fallible(
                CommitSeq(2),
                [
                    Ok(target("tenant", "link", "b")),
                    Ok(target("tenant", "link", "b")),
                ],
            )
            .unwrap();
        assert_eq!(collect_targets(&old, "tenant", "link", None, 10).0, ["a"]);
        let current = index.capture_relationship_targets(CommitSeq(2)).unwrap();
        assert_eq!(
            collect_targets(&current, "tenant", "link", None, 10).0,
            ["a", "b"]
        );
        index
            .apply_relationship_targets_fallible(CommitSeq(2), [Ok(target("tenant", "link", "b"))])
            .unwrap();
        let error = index
            .apply_relationship_targets_fallible(CommitSeq(4), std::iter::empty())
            .unwrap_err();
        assert_eq!(error.code, "ORDERED_RELATIONSHIP_TARGET_STALE");
        assert_eq!(
            index.relationship_snapshot().unwrap().watermark,
            CommitSeq(2)
        );
    }

    #[test]
    fn relationship_rebuild_allocation_failure_does_not_publish() {
        let index = OrderedIdentityIndex::empty(SharedMemoryBudget::new(1));
        let error = index
            .rebuild_relationship_targets_fallible(
                CommitSeq(9),
                [Ok(target("tenant", "link", "resource"))],
            )
            .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        let snapshot = index.relationship_snapshot().unwrap();
        assert_eq!(snapshot.watermark, CommitSeq(0));
        assert_eq!(snapshot.entries, 0);
    }

    #[test]
    fn relationship_capacity_failure_preserves_available_identity_root() {
        let identity_row = identity(OrderedIdentityDomain::Resource, "tenant", "resource");
        let probe = OrderedIdentityIndex::rebuild(
            SharedMemoryBudget::new(1024 * 1024),
            CommitSeq(3),
            [identity_row.clone()],
        )
        .unwrap();
        let identity_bytes = probe.snapshot().unwrap().memory.used;
        assert!(identity_bytes > 0);

        let index = OrderedIdentityIndex::rebuild(
            SharedMemoryBudget::new(identity_bytes),
            CommitSeq(3),
            [identity_row],
        )
        .unwrap();
        let error = index
            .rebuild_relationship_targets_fallible(
                CommitSeq(3),
                [Ok(target("tenant", "canonical:resource", "resource"))],
            )
            .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(index.snapshot().unwrap().watermark, CommitSeq(3));
        assert_eq!(
            collect(
                &index.capture(CommitSeq(3)).unwrap(),
                OrderedIdentityDomain::Resource,
                "tenant",
                None,
                8,
            )
            .0,
            ["resource"]
        );
        assert_eq!(
            index.relationship_snapshot().unwrap().watermark,
            CommitSeq(0)
        );
    }

    #[test]
    fn domains_tenants_order_and_exclusive_cursor_are_isolated() {
        let index = OrderedIdentityIndex::rebuild(
            SharedMemoryBudget::new(1024 * 1024),
            CommitSeq(7),
            [
                identity(OrderedIdentityDomain::Resource, "b", "a"),
                identity(OrderedIdentityDomain::Claim, "a", "z"),
                identity(OrderedIdentityDomain::Resource, "a", "c"),
                identity(OrderedIdentityDomain::Resource, "a", "a"),
                identity(OrderedIdentityDomain::Resource, "a", "b"),
            ],
        )
        .unwrap();
        let snapshot = index.capture(CommitSeq(7)).unwrap();
        let (first, receipt) = collect(&snapshot, OrderedIdentityDomain::Resource, "a", None, 2);
        assert_eq!(first, ["a", "b"]);
        assert_eq!(receipt.visited, 2);
        assert!(!receipt.exhausted);
        let (second, receipt) = collect(
            &snapshot,
            OrderedIdentityDomain::Resource,
            "a",
            Some("b"),
            2,
        );
        assert_eq!(second, ["c"]);
        assert!(receipt.exhausted);
        assert_eq!(
            collect(&snapshot, OrderedIdentityDomain::Claim, "a", None, 2).0,
            ["z"]
        );
    }

    #[test]
    fn commit_is_atomic_and_old_root_excludes_later_identities() {
        let index = OrderedIdentityIndex::rebuild(
            SharedMemoryBudget::new(1024 * 1024),
            CommitSeq(1),
            [identity(OrderedIdentityDomain::Resource, "tenant", "a")],
        )
        .unwrap();
        let old = index.capture(CommitSeq(1)).unwrap();
        index
            .apply_commit(
                CommitSeq(2),
                [
                    identity(OrderedIdentityDomain::Resource, "tenant", "b"),
                    identity(OrderedIdentityDomain::Resource, "tenant", "b"),
                ],
            )
            .unwrap();
        assert_eq!(
            collect(&old, OrderedIdentityDomain::Resource, "tenant", None, 10).0,
            ["a"]
        );
        let current = index.capture(CommitSeq(2)).unwrap();
        assert_eq!(
            collect(
                &current,
                OrderedIdentityDomain::Resource,
                "tenant",
                None,
                10
            )
            .0,
            ["a", "b"]
        );
        assert_eq!(index.snapshot().unwrap().entries, 2);
    }

    #[test]
    fn memory_failure_and_watermark_gap_leave_the_published_root_unchanged() {
        let index = OrderedIdentityIndex::empty(SharedMemoryBudget::new(1));
        let error = index
            .apply_commit(
                CommitSeq(1),
                [identity(
                    OrderedIdentityDomain::Resource,
                    "tenant",
                    "resource",
                )],
            )
            .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(index.snapshot().unwrap().watermark, CommitSeq(0));
        assert_eq!(index.snapshot().unwrap().entries, 0);
        let error = index
            .apply_commit(CommitSeq(2), std::iter::empty())
            .unwrap_err();
        assert_eq!(error.code, "ORDERED_IDENTITY_STALE");
        assert!(error.retryable);
    }

    #[test]
    fn visitor_stop_is_not_reported_as_directory_exhaustion() {
        let index = OrderedIdentityIndex::rebuild(
            SharedMemoryBudget::new(1024 * 1024),
            CommitSeq(1),
            [
                identity(OrderedIdentityDomain::Claim, "tenant", "a"),
                identity(OrderedIdentityDomain::Claim, "tenant", "b"),
            ],
        )
        .unwrap();
        let snapshot = index.capture(CommitSeq(1)).unwrap();
        let mut visited = Vec::new();
        let receipt = snapshot
            .visit_after(
                OrderedIdentityDomain::Claim,
                &TenantId::parse("tenant").unwrap(),
                None,
                10,
                &mut |id| {
                    visited.push(id.to_owned());
                    false
                },
            )
            .unwrap();
        assert_eq!(visited, ["a"]);
        assert_eq!(receipt.visited, 1);
        assert!(!receipt.exhausted);
    }

    #[test]
    fn directory_and_snapshot_ports_are_object_safe() {
        let index = OrderedIdentityIndex::empty(SharedMemoryBudget::new(1024 * 1024));
        let directory: &dyn OrderedIdentityDirectory = &index;
        let mut identities =
            vec![Ok(identity(OrderedIdentityDomain::Resource, "tenant", "a"))].into_iter();
        directory
            .apply_commit_fallible(CommitSeq(1), &mut identities)
            .unwrap();
        let snapshot = directory.capture(CommitSeq(1)).unwrap();
        let mut ids = Vec::new();
        let receipt = snapshot
            .visit_after(
                OrderedIdentityDomain::Resource,
                &TenantId::parse("tenant").unwrap(),
                None,
                8,
                &mut |id| {
                    ids.push(id.to_owned());
                    true
                },
            )
            .unwrap();
        assert_eq!(snapshot.watermark(), CommitSeq(1));
        assert_eq!(ids, ["a"]);
        assert!(receipt.exhausted);
    }
}
