#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

macro_rules! string_id {
    ($name:ident) => {
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            pub fn parse(value: impl Into<String>) -> cognivium_common::Result<Self> {
                let value = value.into();
                if value.trim().is_empty() || value.len() > 4096 {
                    return Err(cognivium_common::StableError::new(
                        "INVALID_ID",
                        concat!(stringify!($name), " must contain 1..4096 bytes"),
                    ));
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Heap payload owned by this identifier. Collection and allocator
            /// overhead is charged by the owning runtime.
            pub fn allocation_bytes(&self) -> usize {
                self.0.capacity()
            }
        }
    };
}

string_id!(TenantId);
string_id!(ResourceId);
string_id!(IndexId);
string_id!(ProviderId);

impl ResourceId {
    /// Returns the existing owned string without allocating another copy.
    pub fn into_string(self) -> String {
        self.0
    }
}

impl IndexId {
    /// Returns the existing owned string without allocating another copy.
    pub fn into_string(self) -> String {
        self.0
    }
}

#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash, Default,
)]
pub struct CommitSeq(pub u64);

#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash, Default,
)]
pub struct Generation(pub u64);

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Domain {
    Resource,
    Memory,
    Node,
    Edge,
    Claim,
    Chunk,
    Artifact,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct IdSet {
    ids: BTreeSet<ResourceId>,
}

impl IdSet {
    pub fn insert(&mut self, id: ResourceId) {
        self.ids.insert(id);
    }

    pub fn contains(&self, id: &ResourceId) -> bool {
        self.ids.contains(id)
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &ResourceId> {
        self.ids.iter()
    }

    pub fn intersection(&self, other: &Self) -> Self {
        Self {
            ids: self.ids.intersection(&other.ids).cloned().collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ScoredId {
    pub id: ResourceId,
    pub score: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct FilterProvenance {
    pub filters: Vec<String>,
    pub policy_generation: Generation,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CandidateSet {
    pub domain: Domain,
    pub snapshot: CommitSeq,
    pub ids: IdSet,
    pub scores: Vec<ScoredId>,
    pub filter_provenance: FilterProvenance,
    pub authoritative_acl_checked: bool,
}

impl CandidateSet {
    pub fn validate(&self) -> cognivium_common::Result<()> {
        if self
            .scores
            .iter()
            .any(|item| !item.score.is_finite() || !self.ids.contains(&item.id))
        {
            return Err(cognivium_common::StableError::new(
                "INVALID_CANDIDATE_SET",
                "scores must be finite and aligned with IDs",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::ResourceId;

    #[test]
    fn resource_id_into_string_retains_validated_bytes_pointer_and_spare_capacity() {
        let mut text = String::with_capacity(4096);
        text.push_str("资源/界");
        let pointer = text.as_ptr();
        let capacity = text.capacity();
        let id = ResourceId::parse(text).unwrap();
        assert_eq!(id.allocation_bytes(), capacity);
        let owned = id.into_string();
        assert_eq!(owned, "资源/界");
        assert_eq!(owned.as_ptr(), pointer);
        assert_eq!(owned.capacity(), capacity);
    }
}
