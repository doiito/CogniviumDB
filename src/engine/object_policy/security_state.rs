use super::*;

/// An immutable history receipt, never a deserializable request capability.
/// Only the current native/floor lease may establish its present authority.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ObjectSecurityState {
    generation: u64,
    digest: [u8; 32],
    labels_root: [u8; 32],
    commit_seq: u64,
}

impl std::fmt::Debug for ObjectSecurityState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectSecurityState")
            .field("generation", &self.generation)
            .field("commit_seq", &self.commit_seq)
            .finish_non_exhaustive()
    }
}

impl ObjectSecurityState {
    pub(in crate::engine) fn chain_state(
        self,
    ) -> cognivium_policy_floor::succession::SecurityChainState {
        cognivium_policy_floor::succession::SecurityChainState {
            generation: self.generation,
            digest: self.digest,
            labels_root: self.labels_root,
            commit_seq: self.commit_seq,
        }
    }
    pub(in crate::engine) fn predecessor(self) -> ObjectSecurityPredecessor {
        ObjectSecurityPredecessor {
            generation: self.generation,
            digest: self.digest,
            labels_root: self.labels_root,
            commit_seq: self.commit_seq,
        }
    }
    pub fn generation(self) -> u64 {
        self.generation
    }
    pub fn digest(self) -> [u8; 32] {
        self.digest
    }
    pub fn labels_root(self) -> [u8; 32] {
        self.labels_root
    }
    pub fn commit_seq(self) -> u64 {
        self.commit_seq
    }

    pub(in crate::engine) fn advance(
        previous: Option<Self>,
        tenant: &str,
        commit_seq: u64,
        policy_digest: [u8; 32],
        labels_root: [u8; 32],
        record_fingerprint: [u8; 32],
    ) -> Result<Self> {
        use cognivium_policy_floor::succession::{
            SecurityChainState, SecurityChainStep, SuccessionError, advance_security_chain,
        };
        let next = advance_security_chain(
            previous.map(|p| SecurityChainState {
                generation: p.generation,
                digest: p.digest,
                labels_root: p.labels_root,
                commit_seq: p.commit_seq,
            }),
            tenant,
            SecurityChainStep {
                commit_seq,
                policy_digest,
                labels_root,
                record_fingerprint,
            },
        )
        .map_err(|error| {
            corrupt_message(match error {
                SuccessionError::GenerationExhausted => "object-security generation exhausted",
                _ => "object-security predecessor or identity is invalid",
            })
        })?;
        Ok(Self {
            generation: next.generation,
            digest: next.digest,
            labels_root: next.labels_root,
            commit_seq: next.commit_seq,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_golden_domains_fields_and_overflow_are_explicit() {
        let mut initial = b"cognivium.object-security.empty.v1\0".to_vec();
        initial.extend_from_slice(&8_u64.to_le_bytes());
        initial.extend_from_slice(b"tenant-a");
        let mut input = b"cognivium.object-security.chain.v1\0".to_vec();
        input.extend_from_slice(&8_u64.to_le_bytes());
        input.extend_from_slice(b"tenant-a");
        input.extend_from_slice(blake3::hash(&initial).as_bytes());
        input.extend_from_slice(&1_u64.to_le_bytes());
        input.extend_from_slice(&3_u64.to_le_bytes());
        input.extend_from_slice(&[1; 32]);
        input.extend_from_slice(&[2; 32]);
        input.extend_from_slice(&[3; 32]);
        let first =
            ObjectSecurityState::advance(None, "tenant-a", 3, [1; 32], [2; 32], [3; 32]).unwrap();
        assert_eq!(first.digest(), *blake3::hash(&input).as_bytes());
        for (tenant, seq, policy, labels, fingerprint) in [
            ("tenant-b", 3, [1; 32], [2; 32], [3; 32]),
            ("tenant-a", 4, [1; 32], [2; 32], [3; 32]),
            ("tenant-a", 3, [9; 32], [2; 32], [3; 32]),
            ("tenant-a", 3, [1; 32], [9; 32], [3; 32]),
            ("tenant-a", 3, [1; 32], [2; 32], [9; 32]),
        ] {
            assert_ne!(
                ObjectSecurityState::advance(None, tenant, seq, policy, labels, fingerprint)
                    .unwrap()
                    .digest(),
                first.digest()
            );
        }
        let second =
            ObjectSecurityState::advance(Some(first), "tenant-a", 8, [1; 32], [2; 32], [4; 32])
                .unwrap();
        assert_eq!((second.generation(), second.commit_seq()), (2, 8));
        assert_ne!(first.digest(), second.digest());
        let exhausted = ObjectSecurityState {
            generation: u64::MAX,
            ..second
        };
        assert!(
            ObjectSecurityState::advance(Some(exhausted), "tenant-a", 9, [1; 32], [2; 32], [5; 32])
                .is_err()
        );
        assert!(
            ObjectSecurityState::advance(Some(second), "tenant-a", 8, [1; 32], [2; 32], [5; 32])
                .is_err()
        );
    }
}
