use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{
    ReplicationReceiverState, ReplicationSeed, ReplicationSourceState, invalid, update_digest,
    update_string, validate_digest,
};

pub const PROMOTION_FORMAT_VERSION: u16 = 1;

macro_rules! promotion_id {
    ($name:ident, $label:literal) => {
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn parse(value: impl Into<String>) -> Result<Self> {
                let value = value.into();
                if value.is_empty()
                    || value.len() > 128
                    || !value.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
                {
                    return Err(invalid(concat!($label, " is invalid")));
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

promotion_id!(PromotionAuthorityId, "promotion authority");
promotion_id!(PromotionDecisionId, "promotion decision");

/// Immutable identity of one promotion decision. The authority must fence the
/// old writer before returning an authorization for this exact digest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationPromotionChallenge {
    pub format_version: u16,
    pub source_generation_digest: Digest,
    pub receiver_state_digest: Digest,
    pub receiver: ReplicationReceiverState,
    pub next_seed: ReplicationSeed,
}

impl ReplicationPromotionChallenge {
    pub fn new(
        source_generation_digest: Digest,
        receiver: ReplicationReceiverState,
        next_seed: ReplicationSeed,
    ) -> Result<Self> {
        let value = Self {
            format_version: PROMOTION_FORMAT_VERSION,
            source_generation_digest,
            receiver_state_digest: receiver.canonical_digest(),
            receiver,
            next_seed,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        self.receiver.validate()?;
        self.next_seed.validate()?;
        validate_digest(&self.source_generation_digest, "promotion generation")?;
        validate_digest(&self.receiver_state_digest, "promotion receiver")?;
        if self.format_version != PROMOTION_FORMAT_VERSION
            || self.receiver_state_digest != self.receiver.canonical_digest()
            || self.next_seed.base_commit_seq != self.receiver.installed_head
            || self.next_seed.term != 1
            || self.next_seed.lineage_id == self.receiver.seed.lineage_id
        {
            return Err(invalid("replication promotion challenge is inconsistent"));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-promotion-challenge-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_digest(&mut hasher, &self.source_generation_digest);
        update_digest(&mut hasher, &self.receiver_state_digest);
        update_digest(&mut hasher, &self.receiver.canonical_digest());
        update_digest(&mut hasher, &self.next_seed.canonical_digest());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

/// Non-secret receipt returned by an externally trusted fencing provider.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationPromotionAuthorization {
    pub format_version: u16,
    pub challenge_digest: Digest,
    pub authority_id: PromotionAuthorityId,
    pub decision_id: PromotionDecisionId,
    pub fence_token: u64,
    pub authorized_at_millis: i64,
    pub expires_at_millis: i64,
    pub evidence_digest: Digest,
}

impl ReplicationPromotionAuthorization {
    pub fn validate_binding(&self, challenge: &ReplicationPromotionChallenge) -> Result<()> {
        challenge.validate()?;
        validate_digest(&self.challenge_digest, "promotion challenge")?;
        validate_digest(&self.evidence_digest, "promotion evidence")?;
        if self.format_version != PROMOTION_FORMAT_VERSION
            || self.challenge_digest != challenge.canonical_digest()
            || self.fence_token == 0
            || self.authorized_at_millis < 0
            || self.expires_at_millis <= self.authorized_at_millis
        {
            return Err(invalid("replication promotion authorization is invalid"));
        }
        Ok(())
    }

    pub fn validate_at(
        &self,
        challenge: &ReplicationPromotionChallenge,
        now_millis: i64,
    ) -> Result<()> {
        self.validate_binding(challenge)?;
        if now_millis < self.authorized_at_millis || now_millis > self.expires_at_millis {
            return Err(invalid(
                "replication promotion authorization is not currently valid",
            ));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-promotion-authorization-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_digest(&mut hasher, &self.challenge_digest);
        update_string(&mut hasher, self.authority_id.as_str());
        update_string(&mut hasher, self.decision_id.as_str());
        hasher.update(&self.fence_token.to_be_bytes());
        hasher.update(&self.authorized_at_millis.to_be_bytes());
        hasher.update(&self.expires_at_millis.to_be_bytes());
        update_digest(&mut hasher, &self.evidence_digest);
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

/// Pluggable external fencing/arbitration boundary. Implementations may call a
/// coordinator, KMS-backed signer, shared-storage lease service, or a manual
/// break-glass workflow. Returning success asserts the old writer is fenced.
pub trait PromotionAuthority: Send + Sync + std::fmt::Debug {
    fn authorize(
        &self,
        challenge: &ReplicationPromotionChallenge,
    ) -> Result<ReplicationPromotionAuthorization>;
}

/// Durable, backup-visible audit authority for a promoted source.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationPromotionRecord {
    pub format_version: u16,
    pub challenge: ReplicationPromotionChallenge,
    pub challenge_digest: Digest,
    pub authorization: ReplicationPromotionAuthorization,
    pub authorization_digest: Digest,
    pub initial_source: ReplicationSourceState,
    pub record_digest: Digest,
}

impl ReplicationPromotionRecord {
    pub fn new(
        challenge: ReplicationPromotionChallenge,
        authorization: ReplicationPromotionAuthorization,
        initial_source: ReplicationSourceState,
    ) -> Result<Self> {
        challenge.validate()?;
        authorization.validate_binding(&challenge)?;
        initial_source.validate()?;
        let mut value = Self {
            format_version: PROMOTION_FORMAT_VERSION,
            challenge_digest: challenge.canonical_digest(),
            authorization_digest: authorization.canonical_digest(),
            challenge,
            authorization,
            initial_source,
            record_digest: Digest::blake3(b"replication-promotion-record-pending"),
        };
        value.validate_shape()?;
        value.record_digest = value.canonical_digest();
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_shape()?;
        if self.record_digest != self.canonical_digest() {
            return Err(invalid("replication promotion record digest differs"));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-promotion-record-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_digest(&mut hasher, &self.challenge_digest);
        update_digest(&mut hasher, &self.authorization_digest);
        update_digest(&mut hasher, &self.initial_source.canonical_digest());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    fn validate_shape(&self) -> Result<()> {
        self.challenge.validate()?;
        self.authorization.validate_binding(&self.challenge)?;
        self.initial_source.validate()?;
        validate_digest(&self.challenge_digest, "promotion challenge")?;
        validate_digest(&self.authorization_digest, "promotion authorization")?;
        validate_digest(&self.record_digest, "promotion record")?;
        let expected_source = ReplicationSourceState::from_seed(self.challenge.next_seed.clone())?;
        if self.format_version != PROMOTION_FORMAT_VERSION
            || self.challenge_digest != self.challenge.canonical_digest()
            || self.authorization_digest != self.authorization.canonical_digest()
            || self.initial_source != expected_source
        {
            return Err(invalid("replication promotion record is inconsistent"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LineageId, SourceId};

    fn digest(value: &str) -> Digest {
        Digest::blake3(value.as_bytes())
    }

    fn receiver() -> ReplicationReceiverState {
        let seed = ReplicationSeed {
            lineage_id: LineageId::parse("old-lineage").unwrap(),
            source_id: SourceId::parse("old-source").unwrap(),
            term: 2,
            base_commit_seq: 7,
            backup_manifest_digest: digest("old-backup"),
        };
        ReplicationReceiverState::from_seed(seed).unwrap()
    }

    fn challenge() -> ReplicationPromotionChallenge {
        ReplicationPromotionChallenge::new(
            digest("generation"),
            receiver(),
            ReplicationSeed {
                lineage_id: LineageId::parse("new-lineage").unwrap(),
                source_id: SourceId::parse("new-source").unwrap(),
                term: 1,
                base_commit_seq: 7,
                backup_manifest_digest: digest("new-backup"),
            },
        )
        .unwrap()
    }

    fn authorization(
        challenge: &ReplicationPromotionChallenge,
    ) -> ReplicationPromotionAuthorization {
        ReplicationPromotionAuthorization {
            format_version: PROMOTION_FORMAT_VERSION,
            challenge_digest: challenge.canonical_digest(),
            authority_id: PromotionAuthorityId::parse("authority-a").unwrap(),
            decision_id: PromotionDecisionId::parse("decision-0001").unwrap(),
            fence_token: 19,
            authorized_at_millis: 1_000,
            expires_at_millis: 2_000,
            evidence_digest: digest("external-fence-evidence"),
        }
    }

    #[test]
    fn promotion_record_binds_old_generation_new_seed_and_authority() {
        let challenge = challenge();
        let authorization = authorization(&challenge);
        authorization.validate_at(&challenge, 1_500).unwrap();
        let source = ReplicationSourceState::from_seed(challenge.next_seed.clone()).unwrap();
        let record =
            ReplicationPromotionRecord::new(challenge.clone(), authorization, source).unwrap();
        record.validate().unwrap();

        let encoded = serde_json::to_vec(&record).unwrap();
        let decoded: ReplicationPromotionRecord = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(decoded.challenge.receiver.installed_head, 7);
    }

    #[test]
    fn promotion_rejects_same_lineage_wrong_head_and_expired_or_tampered_authority() {
        let mut same_lineage = challenge();
        same_lineage.next_seed.lineage_id = same_lineage.receiver.seed.lineage_id.clone();
        assert!(same_lineage.validate().is_err());

        let mut wrong_head = challenge();
        wrong_head.next_seed.base_commit_seq += 1;
        assert!(wrong_head.validate().is_err());

        let challenge = challenge();
        let mut authorization = authorization(&challenge);
        assert!(authorization.validate_at(&challenge, 2_001).is_err());
        authorization.challenge_digest = digest("another-challenge");
        assert!(authorization.validate_binding(&challenge).is_err());
    }

    #[test]
    fn canonical_digests_change_for_every_fencing_identity_field() {
        let challenge = challenge();
        let challenge_digest = challenge.canonical_digest();
        let authorization = authorization(&challenge);
        let source = ReplicationSourceState::from_seed(challenge.next_seed.clone()).unwrap();
        let record =
            ReplicationPromotionRecord::new(challenge.clone(), authorization.clone(), source)
                .unwrap();
        assert_eq!(
            challenge_digest.value,
            "158050ef538328bb81d5288f6e6289f59dcf2dec3523e306cb3b0107d70c7c40"
        );
        assert_eq!(
            authorization.canonical_digest().value,
            "66bfd8c9bd881a7247facd76a5b382a6706299d4d67b930ca8ba59a82d990fab"
        );
        assert_eq!(
            record.record_digest.value,
            "18ad9c0f9243a036cfc2f0af5955ee57aaf816bfbd62666a0bc7af96548d8d96"
        );
        let mut changed = challenge.clone();
        changed.source_generation_digest = digest("other-generation");
        assert_ne!(changed.canonical_digest(), challenge_digest);

        let authorization_digest = authorization.canonical_digest();
        let mut changed = authorization;
        changed.fence_token += 1;
        assert_ne!(changed.canonical_digest(), authorization_digest);
    }
}
