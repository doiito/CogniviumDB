//! Strict payload model for an authenticated WAL v4 manifest.
//!
//! A future physical owner must authenticate the manifest envelope before
//! calling `decode_plaintext`. This module validates the decrypted payload;
//! it does not read or publish MANIFEST.json itself.

use std::collections::HashSet;

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;
use serde::{Deserialize, Serialize};

use crate::{
    WalConfig, WalRetentionAnchor, manifest,
    model::{corrupt, limit},
};

const FORMAT_VERSION: u16 = 4;
// Minimum envelope header, segment prelude, and one empty authenticated record.
const MIN_SEALED_SEGMENT_BYTES: u64 = 80 + 64 + 120;
const MAX_SEGMENT_FRAMES: u64 = u32::MAX as u64 + 1;

mod digest;
mod encoding;
pub(crate) use digest::Digest32;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SegmentIdentity {
    pub id: u64,
    pub generation: u64,
    pub object_id: [u8; 16],
    pub key_id: String,
    pub first_commit_seq: u64,
    pub header_digest: Digest32,
    pub witness_header_digest: Digest32,
}

impl SegmentIdentity {
    fn valid(&self) -> bool {
        self.id != 0
            && self.generation != 0
            && self.object_id != [0; 16]
            && self.first_commit_seq != 0
            && !self.key_id.is_empty()
            && self.key_id.len() <= MAX_KEY_ID_BYTES
            && self.key_id.bytes().all(|byte| byte.is_ascii_graphic())
    }

    pub(crate) fn try_clone(&self) -> Result<Self> {
        Ok(Self {
            id: self.id,
            generation: self.generation,
            object_id: self.object_id,
            key_id: try_clone_string(&self.key_id)?,
            first_commit_seq: self.first_commit_seq,
            header_digest: self.header_digest,
            witness_header_digest: self.witness_header_digest,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SealedSegment {
    pub identity: SegmentIdentity,
    pub last_commit_seq: u64,
    pub bytes: u64,
    pub frame_count: u64,
    pub digest: Digest32,
    pub previous_digest: Option<Digest32>,
}

impl SealedSegment {
    pub(crate) fn try_clone(&self) -> Result<Self> {
        Ok(Self {
            identity: self.identity.try_clone()?,
            last_commit_seq: self.last_commit_seq,
            bytes: self.bytes,
            frame_count: self.frame_count,
            digest: self.digest,
            previous_digest: self.previous_digest,
        })
    }
}

fn try_clone_string(value: &str) -> Result<String> {
    let mut cloned = String::new();
    cloned.try_reserve_exact(value.len()).map_err(|_| {
        StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL manifest clone allocation failed",
        )
    })?;
    cloned.push_str(value);
    Ok(cloned)
}

/// Recovered complete WAL records that may not have reached the client's
/// acknowledgement. Keep this evidence across subsequent manifest generations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnresolvedCommitRange {
    pub segment_id: u64,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
}

/// Authenticated cumulative proof that Engine can replay the specified
/// unresolved prefix with its original idempotent responses. It is not an
/// acknowledgement receipt or a retention authorization.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SettlementCheckpoint {
    pub covered_range_count: u64,
    pub covered_head: u64,
    pub record_count: u64,
    pub replay_digest: Digest32,
    pub predecessor: Option<Digest32>,
}

impl SettlementCheckpoint {
    pub(crate) fn identity_digest(&self) -> Digest32 {
        let mut digest = blake3::Hasher::new();
        digest.update(b"cognivium.encrypted.wal.settlement.v1\0");
        for value in [
            self.covered_range_count,
            self.covered_head,
            self.record_count,
        ] {
            digest.update(&value.to_le_bytes());
        }
        self.replay_digest.hash_hex(&mut digest);
        match &self.predecessor {
            Some(previous) => {
                digest.update(&[1]);
                previous.hash_hex(&mut digest);
            }
            None => {
                digest.update(&[0]);
            }
        }
        Digest32::blake3(*digest.finalize().as_bytes())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedManifest {
    pub format_version: u16,
    pub generation: u64,
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub sealed: Vec<SealedSegment>,
    pub unresolved_commits: Vec<UnresolvedCommitRange>,
    #[serde(deserialize_with = "deserialize_required_settlement")]
    pub settlement: Option<SettlementCheckpoint>,
    pub current: SegmentIdentity,
    pub durable_head: u64,
    pub retention_anchor: Option<WalRetentionAnchor>,
    // Disk-format compatibility name. Since ADR-0612 this value is a
    // retention epoch and is not required to equal the publishing manifest.
    #[serde(default)]
    pub retention_generation: Option<u64>,
}

fn deserialize_required_settlement<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<SettlementCheckpoint>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::deserialize(deserializer)
}

fn unsupported_format() -> StableError {
    StableError::new(
        "INCOMPATIBLE_FORMAT",
        "unsupported encrypted WAL manifest version",
    )
}

impl EncryptedManifest {
    pub(crate) fn decode_plaintext(
        bytes: &[u8],
        config: &WalConfig,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
    ) -> Result<Self> {
        if bytes.len() > config.max_manifest_bytes {
            return Err(limit("encrypted WAL manifest exceeds byte budget"));
        }
        let decoded: Self = serde_json::from_slice(bytes).map_err(|_| {
            // A later format may legitimately use a different digest representation.
            // Inspect only its version on the error path, without allocating its model.
            #[derive(Deserialize)]
            struct Version {
                format_version: u16,
            }
            if serde_json::from_slice::<Version>(bytes)
                .is_ok_and(|version| version.format_version != FORMAT_VERSION)
            {
                unsupported_format()
            } else {
                corrupt("encrypted WAL manifest payload is invalid")
            }
        })?;
        decoded.validate(config, expected_database_id, expected_security_domain)?;
        Ok(decoded)
    }

    pub(crate) fn validate(
        &self,
        config: &WalConfig,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
    ) -> Result<()> {
        if self.format_version != FORMAT_VERSION {
            return Err(unsupported_format());
        }
        if expected_database_id == [0; 16]
            || self.database_id != expected_database_id
            || self.security_domain != expected_security_domain
            || self.generation == 0
        {
            return Err(corrupt("encrypted WAL manifest root identity differs"));
        }
        if self.sealed.len() > config.max_sealed_segments {
            return Err(limit("encrypted WAL sealed segment count exceeds capacity"));
        }
        let anchor = match (&self.retention_anchor, self.retention_generation) {
            (Some(anchor), Some(generation)) if generation != 0 => {
                manifest::validate_anchor_fields(anchor)?;
                anchor.commit_seq
            }
            (None, None) => 0,
            _ => return Err(corrupt("encrypted WAL retention generation is invalid")),
        };
        let first_retained_id = self
            .sealed
            .first()
            .map_or(self.current.id, |sealed| sealed.identity.id);
        let mut archived_count = 0_usize;
        let mut previous_range_segment = 0_u64;
        let mut previous_range_head = 0_u64;
        for range in &self.unresolved_commits {
            if range.segment_id <= previous_range_segment
                || range.first_commit_seq == 0
                || range.first_commit_seq <= previous_range_head
                || range.first_commit_seq > range.last_commit_seq
                || (range.first_commit_seq <= anchor && range.last_commit_seq > anchor)
            {
                return Err(corrupt("encrypted WAL unresolved range order is invalid"));
            }
            if range.last_commit_seq <= anchor {
                if range.segment_id >= first_retained_id {
                    return Err(corrupt("encrypted WAL archived range segment is retained"));
                }
                archived_count += 1;
            }
            previous_range_segment = range.segment_id;
            previous_range_head = range.last_commit_seq;
        }
        if self.unresolved_commits.len() - archived_count > self.sealed.len() {
            return Err(corrupt(
                "encrypted WAL unresolved range count exceeds sealed segments",
            ));
        }
        let mut next_seq = anchor
            .checked_add(1)
            .ok_or_else(|| corrupt("encrypted WAL retention head exhausted"))?;
        let mut previous_id = 0;
        let mut previous_generation = 0;
        let mut previous_digest: Option<&Digest32> = None;
        let mut durable_head = anchor;
        let mut unresolved = self.unresolved_commits[archived_count..].iter().peekable();
        let mut object_ids = HashSet::new();
        object_ids
            .try_reserve(self.sealed.len().saturating_add(1))
            .map_err(|_| {
                StableError::new(
                    "MEMORY_ALLOCATION_FAILED",
                    "encrypted WAL manifest identity admission failed",
                )
            })?;
        for sealed in &self.sealed {
            let identity = &sealed.identity;
            if !identity.valid()
                || identity.id <= previous_id
                || identity.generation <= previous_generation
                || identity.generation >= self.generation
                || identity.first_commit_seq != next_seq
                || sealed.last_commit_seq < next_seq
                || sealed.bytes < MIN_SEALED_SEGMENT_BYTES
                || !(2..=MAX_SEGMENT_FRAMES).contains(&sealed.frame_count)
                || sealed.previous_digest.as_ref() != previous_digest
                || !object_ids.insert(identity.object_id)
            {
                return Err(corrupt("encrypted WAL sealed segment chain is invalid"));
            }
            if let Some(range) = unresolved.peek()
                && range.segment_id <= identity.id
            {
                if range.segment_id != identity.id
                    || range.first_commit_seq < identity.first_commit_seq
                    || range.first_commit_seq > range.last_commit_seq
                    || range.last_commit_seq > sealed.last_commit_seq
                {
                    return Err(corrupt("encrypted WAL unresolved commit range is invalid"));
                }
                unresolved.next();
            }
            next_seq = sealed
                .last_commit_seq
                .checked_add(1)
                .ok_or_else(|| corrupt("encrypted WAL commit sequence exhausted"))?;
            durable_head = sealed.last_commit_seq;
            previous_id = identity.id;
            previous_generation = identity.generation;
            previous_digest = Some(&sealed.digest);
        }
        if unresolved.next().is_some()
            || !self.current.valid()
            || self.current.id <= previous_id
            || self.current.generation != self.generation
            || self.current.generation <= previous_generation
            || self.current.first_commit_seq != next_seq
            || self.durable_head != durable_head
            || !object_ids.insert(self.current.object_id)
        {
            return Err(corrupt(
                "encrypted WAL current segment or coverage is invalid",
            ));
        }
        if let Some(settlement) = &self.settlement {
            let covered = usize::try_from(settlement.covered_range_count)
                .map_err(|_| corrupt("encrypted WAL settlement range count is invalid"))?;
            if covered == 0 || covered > self.unresolved_commits.len() || covered < archived_count {
                return Err(corrupt("encrypted WAL settlement fields are invalid"));
            }
            let prefix = &self.unresolved_commits[..covered];
            let mut expected_records = 0_u64;
            for range in prefix {
                expected_records = expected_records
                    .checked_add(range.last_commit_seq - range.first_commit_seq + 1)
                    .ok_or_else(|| corrupt("encrypted WAL settlement record count overflow"))?;
            }
            if settlement.record_count != expected_records
                || settlement.covered_head < prefix[covered - 1].last_commit_seq
                || settlement.covered_head > self.durable_head
            {
                return Err(corrupt("encrypted WAL settlement coverage is invalid"));
            }
        } else if archived_count != 0 {
            return Err(corrupt(
                "encrypted WAL archived unresolved ranges lack settlement",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Digest;

    const DATABASE: [u8; 16] = [1; 16];
    const DOMAIN: [u8; 16] = [2; 16];

    fn digest(byte: u8) -> Digest32 {
        Digest32::blake3([byte; 32])
    }

    fn segment(id: u64, generation: u64, first_commit_seq: u64) -> SegmentIdentity {
        SegmentIdentity {
            id,
            generation,
            object_id: [id as u8; 16],
            key_id: "arn:aws:kms:us-east-1:123456789012:key/abc".into(),
            first_commit_seq,
            header_digest: digest(id as u8),
            witness_header_digest: digest((id as u8).wrapping_add(1)),
        }
    }

    fn fixture() -> EncryptedManifest {
        let first_digest = digest(7);
        EncryptedManifest {
            format_version: 4,
            generation: 3,
            database_id: DATABASE,
            security_domain: DOMAIN,
            sealed: vec![
                SealedSegment {
                    identity: segment(1, 1, 1),
                    last_commit_seq: 2,
                    bytes: MIN_SEALED_SEGMENT_BYTES,
                    frame_count: 3,
                    digest: first_digest,
                    previous_digest: None,
                },
                SealedSegment {
                    identity: segment(2, 2, 3),
                    last_commit_seq: 4,
                    bytes: MIN_SEALED_SEGMENT_BYTES,
                    frame_count: 3,
                    digest: digest(8),
                    previous_digest: Some(first_digest),
                },
            ],
            unresolved_commits: Vec::new(),
            settlement: None,
            current: segment(3, 3, 5),
            durable_head: 4,
            retention_anchor: None,
            retention_generation: None,
        }
    }

    fn anchor(commit_seq: u64) -> WalRetentionAnchor {
        WalRetentionAnchor {
            commit_seq,
            provider: "cognivium.recovery-pack.local.v2".into(),
            artifact_path: "recovery-encrypted/PACK-00000000000000000001.cvpack.enc".into(),
            artifact_format_version: 2,
            artifact_bytes: 128,
            artifact_digest: Digest::blake3(b"ciphertext"),
            first_commit_seq: 1,
            last_commit_seq: commit_seq,
            record_count: commit_seq,
            provider_descriptor: serde_json::json!({"binding": "model-test"}),
        }
    }

    #[test]
    fn retained_unresolved_prefix_requires_settlement_and_exact_range_order() {
        let config = WalConfig::default();
        let mut retained = fixture();
        retained.retention_anchor = Some(anchor(2));
        retained.retention_generation = Some(3);
        retained.sealed.remove(0);
        retained.sealed[0].previous_digest = None;
        retained.unresolved_commits = vec![
            UnresolvedCommitRange {
                segment_id: 1,
                first_commit_seq: 2,
                last_commit_seq: 2,
            },
            UnresolvedCommitRange {
                segment_id: 2,
                first_commit_seq: 3,
                last_commit_seq: 4,
            },
        ];
        assert!(
            retained
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
        retained.settlement = Some(SettlementCheckpoint {
            covered_range_count: 1,
            covered_head: 2,
            record_count: 1,
            replay_digest: digest(9),
            predecessor: None,
        });
        let mut wrong_epoch = retained.clone();
        wrong_epoch.retention_generation = None;
        assert!(
            wrong_epoch
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
        wrong_epoch.retention_generation = Some(0);
        assert!(
            wrong_epoch
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
        let mut future_epoch = retained.clone();
        future_epoch.retention_generation = Some(4);
        assert!(
            future_epoch
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_ok()
        );
        let mut missing_generation = serde_json::to_value(&retained).unwrap();
        missing_generation
            .as_object_mut()
            .unwrap()
            .remove("retention_generation");
        assert!(
            EncryptedManifest::decode_plaintext(
                &serde_json::to_vec(&missing_generation).unwrap(),
                &config,
                DATABASE,
                DOMAIN
            )
            .is_err()
        );
        let bytes = retained
            .encode_plaintext(&config, DATABASE, DOMAIN)
            .unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&bytes, &config, DATABASE, DOMAIN).unwrap(),
            retained
        );

        let mut invalid = retained.clone();
        invalid.unresolved_commits[0].segment_id = 2;
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        invalid = retained.clone();
        invalid.unresolved_commits[0].last_commit_seq = 3;
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        invalid = retained.clone();
        invalid.unresolved_commits.reverse();
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());

        let mut fully_retained = retained;
        fully_retained.retention_anchor = Some(anchor(4));
        fully_retained.sealed.clear();
        assert!(
            fully_retained
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
        let checkpoint = fully_retained.settlement.as_mut().unwrap();
        checkpoint.covered_range_count = 2;
        checkpoint.covered_head = 4;
        checkpoint.record_count = 3;
        let bytes = fully_retained
            .encode_plaintext(&config, DATABASE, DOMAIN)
            .unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&bytes, &config, DATABASE, DOMAIN).unwrap(),
            fully_retained
        );
    }

    #[test]
    fn authenticated_payload_roundtrips_with_contiguous_coverage() {
        let config = WalConfig::default();
        let payload = fixture()
            .encode_plaintext(&config, DATABASE, DOMAIN)
            .unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&payload, &config, DATABASE, DOMAIN).unwrap(),
            fixture()
        );
        assert!(EncryptedManifest::decode_plaintext(&payload, &config, [9; 16], DOMAIN).is_err());
        assert!(EncryptedManifest::decode_plaintext(&payload, &config, DATABASE, [9; 16]).is_err());
        let mut legacy_unanchored = serde_json::to_value(fixture()).unwrap();
        legacy_unanchored
            .as_object_mut()
            .unwrap()
            .remove("retention_generation");
        assert_eq!(
            EncryptedManifest::decode_plaintext(
                &serde_json::to_vec(&legacy_unanchored).unwrap(),
                &config,
                DATABASE,
                DOMAIN
            )
            .unwrap(),
            fixture()
        );
        let mut bounded = config;
        bounded.max_manifest_bytes = payload.len() - 1;
        assert_eq!(
            EncryptedManifest::decode_plaintext(&payload, &bounded, DATABASE, DOMAIN)
                .unwrap_err()
                .code,
            "WAL_BACKPRESSURE"
        );
    }

    #[test]
    fn manifest_encode_respects_output_reservation_at_exact_byte_limit() {
        let mut model = fixture();
        model.current.key_id = r#"escaped-"key"#.into();
        let canonical = serde_json::to_vec(&model).unwrap();
        let mut config = WalConfig {
            max_manifest_bytes: canonical.len(),
            ..WalConfig::default()
        };
        config.validate().unwrap();
        let bytes = model.encode_plaintext(&config, DATABASE, DOMAIN).unwrap();
        assert_eq!(bytes, canonical);
        assert!(
            bytes.capacity() <= config.max_manifest_bytes,
            "retained {} bytes for {} admitted bytes",
            bytes.capacity(),
            config.max_manifest_bytes,
        );
        config.max_manifest_bytes -= 1;
        assert_eq!(
            model
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .unwrap_err()
                .code,
            "WAL_BACKPRESSURE"
        );
        assert_eq!(
            model
                .encode_plaintext(&config, [9; 16], DOMAIN)
                .unwrap_err()
                .code,
            "WAL_CORRUPT"
        );
    }

    #[test]
    fn unresolved_commit_ranges_require_exact_sealed_coverage() {
        let config = WalConfig::default();
        let mut valid = fixture();
        valid.unresolved_commits = vec![
            UnresolvedCommitRange {
                segment_id: 1,
                first_commit_seq: 2,
                last_commit_seq: 2,
            },
            UnresolvedCommitRange {
                segment_id: 2,
                first_commit_seq: 3,
                last_commit_seq: 4,
            },
        ];
        let encoded = valid.encode_plaintext(&config, DATABASE, DOMAIN).unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&encoded, &config, DATABASE, DOMAIN).unwrap(),
            valid
        );
        let mut missing = serde_json::to_value(&valid).unwrap();
        missing
            .as_object_mut()
            .unwrap()
            .remove("unresolved_commits");
        assert!(
            EncryptedManifest::decode_plaintext(
                &serde_json::to_vec(&missing).unwrap(),
                &config,
                DATABASE,
                DOMAIN
            )
            .is_err()
        );
        for (segment_id, first, last) in [(0, 2, 2), (1, 0, 1), (1, 2, 3), (2, 4, 3), (3, 5, 5)] {
            let mut invalid = valid.clone();
            invalid.unresolved_commits[0] = UnresolvedCommitRange {
                segment_id,
                first_commit_seq: first,
                last_commit_seq: last,
            };
            assert!(
                invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err(),
                "{segment_id}/{first}/{last}"
            );
        }
        let mut duplicate = valid.clone();
        duplicate.unresolved_commits[1].segment_id = 1;
        assert!(
            duplicate
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
        let mut reversed = valid;
        reversed.unresolved_commits.reverse();
        assert!(
            reversed
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
    }

    #[test]
    fn settlement_checkpoint_requires_exact_cumulative_unresolved_prefix() {
        let config = WalConfig::default();
        let mut valid = fixture();
        valid.unresolved_commits = vec![
            UnresolvedCommitRange {
                segment_id: 1,
                first_commit_seq: 2,
                last_commit_seq: 2,
            },
            UnresolvedCommitRange {
                segment_id: 2,
                first_commit_seq: 3,
                last_commit_seq: 4,
            },
        ];
        let first = SettlementCheckpoint {
            covered_range_count: 1,
            covered_head: 2,
            record_count: 1,
            replay_digest: digest(9),
            predecessor: None,
        };
        valid.settlement = Some(first.clone());
        let bytes = valid.encode_plaintext(&config, DATABASE, DOMAIN).unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&bytes, &config, DATABASE, DOMAIN).unwrap(),
            valid
        );
        let mut missing = serde_json::to_value(&valid).unwrap();
        missing.as_object_mut().unwrap().remove("settlement");
        assert!(
            EncryptedManifest::decode_plaintext(
                &serde_json::to_vec(&missing).unwrap(),
                &config,
                DATABASE,
                DOMAIN,
            )
            .is_err()
        );
        let mut second = valid.clone();
        second.settlement = Some(SettlementCheckpoint {
            covered_range_count: 2,
            covered_head: 4,
            record_count: 3,
            replay_digest: digest(10),
            predecessor: Some(first.identity_digest()),
        });
        second.validate(&config, DATABASE, DOMAIN).unwrap();
        assert_ne!(
            first.identity_digest(),
            second.settlement.as_ref().unwrap().identity_digest()
        );
        for checkpoint in [
            SettlementCheckpoint {
                covered_range_count: 0,
                ..first.clone()
            },
            SettlementCheckpoint {
                covered_range_count: 3,
                ..first.clone()
            },
            SettlementCheckpoint {
                covered_head: 1,
                ..first.clone()
            },
            SettlementCheckpoint {
                covered_head: 5,
                ..first.clone()
            },
            SettlementCheckpoint {
                record_count: 2,
                ..first.clone()
            },
        ] {
            let mut invalid = valid.clone();
            invalid.settlement = Some(checkpoint);
            assert!(invalid.validate(&config, DATABASE, DOMAIN).is_err());
        }
        let mut invalid = serde_json::to_value(&valid).unwrap();
        invalid["settlement"]["replay_digest"]["algorithm"] = "sha256".into();
        assert!(
            EncryptedManifest::decode_plaintext(
                &serde_json::to_vec(&invalid).unwrap(),
                &config,
                DATABASE,
                DOMAIN
            )
            .is_err()
        );
    }

    #[test]
    fn unknown_fields_and_structural_substitutions_fail_closed() {
        let config = WalConfig::default();
        let mut value = serde_json::to_value(fixture()).unwrap();
        for pointer in ["", "/sealed/0", "/sealed/0/identity", "/sealed/0/digest"] {
            let mut changed = value.clone();
            changed
                .pointer_mut(pointer)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert("unknown".into(), 1.into());
            let payload = serde_json::to_vec(&changed).unwrap();
            assert!(
                EncryptedManifest::decode_plaintext(&payload, &config, DATABASE, DOMAIN).is_err()
            );
        }
        for pointer in [
            "/sealed/1/identity/id",
            "/sealed/1/identity/generation",
            "/sealed/1/identity/first_commit_seq",
            "/sealed/1/previous_digest/value",
            "/current/first_commit_seq",
            "/durable_head",
        ] {
            let mut changed = value.clone();
            *changed.pointer_mut(pointer).unwrap() = 1.into();
            let payload = serde_json::to_vec(&changed).unwrap();
            assert!(
                EncryptedManifest::decode_plaintext(&payload, &config, DATABASE, DOMAIN).is_err(),
                "{pointer}"
            );
        }
        value["format_version"] = 3.into();
        let payload = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&payload, &config, DATABASE, DOMAIN)
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
    }

    #[test]
    fn segment_caps_and_digest_shape_reject_before_owner_use() {
        let config = WalConfig::default();
        let mut invalid = fixture();
        invalid.sealed[0].frame_count = 1;
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        invalid = fixture();
        invalid.sealed[0].bytes = MIN_SEALED_SEGMENT_BYTES - 1;
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        let mut uppercase = serde_json::to_value(fixture()).unwrap();
        uppercase["current"]["header_digest"]["value"] = "A".repeat(64).into();
        assert!(
            EncryptedManifest::decode_plaintext(
                &serde_json::to_vec(&uppercase).unwrap(),
                &config,
                DATABASE,
                DOMAIN
            )
            .is_err()
        );
        invalid = fixture();
        invalid.current.object_id = [0; 16];
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        invalid = fixture();
        invalid.current.key_id = "x".repeat(MAX_KEY_ID_BYTES + 1);
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        invalid = fixture();
        invalid.sealed[1].previous_digest = None;
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        invalid = fixture();
        invalid.current.object_id = invalid.sealed[0].identity.object_id;
        assert!(invalid.encode_plaintext(&config, DATABASE, DOMAIN).is_err());
        let mut tight = config;
        tight.max_sealed_segments = 1;
        assert!(
            fixture()
                .encode_plaintext(&tight, DATABASE, DOMAIN)
                .is_err()
        );
    }

    #[test]
    fn retained_prefix_uses_shared_anchor_contract() {
        let config = WalConfig::default();
        let mut anchored = fixture();
        anchored.retention_anchor = Some(WalRetentionAnchor {
            commit_seq: 8,
            provider: "local".into(),
            artifact_path: "backup/wal.pack".into(),
            artifact_format_version: 1,
            artifact_bytes: 1,
            artifact_digest: Digest::blake3(b"artifact"),
            first_commit_seq: 1,
            last_commit_seq: 8,
            record_count: 8,
            provider_descriptor: serde_json::json!({}),
        });
        anchored.retention_generation = Some(3);
        anchored.sealed[0].identity.first_commit_seq = 9;
        anchored.sealed[0].last_commit_seq = 10;
        anchored.sealed[1].identity.first_commit_seq = 11;
        anchored.sealed[1].last_commit_seq = 12;
        anchored.current.first_commit_seq = 13;
        anchored.durable_head = 12;
        let bytes = anchored
            .encode_plaintext(&config, DATABASE, DOMAIN)
            .unwrap();
        assert_eq!(
            EncryptedManifest::decode_plaintext(&bytes, &config, DATABASE, DOMAIN).unwrap(),
            anchored
        );
        anchored
            .retention_anchor
            .as_mut()
            .unwrap()
            .provider_descriptor = serde_json::Value::Null;
        assert!(
            anchored
                .encode_plaintext(&config, DATABASE, DOMAIN)
                .is_err()
        );
    }
}

#[cfg(test)]
#[path = "encrypted_manifest/digest_tests.rs"]
mod digest_tests;
