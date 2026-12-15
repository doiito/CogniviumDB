use std::fmt;

use cognivium_common::{Digest, Result};
use cognivium_envelope_crypto::{
    MAX_FRAME_PLAINTEXT_BYTES, MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind,
};
use cognivium_replication_api::{ReplicationBatch, ReplicationPage};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    EncryptedReplicationConfig, FramedObjectBinding,
    error::{corrupt, limit},
};

const PHYSICAL_MANIFEST_VERSION: u16 = 1;
const PACKAGE_REFERENCE_VERSION: u16 = 2;

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedObjectDescriptor {
    database_id: [u8; 16],
    security_domain: [u8; 16],
    object_id: [u8; 16],
    generation: u64,
    key_id: String,
    binding: FramedObjectBinding,
}

impl fmt::Debug for EncryptedObjectDescriptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedObjectDescriptor")
            .field("generation", &self.generation)
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

impl EncryptedObjectDescriptor {
    pub(crate) fn new(
        identity: ObjectIdentity,
        key_id: String,
        binding: FramedObjectBinding,
    ) -> Result<Self> {
        if identity.kind != ObjectKind::Replication {
            return Err(corrupt(
                "encrypted replication descriptor object kind is invalid",
            ));
        }
        Ok(Self {
            database_id: identity.database_id,
            security_domain: identity.security_domain,
            object_id: identity.object_id,
            generation: identity.generation,
            key_id,
            binding,
        })
    }

    pub(crate) fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        expected_generation: u64,
        allowed_key_ids: &[&str],
        maximum_logical_bytes: u64,
        config: EncryptedReplicationConfig,
    ) -> Result<ObjectIdentity> {
        validate_key_policy(allowed_key_ids, config)?;
        if expected_database_id == [0; 16]
            || expected_security_domain == [0; 16]
            || self.database_id != expected_database_id
            || self.security_domain != expected_security_domain
            || self.object_id == [0; 16]
            || expected_generation == 0
            || self.generation != expected_generation
            || !allowed_key_ids.contains(&self.key_id.as_str())
        {
            return Err(corrupt(
                "encrypted replication object identity differs from trusted context",
            ));
        }
        self.binding.validate(maximum_logical_bytes)?;
        Ok(ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: self.object_id,
            generation: self.generation,
            kind: ObjectKind::Replication,
        })
    }

    pub(crate) fn identity(&self) -> ObjectIdentity {
        ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: self.object_id,
            generation: self.generation,
            kind: ObjectKind::Replication,
        }
    }

    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    pub(crate) const fn binding(&self) -> FramedObjectBinding {
        self.binding
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PageFrameBinding {
    ordinal: u32,
    encoded_offset: u64,
    logical_page_bytes: u32,
    first_frame: u32,
    last_frame: u32,
    first_frame_offset: u32,
}

impl PageFrameBinding {
    fn from_page(page: &ReplicationPage) -> Result<Self> {
        let end = page
            .encoded_offset
            .checked_add(u64::from(page.encoded_bytes))
            .ok_or_else(|| limit("encrypted replication page range overflows"))?;
        let frame_bytes = MAX_FRAME_PLAINTEXT_BYTES as u64;
        Ok(Self {
            ordinal: page.ordinal,
            encoded_offset: page.encoded_offset,
            logical_page_bytes: page.encoded_bytes,
            first_frame: u32::try_from(page.encoded_offset / frame_bytes)
                .map_err(|_| limit("encrypted replication first frame exceeds u32"))?,
            last_frame: u32::try_from((end - 1) / frame_bytes)
                .map_err(|_| limit("encrypted replication last frame exceeds u32"))?,
            first_frame_offset: u32::try_from(page.encoded_offset % frame_bytes)
                .map_err(|_| limit("encrypted replication frame offset exceeds u32"))?,
        })
    }

    fn validate(&self, page: &ReplicationPage, data_frames: u32) -> Result<()> {
        let expected = Self::from_page(page)?;
        if self != &expected || self.last_frame >= data_frames {
            return Err(corrupt(
                "encrypted replication page-to-frame binding is inconsistent",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PhysicalManifestBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    logical_package_digest: Digest,
    seed_digest: Digest,
    previous_package_digest: Digest,
    first_commit_seq: u64,
    last_commit_seq: u64,
    record_count: u64,
    batch: ReplicationBatch,
    payload: EncryptedObjectDescriptor,
    pages: Vec<PageFrameBinding>,
}

impl PhysicalManifestBody {
    pub(crate) fn new(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        batch: ReplicationBatch,
        payload: EncryptedObjectDescriptor,
    ) -> Result<Self> {
        let mut pages = Vec::new();
        pages.try_reserve_exact(batch.pages.len()).map_err(|_| {
            crate::error::allocation("encrypted replication page map allocation failed")
        })?;
        for page in &batch.pages {
            pages.push(PageFrameBinding::from_page(page)?);
        }
        Ok(Self {
            format_version: PHYSICAL_MANIFEST_VERSION,
            database_id,
            security_domain,
            logical_package_digest: batch.package_digest.clone(),
            seed_digest: batch.seed_digest.clone(),
            previous_package_digest: batch.previous_package_digest.clone(),
            first_commit_seq: batch.first_commit_seq,
            last_commit_seq: batch.last_commit_seq,
            record_count: batch.record_count,
            batch,
            payload,
            pages,
        })
    }

    pub(crate) fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        self.batch.validate()?;
        let payload_identity = self.payload.validate(
            expected_database_id,
            expected_security_domain,
            self.batch.last_commit_seq,
            allowed_key_ids,
            config.max_payload_bytes,
            config,
        )?;
        let payload_binding = self.payload.binding();
        if self.format_version != PHYSICAL_MANIFEST_VERSION
            || self.database_id != expected_database_id
            || self.security_domain != expected_security_domain
            || self.logical_package_digest != self.batch.package_digest
            || self.seed_digest != self.batch.seed_digest
            || self.previous_package_digest != self.batch.previous_package_digest
            || self.first_commit_seq != self.batch.first_commit_seq
            || self.last_commit_seq != self.batch.last_commit_seq
            || self.record_count != self.batch.record_count
            || payload_identity.generation != self.batch.last_commit_seq
            || payload_binding.logical_bytes != self.batch.payload_bytes
            || payload_binding.logical_digest != digest_bytes(&self.batch.payload_digest)?
            || self.pages.len() != self.batch.pages.len()
        {
            return Err(corrupt(
                "encrypted replication physical manifest differs from logical batch",
            ));
        }
        for (binding, page) in self.pages.iter().zip(&self.batch.pages) {
            binding.validate(page, payload_binding.data_frames)?;
        }
        Ok(())
    }

    pub(crate) fn canonical_bytes(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Vec<u8>> {
        self.validate(
            expected_database_id,
            expected_security_domain,
            allowed_key_ids,
            config,
        )?;
        encode_bounded(
            self,
            config.max_physical_manifest_bytes,
            "physical manifest",
        )
    }

    pub(crate) fn decode_canonical(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let value: Self = decode_bounded(
            bytes,
            config.max_physical_manifest_bytes,
            "physical manifest",
        )?;
        let canonical = value.canonical_bytes(
            expected_database_id,
            expected_security_domain,
            allowed_key_ids,
            config,
        )?;
        if canonical != bytes {
            return Err(corrupt(
                "encrypted replication physical manifest is not canonical",
            ));
        }
        Ok(value)
    }

    pub(crate) fn batch(&self) -> &ReplicationBatch {
        &self.batch
    }

    pub(crate) fn payload(&self) -> &EncryptedObjectDescriptor {
        &self.payload
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PackageReferenceBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    batch: ReplicationBatch,
    physical_manifest: EncryptedObjectDescriptor,
    payload_key_id: String,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptedPackageReference {
    body: PackageReferenceBody,
    reference_digest: Digest,
}

impl fmt::Debug for EncryptedPackageReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedPackageReference")
            .field("format_version", &self.body.format_version)
            .field("first_commit_seq", &self.body.batch.first_commit_seq)
            .field("last_commit_seq", &self.body.batch.last_commit_seq)
            .finish_non_exhaustive()
    }
}

impl EncryptedPackageReference {
    pub(crate) fn new(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        batch: ReplicationBatch,
        physical_manifest: EncryptedObjectDescriptor,
        payload_key_id: String,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let body = PackageReferenceBody {
            format_version: PACKAGE_REFERENCE_VERSION,
            database_id,
            security_domain,
            batch,
            physical_manifest,
            payload_key_id,
        };
        let reference_digest = Digest::blake3(
            &serde_json::to_vec(&body)
                .map_err(|_| corrupt("encrypted replication reference encoding failed"))?,
        );
        let reference = Self {
            body,
            reference_digest,
        };
        reference.validate(database_id, security_domain, allowed_key_ids, config)?;
        reference.canonical_bytes(config)?;
        Ok(reference)
    }

    pub fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        config.validate()?;
        self.body.batch.validate()?;
        let logical_manifest = serde_json::to_vec(&self.body.batch)
            .map_err(|_| corrupt("encrypted replication logical manifest encoding failed"))?;
        if logical_manifest.len() as u64 > config.max_logical_manifest_bytes {
            return Err(limit(
                "encrypted replication logical manifest exceeds its limit",
            ));
        }
        let body_digest = Digest::blake3(
            &serde_json::to_vec(&self.body)
                .map_err(|_| corrupt("encrypted replication reference encoding failed"))?,
        );
        self.body.physical_manifest.validate(
            expected_database_id,
            expected_security_domain,
            self.body.batch.last_commit_seq,
            allowed_key_ids,
            config.max_physical_manifest_bytes,
            config,
        )?;
        if self.body.format_version != PACKAGE_REFERENCE_VERSION
            || self.body.database_id != expected_database_id
            || self.body.security_domain != expected_security_domain
            || !valid_key_id(&self.body.payload_key_id)
            || !allowed_key_ids.contains(&self.body.payload_key_id.as_str())
            || self.reference_digest != body_digest
        {
            return Err(corrupt(
                "encrypted replication reference differs from trusted context",
            ));
        }
        Ok(())
    }

    pub fn canonical_bytes(&self, config: EncryptedReplicationConfig) -> Result<Vec<u8>> {
        encode_bounded(self, config.max_locator_bytes, "package reference")
    }

    pub fn decode_canonical(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let value: Self = decode_bounded(bytes, config.max_locator_bytes, "package reference")?;
        value.validate(
            expected_database_id,
            expected_security_domain,
            allowed_key_ids,
            config,
        )?;
        if value.canonical_bytes(config)? != bytes {
            return Err(corrupt("encrypted replication reference is not canonical"));
        }
        Ok(value)
    }

    pub fn batch(&self) -> &ReplicationBatch {
        &self.body.batch
    }

    pub fn reference_digest(&self) -> &Digest {
        &self.reference_digest
    }

    pub fn directory_name(&self) -> String {
        format!(
            "p-{}-r-{}",
            self.body.batch.package_digest.value, self.reference_digest.value
        )
    }

    pub(crate) fn physical_manifest(&self) -> &EncryptedObjectDescriptor {
        &self.body.physical_manifest
    }

    pub(crate) fn require_payload_key(&self, observed: &str) -> Result<()> {
        if observed != self.body.payload_key_id {
            return Err(corrupt(
                "encrypted replication payload key differs from trusted reference",
            ));
        }
        Ok(())
    }

    pub(crate) fn payload_key_id(&self) -> &str {
        &self.body.payload_key_id
    }

    #[allow(
        dead_code,
        reason = "4C2b.2c.1 key facts are consumed by the following dependency-audit slice"
    )]
    pub(crate) fn visit_required_key_ids(&self, mut visitor: impl FnMut(&str)) {
        visitor(self.body.physical_manifest.key_id());
        if self.body.payload_key_id != self.body.physical_manifest.key_id {
            visitor(&self.body.payload_key_id);
        }
    }
}

fn validate_key_policy(allowed_key_ids: &[&str], config: EncryptedReplicationConfig) -> Result<()> {
    if allowed_key_ids.is_empty()
        || allowed_key_ids.len() > config.max_allowed_key_ids
        || allowed_key_ids.iter().any(|key| !valid_key_id(key))
        || allowed_key_ids
            .iter()
            .enumerate()
            .any(|(index, key)| allowed_key_ids[..index].contains(key))
    {
        return Err(corrupt(
            "encrypted replication allowed key policy is invalid",
        ));
    }
    Ok(())
}

pub(crate) fn validate_allowed_key_policy(
    allowed_key_ids: &[&str],
    config: EncryptedReplicationConfig,
) -> Result<()> {
    validate_key_policy(allowed_key_ids, config)
}

pub(crate) fn valid_key_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_KEY_ID_BYTES
        && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(corrupt("encrypted replication digest is invalid"));
    }
    Ok(*blake3::Hash::from_hex(&digest.value)
        .map_err(|_| corrupt("encrypted replication digest is invalid"))?
        .as_bytes())
}

fn encode_bounded<T: Serialize>(value: &T, maximum: u64, name: &str) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| corrupt(format!("encrypted replication {name} encoding failed")))?;
    if bytes.len() as u64 > maximum {
        return Err(limit(format!(
            "encrypted replication {name} exceeds its byte limit"
        )));
    }
    Ok(bytes)
}

fn decode_bounded<T: DeserializeOwned>(bytes: &[u8], maximum: u64, name: &str) -> Result<T> {
    if bytes.is_empty() || bytes.len() as u64 > maximum {
        return Err(limit(format!(
            "encrypted replication {name} exceeds its byte limit"
        )));
    }
    serde_json::from_slice(bytes)
        .map_err(|_| corrupt(format!("encrypted replication {name} is invalid")))
}

#[cfg(test)]
mod tests {
    use cognivium_replication_api::{
        LineageId, REPLICATION_FORMAT_VERSION, ReplicationCodec, SourceId,
    };

    use super::*;
    use crate::framed_object::exact_physical_bytes;

    const DATABASE_ID: [u8; 16] = [1; 16];
    const DOMAIN: [u8; 16] = [2; 16];
    const KEY_ID: &str = "arn:aws:kms:local:key/replication-model-test";

    fn batch() -> ReplicationBatch {
        let first_bytes = (MAX_FRAME_PLAINTEXT_BYTES - 10) as u32;
        let second_bytes = 27;
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: LineageId::parse("encrypted-model-lineage").unwrap(),
            source_id: SourceId::parse("encrypted-model-source").unwrap(),
            term: 3,
            seed_digest: Digest::blake3(b"seed"),
            first_commit_seq: 7,
            last_commit_seq: 8,
            record_count: 2,
            previous_package_digest: Digest::blake3(b"previous"),
            payload_bytes: u64::from(first_bytes) + u64::from(second_bytes),
            payload_digest: Digest::blake3(b"logical-payload"),
            pages: vec![
                ReplicationPage {
                    ordinal: 0,
                    first_commit_seq: 7,
                    last_commit_seq: 7,
                    encoded_offset: 0,
                    encoded_bytes: first_bytes,
                    decoded_bytes: first_bytes,
                    codec: ReplicationCodec::Raw,
                    decoded_crc32: 11,
                },
                ReplicationPage {
                    ordinal: 1,
                    first_commit_seq: 8,
                    last_commit_seq: 8,
                    encoded_offset: u64::from(first_bytes),
                    encoded_bytes: second_bytes,
                    decoded_bytes: second_bytes,
                    codec: ReplicationCodec::Raw,
                    decoded_crc32: 12,
                },
            ],
            package_digest: Digest::blake3(b"pending"),
        };
        batch.package_digest = batch.canonical_digest();
        batch.validate().unwrap();
        batch
    }

    fn descriptor(
        object_id: [u8; 16],
        logical_bytes: u64,
        logical_digest: [u8; 32],
    ) -> EncryptedObjectDescriptor {
        descriptor_with_key(object_id, logical_bytes, logical_digest, KEY_ID)
    }

    fn descriptor_with_key(
        object_id: [u8; 16],
        logical_bytes: u64,
        logical_digest: [u8; 32],
        key_id: &str,
    ) -> EncryptedObjectDescriptor {
        let header_bytes = 128;
        let binding = FramedObjectBinding {
            logical_bytes,
            logical_digest,
            physical_bytes: exact_physical_bytes(logical_bytes, header_bytes).unwrap(),
            physical_digest: [4; 32],
            header_bytes,
            header_digest: [5; 32],
            terminal_digest: [6; 32],
            data_frames: u32::try_from(logical_bytes.div_ceil(MAX_FRAME_PLAINTEXT_BYTES as u64))
                .unwrap(),
        };
        EncryptedObjectDescriptor::new(
            ObjectIdentity {
                database_id: DATABASE_ID,
                security_domain: DOMAIN,
                object_id,
                generation: 8,
                kind: ObjectKind::Replication,
            },
            key_id.into(),
            binding,
        )
        .unwrap()
    }

    fn fixture() -> (
        EncryptedReplicationConfig,
        PhysicalManifestBody,
        EncryptedPackageReference,
    ) {
        let config = EncryptedReplicationConfig::default();
        let batch = batch();
        let payload = descriptor(
            [3; 16],
            batch.payload_bytes,
            digest_bytes(&batch.payload_digest).unwrap(),
        );
        let manifest =
            PhysicalManifestBody::new(DATABASE_ID, DOMAIN, batch.clone(), payload).unwrap();
        let manifest_bytes = manifest
            .canonical_bytes(DATABASE_ID, DOMAIN, &[KEY_ID], config)
            .unwrap();
        let manifest_descriptor = descriptor(
            [7; 16],
            manifest_bytes.len() as u64,
            *blake3::hash(&manifest_bytes).as_bytes(),
        );
        let reference = EncryptedPackageReference::new(
            DATABASE_ID,
            DOMAIN,
            batch,
            manifest_descriptor,
            KEY_ID.into(),
            &[KEY_ID],
            config,
        )
        .unwrap();
        (config, manifest, reference)
    }

    #[test]
    fn canonical_manifest_binds_the_unique_page_frame_mapping() {
        let (config, manifest, _) = fixture();
        let bytes = manifest
            .canonical_bytes(DATABASE_ID, DOMAIN, &[KEY_ID], config)
            .unwrap();
        let decoded =
            PhysicalManifestBody::decode_canonical(&bytes, DATABASE_ID, DOMAIN, &[KEY_ID], config)
                .unwrap();
        assert_eq!(decoded, manifest);
        assert_eq!(decoded.pages[0].first_frame, 0);
        assert_eq!(decoded.pages[0].last_frame, 0);
        assert_eq!(decoded.pages[1].first_frame, 0);
        assert_eq!(decoded.pages[1].last_frame, 1);
        assert_eq!(
            decoded.pages[1].first_frame_offset as usize,
            MAX_FRAME_PLAINTEXT_BYTES - 10
        );

        let mut noncanonical = bytes.clone();
        noncanonical.push(b' ');
        assert_eq!(
            PhysicalManifestBody::decode_canonical(
                &noncanonical,
                DATABASE_ID,
                DOMAIN,
                &[KEY_ID],
                config,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
    }

    #[test]
    fn reference_is_canonical_redacted_and_double_digest_addressed() {
        let (config, _, reference) = fixture();
        let bytes = reference.canonical_bytes(config).unwrap();
        let decoded = EncryptedPackageReference::decode_canonical(
            &bytes,
            DATABASE_ID,
            DOMAIN,
            &[KEY_ID],
            config,
        )
        .unwrap();
        assert_eq!(decoded, reference);
        assert_eq!(decoded.batch(), reference.batch());
        let mut required = Vec::new();
        decoded.visit_required_key_ids(|key| required.push(key.to_owned()));
        assert_eq!(required, [KEY_ID]);
        assert_eq!(
            decoded.directory_name(),
            format!(
                "p-{}-r-{}",
                decoded.batch().package_digest.value,
                decoded.reference_digest().value
            )
        );
        let debug = format!("{decoded:?}");
        assert!(!debug.contains(KEY_ID));
        assert!(!debug.contains(&decoded.reference_digest().value));
        assert!(!debug.contains(&decoded.batch().package_digest.value));
    }

    #[test]
    fn reference_v2_exposes_both_distinct_object_key_dependencies() {
        const PAYLOAD_KEY: &str = "arn:aws:kms:local:key/replication-payload-test";
        let config = EncryptedReplicationConfig::default();
        let batch = batch();
        let manifest_descriptor = descriptor_with_key(
            [7; 16],
            1024,
            *blake3::hash(b"physical-manifest").as_bytes(),
            KEY_ID,
        );
        let reference = EncryptedPackageReference::new(
            DATABASE_ID,
            DOMAIN,
            batch,
            manifest_descriptor,
            PAYLOAD_KEY.into(),
            &[KEY_ID, PAYLOAD_KEY],
            config,
        )
        .unwrap();
        let mut required = Vec::new();
        reference.visit_required_key_ids(|key| required.push(key.to_owned()));
        assert_eq!(required, [KEY_ID, PAYLOAD_KEY]);
        reference.require_payload_key(PAYLOAD_KEY).unwrap();
        assert!(
            reference
                .validate(DATABASE_ID, DOMAIN, &[KEY_ID], config)
                .is_err()
        );
    }

    #[test]
    fn wrong_context_key_mapping_or_noncanonical_reference_fails_closed() {
        let (config, mut manifest, reference) = fixture();
        assert_eq!(
            reference
                .validate([9; 16], DOMAIN, &[KEY_ID], config)
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(
            reference
                .require_payload_key("different-key")
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(
            reference
                .validate(DATABASE_ID, DOMAIN, &["different-key"], config)
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        manifest.pages[1].last_frame = 0;
        assert_eq!(
            manifest
                .validate(DATABASE_ID, DOMAIN, &[KEY_ID], config)
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        let mut bytes = reference.canonical_bytes(config).unwrap();
        bytes.push(b'\n');
        assert_eq!(
            EncryptedPackageReference::decode_canonical(
                &bytes,
                DATABASE_ID,
                DOMAIN,
                &[KEY_ID],
                config,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
    }
}
