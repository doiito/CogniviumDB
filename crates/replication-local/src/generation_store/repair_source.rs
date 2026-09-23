use std::{fmt, io::Read};

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_integrity_tree::LeafRange;
use serde::{Deserialize, Serialize};

use crate::{
    GenerationRepairFileIdentity, ReplicaGenerationManifest, error,
    generation_manifest::{validate_digest, validate_path},
};

pub const GENERATION_REPAIR_EXTENT_FORMAT_VERSION: u16 = 1;
pub const GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES: u64 = 64 * 1024;
const LEGACY_GENERATION_REPAIR_TRANSFER_FORMAT_VERSION: u16 = 1;
pub const GENERATION_REPAIR_TRANSFER_FORMAT_VERSION: u16 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationRepairTransferLayer {
    Logical,
    HttpApplication,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairTransferReceipt {
    pub format_version: u16,
    pub layer: GenerationRepairTransferLayer,
    #[serde(default)]
    pub request_header_bytes: u64,
    pub request_body_bytes: u64,
    pub response_header_bytes: u64,
    pub response_body_bytes: u64,
}

impl GenerationRepairTransferReceipt {
    pub const fn logical(response_body_bytes: u64) -> Self {
        Self {
            format_version: GENERATION_REPAIR_TRANSFER_FORMAT_VERSION,
            layer: GenerationRepairTransferLayer::Logical,
            request_header_bytes: 0,
            request_body_bytes: 0,
            response_header_bytes: 0,
            response_body_bytes,
        }
    }

    pub fn http_application(
        request_header_bytes: u64,
        request_body_bytes: u64,
        response_header_bytes: u64,
        response_body_bytes: u64,
    ) -> Result<Self> {
        let receipt = Self {
            format_version: GENERATION_REPAIR_TRANSFER_FORMAT_VERSION,
            layer: GenerationRepairTransferLayer::HttpApplication,
            request_header_bytes,
            request_body_bytes,
            response_header_bytes,
            response_body_bytes,
        };
        receipt.validate()?;
        Ok(receipt)
    }

    pub fn validate(&self) -> Result<()> {
        if !matches!(
            self.format_version,
            LEGACY_GENERATION_REPAIR_TRANSFER_FORMAT_VERSION
                | GENERATION_REPAIR_TRANSFER_FORMAT_VERSION
        ) || (self.format_version == LEGACY_GENERATION_REPAIR_TRANSFER_FORMAT_VERSION
            && self.request_header_bytes != 0)
        {
            return Err(protocol("repair transfer receipt format is unsupported"));
        }
        match self.layer {
            GenerationRepairTransferLayer::Logical => {
                if self.request_header_bytes != 0
                    || self.request_body_bytes != 0
                    || self.response_header_bytes != 0
                {
                    return Err(protocol(
                        "logical repair transfer cannot report HTTP application bytes",
                    ));
                }
            }
            GenerationRepairTransferLayer::HttpApplication => {
                if self.response_header_bytes == 0
                    || (self.format_version == GENERATION_REPAIR_TRANSFER_FORMAT_VERSION
                        && self.request_header_bytes == 0)
                {
                    return Err(protocol(
                        "HTTP application repair transfer must report application headers",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRepairManifestResponse {
    manifest: ReplicaGenerationManifest,
    transfer: GenerationRepairTransferReceipt,
}

impl GenerationRepairManifestResponse {
    pub fn new(
        manifest: ReplicaGenerationManifest,
        transfer: GenerationRepairTransferReceipt,
    ) -> Result<Self> {
        manifest.validate()?;
        transfer.validate()?;
        if transfer.response_body_bytes == 0 {
            return Err(protocol(
                "repair manifest transfer must report a non-empty response body",
            ));
        }
        Ok(Self { manifest, transfer })
    }

    pub fn manifest(&self) -> &ReplicaGenerationManifest {
        &self.manifest
    }

    pub const fn transfer_receipt(&self) -> GenerationRepairTransferReceipt {
        self.transfer
    }

    pub fn into_manifest(self) -> ReplicaGenerationManifest {
        self.manifest
    }

    pub fn into_parts(self) -> (ReplicaGenerationManifest, GenerationRepairTransferReceipt) {
        (self.manifest, self.transfer)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairExtentSourceIdentity {
    pub execution_digest: Digest,
    pub generation_digest: Digest,
    pub receiver_state_digest: Digest,
}

impl GenerationRepairExtentSourceIdentity {
    pub fn new(
        execution_digest: Digest,
        generation_digest: Digest,
        receiver_state_digest: Digest,
    ) -> Result<Self> {
        let identity = Self {
            execution_digest,
            generation_digest,
            receiver_state_digest,
        };
        identity.validate()?;
        Ok(identity)
    }

    pub fn validate(&self) -> Result<()> {
        for (digest, label) in [
            (&self.execution_digest, "repair extent execution"),
            (&self.generation_digest, "repair extent generation"),
            (&self.receiver_state_digest, "repair extent receiver"),
        ] {
            validate_digest(digest, label).map_err(map_invalid)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationRepairExtentMember {
    Payload,
    Sidecar,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationRepairExtentIdentity {
    pub format_version: u16,
    pub source: GenerationRepairExtentSourceIdentity,
    pub source_file_ordinal: u64,
    pub relative_path: String,
    pub file: GenerationRepairFileIdentity,
    pub member: GenerationRepairExtentMember,
    pub offset: u64,
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaves: Option<LeafRange>,
    pub request_digest: Digest,
}

impl GenerationRepairExtentIdentity {
    pub fn whole(
        source: GenerationRepairExtentSourceIdentity,
        source_file_ordinal: u64,
        relative_path: impl Into<String>,
        file: GenerationRepairFileIdentity,
        member: GenerationRepairExtentMember,
    ) -> Result<Self> {
        source.validate()?;
        file.validate().map_err(map_invalid)?;
        let bytes = member_bytes(&file, member)?;
        let mut identity = Self {
            format_version: GENERATION_REPAIR_EXTENT_FORMAT_VERSION,
            source,
            source_file_ordinal,
            relative_path: relative_path.into(),
            file,
            member,
            offset: 0,
            bytes,
            leaves: None,
            request_digest: Digest::blake3(b"pending-generation-repair-extent"),
        };
        identity.request_digest = identity.canonical_digest();
        identity.validate()?;
        Ok(identity)
    }

    pub fn merkle_range(
        source: GenerationRepairExtentSourceIdentity,
        source_file_ordinal: u64,
        relative_path: impl Into<String>,
        file: GenerationRepairFileIdentity,
        leaves: LeafRange,
    ) -> Result<Self> {
        source.validate()?;
        file.validate().map_err(map_invalid)?;
        let tree = file
            .merkle
            .as_ref()
            .ok_or_else(|| invalid("repair extent leaf range requires a Merkle file"))?;
        validate_leaves(&leaves, tree.leaf_count)?;
        let leaf_bytes = u64::from(tree.leaf_bytes);
        let offset = leaves
            .first
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("repair extent offset overflows"))?;
        let unbounded_end = leaves
            .end
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("repair extent end overflows"))?;
        let end = unbounded_end.min(file.bytes);
        let bytes = end
            .checked_sub(offset)
            .ok_or_else(|| invalid("repair extent leaf range exceeds the payload"))?;
        let mut identity = Self {
            format_version: GENERATION_REPAIR_EXTENT_FORMAT_VERSION,
            source,
            source_file_ordinal,
            relative_path: relative_path.into(),
            file,
            member: GenerationRepairExtentMember::Payload,
            offset,
            bytes,
            leaves: Some(leaves),
            request_digest: Digest::blake3(b"pending-generation-repair-extent"),
        };
        identity.request_digest = identity.canonical_digest();
        identity.validate()?;
        Ok(identity)
    }

    pub fn validate(&self) -> Result<()> {
        self.source.validate()?;
        self.file.validate().map_err(map_invalid)?;
        validate_path(&self.relative_path).map_err(map_invalid)?;
        validate_digest(&self.request_digest, "repair extent request").map_err(map_invalid)?;
        if self.format_version != GENERATION_REPAIR_EXTENT_FORMAT_VERSION {
            return Err(invalid("repair extent format version is unsupported"));
        }
        let member_bytes = member_bytes(&self.file, self.member)?;
        let end = self
            .offset
            .checked_add(self.bytes)
            .ok_or_else(|| limit("repair extent byte range overflows"))?;
        if end > member_bytes {
            return Err(invalid("repair extent byte range exceeds its member"));
        }
        match (&self.member, &self.leaves) {
            (GenerationRepairExtentMember::Payload, None)
            | (GenerationRepairExtentMember::Sidecar, None)
                if self.offset == 0 && self.bytes == member_bytes => {}
            (GenerationRepairExtentMember::Payload, Some(leaves)) => {
                self.validate_merkle_range(leaves)?;
            }
            (GenerationRepairExtentMember::Sidecar, Some(_)) => {
                return Err(invalid("repair sidecar extent cannot carry a leaf range"));
            }
            _ => return Err(invalid("repair whole-member extent is not canonical")),
        }
        if self.request_digest != self.canonical_digest() {
            return Err(invalid("repair extent request digest is invalid"));
        }
        Ok(())
    }

    pub fn member_bytes(&self) -> Result<u64> {
        member_bytes(&self.file, self.member)
    }

    pub fn member_digest(&self) -> Result<&Digest> {
        member_digest(&self.file, self.member)
    }

    pub fn is_whole_member(&self) -> bool {
        self.leaves.is_none()
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-generation-repair-extent-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        update_digest(&mut hasher, &self.source.execution_digest);
        update_digest(&mut hasher, &self.source.generation_digest);
        update_digest(&mut hasher, &self.source.receiver_state_digest);
        hasher.update(&self.source_file_ordinal.to_be_bytes());
        update_bytes(&mut hasher, self.relative_path.as_bytes());
        hasher.update(&self.file.bytes.to_be_bytes());
        update_digest(&mut hasher, &self.file.file_digest);
        match &self.file.merkle {
            None => {
                hasher.update(&[0]);
            }
            Some(tree) => {
                hasher.update(&[1]);
                hasher.update(&tree.algorithm.id.to_be_bytes());
                hasher.update(&tree.algorithm.version.to_be_bytes());
                update_digest(&mut hasher, &tree.algorithm_config_digest);
                hasher.update(&tree.leaf_bytes.to_be_bytes());
                hasher.update(&tree.leaf_count.to_be_bytes());
                update_digest(&mut hasher, &tree.root_digest);
                hasher.update(&tree.sidecar_bytes.to_be_bytes());
                update_digest(&mut hasher, &tree.sidecar_digest);
            }
        }
        hasher.update(&[match self.member {
            GenerationRepairExtentMember::Payload => 1,
            GenerationRepairExtentMember::Sidecar => 2,
        }]);
        hasher.update(&self.offset.to_be_bytes());
        hasher.update(&self.bytes.to_be_bytes());
        match &self.leaves {
            None => {
                hasher.update(&[0]);
            }
            Some(leaves) => {
                hasher.update(&[1]);
                hasher.update(&leaves.first.to_be_bytes());
                hasher.update(&leaves.end.to_be_bytes());
            }
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    fn validate_merkle_range(&self, leaves: &LeafRange) -> Result<()> {
        let tree = self
            .file
            .merkle
            .as_ref()
            .ok_or_else(|| invalid("repair extent leaf range requires a Merkle file"))?;
        validate_leaves(leaves, tree.leaf_count)?;
        let leaf_bytes = u64::from(tree.leaf_bytes);
        let expected_offset = leaves
            .first
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("repair extent offset overflows"))?;
        let expected_end = leaves
            .end
            .checked_mul(leaf_bytes)
            .ok_or_else(|| limit("repair extent end overflows"))?
            .min(self.file.bytes);
        let expected_bytes = expected_end
            .checked_sub(expected_offset)
            .ok_or_else(|| invalid("repair extent leaf range exceeds the payload"))?;
        if self.file.bytes == 0
            || self.offset != expected_offset
            || self.bytes != expected_bytes
            || self.bytes == 0
            || self.bytes >= self.file.bytes
        {
            return Err(invalid("repair extent leaf byte range is not canonical"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationRepairExtentRequest {
    pub identity: GenerationRepairExtentIdentity,
    pub deadline: Deadline,
    pub maximum_response_header_bytes: u64,
    pub maximum_response_body_bytes: u64,
}

impl GenerationRepairExtentRequest {
    pub fn new(
        identity: GenerationRepairExtentIdentity,
        deadline: Deadline,
        maximum_response_header_bytes: u64,
    ) -> Result<Self> {
        let maximum_response_body_bytes = identity.bytes;
        let request = Self {
            identity,
            deadline,
            maximum_response_header_bytes,
            maximum_response_body_bytes,
        };
        request.validate()?;
        Ok(request)
    }

    pub fn validate(&self) -> Result<()> {
        self.deadline.check()?;
        self.identity.validate()?;
        if self.maximum_response_header_bytes == 0
            || self.maximum_response_body_bytes != self.identity.bytes
        {
            return Err(invalid("repair extent response bounds are not canonical"));
        }
        Ok(())
    }
}

pub type GenerationRepairExtentReader = Box<dyn Read + Send>;

pub struct GenerationRepairExtentResponse {
    identity: GenerationRepairExtentIdentity,
    declared_bytes: u64,
    declared_digest: Digest,
    transfer: GenerationRepairTransferReceipt,
    reader: GenerationRepairExtentReader,
}

impl fmt::Debug for GenerationRepairExtentResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GenerationRepairExtentResponse")
            .field("identity", &self.identity)
            .field("declared_bytes", &self.declared_bytes)
            .field("declared_digest", &self.declared_digest)
            .field("transfer", &self.transfer)
            .finish_non_exhaustive()
    }
}

impl GenerationRepairExtentResponse {
    pub fn new_logical(
        identity: GenerationRepairExtentIdentity,
        declared_bytes: u64,
        declared_digest: Digest,
        reader: GenerationRepairExtentReader,
    ) -> Self {
        Self {
            identity,
            declared_bytes,
            declared_digest,
            transfer: GenerationRepairTransferReceipt::logical(declared_bytes),
            reader,
        }
    }

    pub fn new_http_application(
        identity: GenerationRepairExtentIdentity,
        declared_bytes: u64,
        declared_digest: Digest,
        request_header_bytes: u64,
        request_body_bytes: u64,
        response_header_bytes: u64,
        reader: GenerationRepairExtentReader,
    ) -> Result<Self> {
        let transfer = GenerationRepairTransferReceipt::http_application(
            request_header_bytes,
            request_body_bytes,
            response_header_bytes,
            declared_bytes,
        )?;
        Ok(Self {
            identity,
            declared_bytes,
            declared_digest,
            transfer,
            reader,
        })
    }

    pub const fn transfer_receipt(&self) -> GenerationRepairTransferReceipt {
        self.transfer
    }

    pub fn into_validated(
        self,
        request: &GenerationRepairExtentRequest,
    ) -> Result<ValidatedGenerationRepairExtent> {
        request.validate()?;
        self.transfer.validate()?;
        validate_digest(&self.declared_digest, "repair extent response").map_err(protocol_input)?;
        if self.identity != request.identity
            || self.declared_bytes != request.identity.bytes
            || self.declared_bytes > request.maximum_response_body_bytes
            || self.transfer.response_body_bytes != self.declared_bytes
            || self.transfer.response_header_bytes > request.maximum_response_header_bytes
        {
            return Err(protocol("repair extent response identity or bounds differ"));
        }
        if request.identity.is_whole_member()
            && &self.declared_digest != request.identity.member_digest()?
        {
            return Err(protocol(
                "repair whole-member response digest differs from its identity",
            ));
        }
        request.deadline.check()?;
        Ok(ValidatedGenerationRepairExtent {
            declared_digest: self.declared_digest,
            reader: self.reader,
        })
    }
}

pub struct ValidatedGenerationRepairExtent {
    declared_digest: Digest,
    reader: GenerationRepairExtentReader,
}

impl fmt::Debug for ValidatedGenerationRepairExtent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedGenerationRepairExtent")
            .field("declared_digest", &self.declared_digest)
            .finish_non_exhaustive()
    }
}

impl ValidatedGenerationRepairExtent {
    pub fn declared_digest(&self) -> &Digest {
        &self.declared_digest
    }

    pub fn into_reader(self) -> GenerationRepairExtentReader {
        self.reader
    }

    #[cfg(test)]
    pub(super) fn for_test(declared_digest: Digest, reader: GenerationRepairExtentReader) -> Self {
        Self {
            declared_digest,
            reader,
        }
    }
}

pub trait GenerationRepairExtentSource: Send + Sync + fmt::Debug {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> Result<GenerationRepairExtentResponse>;
}

/// Complete transport-neutral source used by managed repair orchestration.
/// Manifest discovery and every later extent must refer to the same authority.
pub trait GenerationRepairSource: GenerationRepairExtentSource {
    fn current_manifest(&self, deadline: Deadline) -> Result<GenerationRepairManifestResponse>;

    fn source_configuration_digest(&self) -> Option<Digest> {
        None
    }
}

fn member_bytes(
    file: &GenerationRepairFileIdentity,
    member: GenerationRepairExtentMember,
) -> Result<u64> {
    match member {
        GenerationRepairExtentMember::Payload => Ok(file.bytes),
        GenerationRepairExtentMember::Sidecar => file
            .merkle
            .as_ref()
            .map(|tree| tree.sidecar_bytes)
            .ok_or_else(|| invalid("repair flat file has no sidecar member")),
    }
}

fn member_digest(
    file: &GenerationRepairFileIdentity,
    member: GenerationRepairExtentMember,
) -> Result<&Digest> {
    match member {
        GenerationRepairExtentMember::Payload => Ok(&file.file_digest),
        GenerationRepairExtentMember::Sidecar => file
            .merkle
            .as_ref()
            .map(|tree| &tree.sidecar_digest)
            .ok_or_else(|| invalid("repair flat file has no sidecar member")),
    }
}

fn validate_leaves(leaves: &LeafRange, leaf_count: u64) -> Result<()> {
    if leaves.first >= leaves.end || leaves.end > leaf_count {
        return Err(invalid("repair extent leaf range is invalid"));
    }
    Ok(())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_bytes(hasher, digest.algorithm.as_bytes());
    update_bytes(hasher, digest.value.as_bytes());
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn map_invalid(value: StableError) -> StableError {
    invalid(format!("repair extent identity is invalid: {value}"))
}

fn protocol_input(value: StableError) -> StableError {
    protocol(format!("repair extent response is invalid: {value}"))
}

fn invalid(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SOURCE_INVALID", message)
}

fn protocol(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SOURCE_PROTOCOL", message)
}

fn limit(message: impl Into<String>) -> StableError {
    error("REPLICA_REPAIR_SOURCE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::{io::Cursor, time::Duration};

    use cognivium_integrity_tree::AlgorithmKey;

    use super::*;
    use crate::GenerationRepairMerkleIdentity;

    fn source_identity() -> GenerationRepairExtentSourceIdentity {
        GenerationRepairExtentSourceIdentity::new(
            Digest::blake3(b"extent-execution"),
            Digest::blake3(b"extent-generation"),
            Digest::blake3(b"extent-receiver"),
        )
        .unwrap()
    }

    fn merkle_file() -> GenerationRepairFileIdentity {
        GenerationRepairFileIdentity {
            bytes: 2 * 64 * 1024 + 17,
            file_digest: Digest::blake3(b"extent-payload"),
            merkle: Some(GenerationRepairMerkleIdentity {
                algorithm: AlgorithmKey { id: 1, version: 1 },
                algorithm_config_digest: Digest::blake3(b"extent-configuration"),
                leaf_bytes: 64 * 1024,
                leaf_count: 3,
                root_digest: Digest::blake3(b"extent-root"),
                sidecar_bytes: 480,
                sidecar_digest: Digest::blake3(b"extent-sidecar"),
            }),
        }
    }

    #[test]
    fn whole_and_range_identities_are_canonical_and_stable() {
        let file = merkle_file();
        let whole = GenerationRepairExtentIdentity::whole(
            source_identity(),
            7,
            "database/data.bin",
            file.clone(),
            GenerationRepairExtentMember::Payload,
        )
        .unwrap();
        assert_eq!(whole.offset, 0);
        assert_eq!(whole.bytes, file.bytes);
        assert!(whole.leaves.is_none());
        assert_eq!(
            whole.request_digest.value,
            "9e28ece3d5995f7a7429ff8d8ad5f26e41f0769a0aa3b0d7a9d77371e39261af"
        );

        let range = GenerationRepairExtentIdentity::merkle_range(
            source_identity(),
            7,
            "database/data.bin",
            file.clone(),
            LeafRange { first: 1, end: 3 },
        )
        .unwrap();
        assert_eq!(range.offset, 64 * 1024);
        assert_eq!(range.bytes, 64 * 1024 + 17);
        assert_eq!(range.member_digest().unwrap(), &file.file_digest);
        assert_eq!(
            range.request_digest.value,
            "c407ebe9745a61f8e0eb4674896ef955b563971a05b85e755d2208ded8f4d0d5"
        );
        let encoded = serde_json::to_vec(&range).unwrap();
        let decoded: GenerationRepairExtentIdentity = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, range);
        decoded.validate().unwrap();
    }

    #[test]
    fn sidecar_and_empty_payload_whole_requests_are_explicit() {
        let file = merkle_file();
        let sidecar = GenerationRepairExtentIdentity::whole(
            source_identity(),
            7,
            "database/data.bin",
            file.clone(),
            GenerationRepairExtentMember::Sidecar,
        )
        .unwrap();
        assert_eq!(sidecar.bytes, 480);
        assert_eq!(
            sidecar.member_digest().unwrap(),
            &file.merkle.unwrap().sidecar_digest
        );

        let empty = GenerationRepairFileIdentity {
            bytes: 0,
            file_digest: Digest::blake3(b""),
            merkle: None,
        };
        let identity = GenerationRepairExtentIdentity::whole(
            source_identity(),
            8,
            "database/empty",
            empty,
            GenerationRepairExtentMember::Payload,
        )
        .unwrap();
        let request = GenerationRepairExtentRequest::new(
            identity,
            Deadline::after(Duration::from_secs(1)),
            4096,
        )
        .unwrap();
        assert_eq!(request.maximum_response_body_bytes, 0);
    }

    #[test]
    fn resigned_noncanonical_ranges_and_sidecar_leaves_fail_closed() {
        let mut range = GenerationRepairExtentIdentity::merkle_range(
            source_identity(),
            7,
            "database/data.bin",
            merkle_file(),
            LeafRange { first: 1, end: 2 },
        )
        .unwrap();
        range.offset += 1;
        range.request_digest = range.canonical_digest();
        assert_eq!(
            range.validate().unwrap_err().code,
            "REPLICA_REPAIR_SOURCE_INVALID"
        );

        let mut sidecar = GenerationRepairExtentIdentity::whole(
            source_identity(),
            7,
            "database/data.bin",
            merkle_file(),
            GenerationRepairExtentMember::Sidecar,
        )
        .unwrap();
        sidecar.leaves = Some(LeafRange { first: 0, end: 1 });
        sidecar.request_digest = sidecar.canonical_digest();
        assert_eq!(
            sidecar.validate().unwrap_err().code,
            "REPLICA_REPAIR_SOURCE_INVALID"
        );
    }

    #[test]
    fn response_validation_rejects_drift_before_exposing_reader() {
        let identity = GenerationRepairExtentIdentity::whole(
            source_identity(),
            7,
            "database/data.bin",
            merkle_file(),
            GenerationRepairExtentMember::Payload,
        )
        .unwrap();
        let request = GenerationRepairExtentRequest::new(
            identity.clone(),
            Deadline::after(Duration::from_secs(1)),
            1024,
        )
        .unwrap();
        let body = vec![0_u8; 1];

        let wrong_length = GenerationRepairExtentResponse::new_logical(
            identity.clone(),
            identity.bytes - 1,
            identity.file.file_digest.clone(),
            Box::new(Cursor::new(body.clone())),
        );
        assert_eq!(
            wrong_length.into_validated(&request).unwrap_err().code,
            "REPLICA_REPAIR_SOURCE_PROTOCOL"
        );

        let wrong_digest = GenerationRepairExtentResponse::new_logical(
            identity.clone(),
            identity.bytes,
            Digest::blake3(b"wrong"),
            Box::new(Cursor::new(body.clone())),
        );
        assert_eq!(
            wrong_digest.into_validated(&request).unwrap_err().code,
            "REPLICA_REPAIR_SOURCE_PROTOCOL"
        );

        let excessive_headers = GenerationRepairExtentResponse::new_http_application(
            identity.clone(),
            identity.bytes,
            identity.file.file_digest.clone(),
            64,
            1,
            1025,
            Box::new(Cursor::new(body)),
        )
        .unwrap();
        assert_eq!(
            excessive_headers.into_validated(&request).unwrap_err().code,
            "REPLICA_REPAIR_SOURCE_PROTOCOL"
        );
    }

    #[test]
    fn transfer_receipts_separate_logical_and_http_application_layers() {
        let logical = GenerationRepairTransferReceipt::logical(4096);
        logical.validate().unwrap();
        assert_eq!(logical.layer, GenerationRepairTransferLayer::Logical);
        assert_eq!(logical.request_header_bytes, 0);
        assert_eq!(logical.request_body_bytes, 0);
        assert_eq!(logical.response_header_bytes, 0);

        let http = GenerationRepairTransferReceipt::http_application(257, 173, 521, 4096).unwrap();
        assert_eq!(http.layer, GenerationRepairTransferLayer::HttpApplication);
        assert_eq!(http.request_header_bytes, 257);
        assert_eq!(http.request_body_bytes, 173);
        assert_eq!(http.response_header_bytes, 521);
        assert_eq!(http.response_body_bytes, 4096);
        let encoded = serde_json::to_vec(&http).unwrap();
        assert_eq!(
            serde_json::from_slice::<GenerationRepairTransferReceipt>(&encoded).unwrap(),
            http
        );
        let mut legacy = http;
        legacy.format_version = LEGACY_GENERATION_REPAIR_TRANSFER_FORMAT_VERSION;
        legacy.request_header_bytes = 0;
        let mut legacy_json = serde_json::to_value(legacy).unwrap();
        legacy_json
            .as_object_mut()
            .unwrap()
            .remove("request_header_bytes");
        let legacy: GenerationRepairTransferReceipt = serde_json::from_value(legacy_json).unwrap();
        legacy.validate().unwrap();

        let mut unsupported = http;
        unsupported.format_version = GENERATION_REPAIR_TRANSFER_FORMAT_VERSION + 1;
        assert!(unsupported.validate().is_err());
        let mut legacy_with_new_evidence = http;
        legacy_with_new_evidence.format_version = LEGACY_GENERATION_REPAIR_TRANSFER_FORMAT_VERSION;
        assert!(legacy_with_new_evidence.validate().is_err());
        let mut missing_v2_request_headers = http;
        missing_v2_request_headers.request_header_bytes = 0;
        assert!(missing_v2_request_headers.validate().is_err());

        let mut invalid_logical = logical;
        invalid_logical.response_header_bytes = 1;
        assert_eq!(
            invalid_logical.validate().unwrap_err().code,
            "REPLICA_REPAIR_SOURCE_PROTOCOL"
        );
        assert!(GenerationRepairTransferReceipt::http_application(0, 0, 1, 1).is_err());
    }

    #[test]
    fn http_extent_response_retains_application_request_evidence() {
        let identity = GenerationRepairExtentIdentity::whole(
            source_identity(),
            7,
            "database/data.bin",
            merkle_file(),
            GenerationRepairExtentMember::Payload,
        )
        .unwrap();
        let response = GenerationRepairExtentResponse::new_http_application(
            identity.clone(),
            identity.bytes,
            identity.file.file_digest.clone(),
            257,
            173,
            521,
            Box::new(Cursor::new(Vec::<u8>::new())),
        )
        .unwrap();
        assert_eq!(
            response.transfer_receipt(),
            GenerationRepairTransferReceipt::http_application(257, 173, 521, identity.bytes)
                .unwrap()
        );
    }

    #[derive(Debug)]
    struct LocalSource;

    impl GenerationRepairExtentSource for LocalSource {
        fn open_extent(
            &self,
            request: &GenerationRepairExtentRequest,
        ) -> Result<GenerationRepairExtentResponse> {
            Ok(GenerationRepairExtentResponse::new_logical(
                request.identity.clone(),
                request.identity.bytes,
                request.identity.member_digest()?.clone(),
                Box::new(Cursor::new(Vec::<u8>::new())),
            ))
        }
    }

    #[test]
    fn source_contract_is_object_safe() {
        let source: Box<dyn GenerationRepairExtentSource> = Box::new(LocalSource);
        let identity = GenerationRepairExtentIdentity::whole(
            source_identity(),
            8,
            "database/empty",
            GenerationRepairFileIdentity {
                bytes: 0,
                file_digest: Digest::blake3(b""),
                merkle: None,
            },
            GenerationRepairExtentMember::Payload,
        )
        .unwrap();
        let request = GenerationRepairExtentRequest::new(
            identity,
            Deadline::after(Duration::from_secs(1)),
            4096,
        )
        .unwrap();
        source
            .open_extent(&request)
            .unwrap()
            .into_validated(&request)
            .unwrap();
    }
}
