use super::*;
use cognivium_common::checksum;
use serde::{Deserialize, de::DeserializeOwned};

const COVERAGE_V2_MAGIC: &[u8; 8] = b"CGOPCV02";
const COVERAGE_V3_MAGIC: &[u8; 8] = b"CGOPCV03";
const COVERAGE_V2_BYTES: usize = 88;
const COVERAGE_V2_CRC_OFFSET: usize = 84;
const SOURCE_DIGEST_CONTEXT: &[u8] = b"cognivium.projection.source.v2\0";
const DOMAIN_DIGEST_CONTEXT: &[u8] = b"cognivium.projection.domains.v2\0";
const OBJECT_KEY_PREFIX: &str = "system:object:1:";
const IDENTITY_DIGEST_HEX_BYTES: usize = 64;
const DOMAIN_CONTRACT: &[(&str, &str, u32, &str)] = &[
    ("resource", "cognivium.object.resource.v1", 1, "interval"),
    ("claim", "cognivium.object.claim.v1", 1, "interval"),
    (
        "observation",
        "cognivium.object.observation.v1",
        1,
        "interval",
    ),
    ("evidence", "cognivium.object.evidence.v1", 1, "immutable"),
    ("closure", "cognivium.object.closure.v1", 1, "immutable"),
];
const DOMAIN_CONTRACT_V3: &[(&str, &str, u32, &str)] = &[
    ("resource", "cognivium.object.resource.v1", 1, "interval"),
    ("claim", "cognivium.object.claim.v1", 1, "interval"),
    (
        "observation",
        "cognivium.object.observation.v1",
        1,
        "interval",
    ),
    ("evidence", "cognivium.object.evidence.v1", 1, "immutable"),
    ("closure", "cognivium.object.closure.v1", 1, "immutable"),
    ("memory", "cognivium.object.memory.v1", 1, "interval"),
];

pub(super) fn coverage_key(head: u64) -> ResourceId {
    ResourceId::parse(format!("system:object-projection:1:coverage:{head:020}"))
        .expect("fixed-size internal coverage key")
}

pub(super) fn coverage_v2_key(head: u64) -> ResourceId {
    ResourceId::parse(format!("system:object-projection:2:coverage:{head:020}"))
        .expect("fixed-size internal coverage key")
}

pub(super) fn coverage_v3_key(head: u64) -> ResourceId {
    ResourceId::parse(format!("system:object-projection:3:coverage:{head:020}"))
        .expect("fixed-size internal coverage key")
}

pub(super) fn json_corruption(error: serde_json::Error) -> Error {
    corrupt_message(format!("invalid authority JSON: {error}"))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Coverage {
    pub(super) version: u32,
    pub(super) head: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CoverageV2 {
    pub(super) head: u64,
    pub(super) domains_digest: [u8; 32],
    pub(super) source_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CoverageV3 {
    pub(super) head: u64,
    pub(super) domains_digest: [u8; 32],
    pub(super) source_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct ProjectionSourceDigest {
    head: u64,
    digest: [u8; 32],
}

impl ProjectionSourceDigest {
    pub(in crate::engine) fn empty() -> Self {
        Self {
            head: 0,
            digest: *blake3::hash(SOURCE_DIGEST_CONTEXT).as_bytes(),
        }
    }

    pub(in crate::engine) fn resume(head: u64, digest: [u8; 32]) -> Self {
        Self { head, digest }
    }

    pub(in crate::engine) fn append_digest(
        &mut self,
        seq: u64,
        record_digest: [u8; 32],
    ) -> Result<()> {
        let expected = self
            .head
            .checked_add(1)
            .ok_or_else(|| corrupt_message("projection source sequence exhausted"))?;
        if seq != expected {
            return Err(corrupt_message(format!(
                "projection source sequence mismatch: expected {expected}, got {seq}"
            )));
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(SOURCE_DIGEST_CONTEXT);
        hasher.update(&self.digest);
        hasher.update(&seq.to_le_bytes());
        hasher.update(&record_digest);
        self.digest = *hasher.finalize().as_bytes();
        self.head = seq;
        Ok(())
    }

    pub(in crate::engine) fn append_record(&mut self, record: &DurableRecord) -> Result<()> {
        let mut canonical = cognivium_common::stream_io::DigestWriter::default();
        serde_json::to_writer(&mut canonical, record)?;
        let (digest, _) = canonical.finish();
        self.append_digest(record.commit_seq(), digest)
    }

    pub(in crate::engine) const fn head(self) -> u64 {
        self.head
    }

    pub(in crate::engine) const fn digest(self) -> [u8; 32] {
        self.digest
    }
}

pub(super) fn domains_digest() -> [u8; 32] {
    contract_digest(DOMAIN_CONTRACT)
}

pub(super) fn domains_v3_digest() -> [u8; 32] {
    contract_digest(DOMAIN_CONTRACT_V3)
}

fn contract_digest(contract: &[(&str, &str, u32, &str)]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(DOMAIN_DIGEST_CONTEXT);
    for (domain, type_url, schema, lifecycle) in contract {
        for field in [*domain, *type_url, *lifecycle] {
            let length = u32::try_from(field.len()).expect("static domain field fits u32");
            hasher.update(&length.to_le_bytes());
            hasher.update(field.as_bytes());
        }
        hasher.update(&schema.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

pub(super) fn encode_coverage_v2(coverage: CoverageV2) -> Result<Vec<u8>> {
    if coverage.head == 0 || coverage.domains_digest != domains_digest() {
        return Err(corrupt_message(
            "epoch-2 coverage head or domain contract is invalid",
        ));
    }
    let mut bytes = vec![0_u8; COVERAGE_V2_BYTES];
    bytes[..8].copy_from_slice(COVERAGE_V2_MAGIC);
    bytes[8..10].copy_from_slice(&2_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&2_u16.to_le_bytes());
    bytes[12..20].copy_from_slice(&coverage.head.to_le_bytes());
    bytes[20..52].copy_from_slice(&coverage.domains_digest);
    bytes[52..84].copy_from_slice(&coverage.source_digest);
    let crc = checksum::hash(&bytes[..COVERAGE_V2_CRC_OFFSET]);
    bytes[COVERAGE_V2_CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

pub(super) fn decode_coverage_v2(bytes: &[u8]) -> Result<CoverageV2> {
    if bytes.len() != COVERAGE_V2_BYTES
        || &bytes[..8] != COVERAGE_V2_MAGIC
        || u16::from_le_bytes(bytes[8..10].try_into().expect("fixed coverage version")) != 2
        || u16::from_le_bytes(bytes[10..12].try_into().expect("fixed coverage epoch")) != 2
        || checksum::hash(&bytes[..COVERAGE_V2_CRC_OFFSET])
            != u32::from_le_bytes(
                bytes[COVERAGE_V2_CRC_OFFSET..]
                    .try_into()
                    .expect("fixed coverage CRC"),
            )
    {
        return Err(corrupt_message("epoch-2 coverage envelope is corrupt"));
    }
    let coverage = CoverageV2 {
        head: u64::from_le_bytes(bytes[12..20].try_into().expect("fixed coverage head")),
        domains_digest: bytes[20..52]
            .try_into()
            .expect("fixed coverage domain digest"),
        source_digest: bytes[52..84]
            .try_into()
            .expect("fixed coverage source digest"),
    };
    if coverage.head == 0 || coverage.domains_digest != domains_digest() {
        return Err(corrupt_message(
            "epoch-2 coverage head or domain contract is invalid",
        ));
    }
    Ok(coverage)
}

pub(super) fn validate_coverage_row(
    row: &cognivium_storage_api::SnapshotRow,
    expected_head: u64,
) -> Result<CoverageV2> {
    let coverage = decode_coverage_v2(&row.payload)?;
    if coverage.head != expected_head
        || row.resource_id != coverage_v2_key(expected_head)
        || row.commit_seq.0 != expected_head
        || row.schema_version != 1
        || row.type_url != "cognivium.object.coverage.v2"
    {
        return Err(corrupt_message(
            "epoch-2 object projection coverage metadata is invalid",
        ));
    }
    Ok(coverage)
}

pub(super) fn coverage_v2_mutation(head: u64, source_digest: [u8; 32]) -> Result<Mutation> {
    Ok(put(
        coverage_v2_key(head),
        "cognivium.object.coverage.v2",
        encode_coverage_v2(CoverageV2 {
            head,
            domains_digest: domains_digest(),
            source_digest,
        })?,
    ))
}

pub(super) fn encode_coverage_v3(coverage: CoverageV3) -> Result<Vec<u8>> {
    if coverage.head == 0 || coverage.domains_digest != domains_v3_digest() {
        return Err(corrupt_message(
            "epoch-3 coverage head or domain contract is invalid",
        ));
    }
    let mut bytes = vec![0_u8; COVERAGE_V2_BYTES];
    bytes[..8].copy_from_slice(COVERAGE_V3_MAGIC);
    bytes[8..10].copy_from_slice(&3_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&3_u16.to_le_bytes());
    bytes[12..20].copy_from_slice(&coverage.head.to_le_bytes());
    bytes[20..52].copy_from_slice(&coverage.domains_digest);
    bytes[52..84].copy_from_slice(&coverage.source_digest);
    let crc = checksum::hash(&bytes[..COVERAGE_V2_CRC_OFFSET]);
    bytes[COVERAGE_V2_CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

pub(super) fn decode_coverage_v3(bytes: &[u8]) -> Result<CoverageV3> {
    if bytes.len() != COVERAGE_V2_BYTES
        || &bytes[..8] != COVERAGE_V3_MAGIC
        || u16::from_le_bytes(bytes[8..10].try_into().expect("fixed coverage version")) != 3
        || u16::from_le_bytes(bytes[10..12].try_into().expect("fixed coverage epoch")) != 3
        || checksum::hash(&bytes[..COVERAGE_V2_CRC_OFFSET])
            != u32::from_le_bytes(
                bytes[COVERAGE_V2_CRC_OFFSET..]
                    .try_into()
                    .expect("fixed coverage CRC"),
            )
    {
        return Err(corrupt_message("epoch-3 coverage envelope is corrupt"));
    }
    let coverage = CoverageV3 {
        head: u64::from_le_bytes(bytes[12..20].try_into().expect("fixed coverage head")),
        domains_digest: bytes[20..52]
            .try_into()
            .expect("fixed coverage domain digest"),
        source_digest: bytes[52..84]
            .try_into()
            .expect("fixed coverage source digest"),
    };
    if coverage.head == 0 || coverage.domains_digest != domains_v3_digest() {
        return Err(corrupt_message(
            "epoch-3 coverage head or domain contract is invalid",
        ));
    }
    Ok(coverage)
}

pub(super) fn validate_coverage_v3_row(
    row: &cognivium_storage_api::SnapshotRow,
    expected_head: u64,
) -> Result<CoverageV3> {
    let coverage = decode_coverage_v3(&row.payload)?;
    if coverage.head != expected_head
        || row.resource_id != coverage_v3_key(expected_head)
        || row.commit_seq.0 != expected_head
        || row.schema_version != 1
        || row.type_url != "cognivium.object.coverage.v3"
    {
        return Err(corrupt_message(
            "epoch-3 object projection coverage metadata is invalid",
        ));
    }
    Ok(coverage)
}

pub(super) fn coverage_v3_mutation(head: u64, source_digest: [u8; 32]) -> Result<Mutation> {
    Ok(put(
        coverage_v3_key(head),
        "cognivium.object.coverage.v3",
        encode_coverage_v3(CoverageV3 {
            head,
            domains_digest: domains_v3_digest(),
            source_digest,
        })?,
    ))
}

pub(super) trait AuthorityObject: Serialize + DeserializeOwned + Clone {
    const DOMAIN: &'static str;
    const TYPE_URL: &'static str;
    fn id(&self) -> &str;
    fn tenant(&self) -> &str;
    fn system_from(&self) -> u64;
    fn system_to(&self) -> Option<u64>;
    fn set_system_to(&mut self, end: Option<u64>);
    fn pair_fields(&mut self) -> Option<paired::Fields<'_>> {
        None
    }
}

macro_rules! interval_authority_object {
    ($object:ty, $domain:literal, $type_url:literal $(, $pair:ident)?) => {
        impl AuthorityObject for $object {
            const DOMAIN: &'static str = $domain;
            const TYPE_URL: &'static str = $type_url;
            fn id(&self) -> &str {
                &self.id
            }
            fn tenant(&self) -> &str {
                &self.tenant_id
            }
            fn system_from(&self) -> u64 {
                self.system_from
            }
            fn system_to(&self) -> Option<u64> {
                self.system_to
            }
            fn set_system_to(&mut self, end: Option<u64>) {
                self.system_to = end;
            }
            $(fn pair_fields(&mut self) -> Option<paired::Fields<'_>> {
                Some(paired::$pair(self))
            })?
        }
    };
}
interval_authority_object!(ResourceObject, "resource", "cognivium.object.resource.v1");
interval_authority_object!(Claim, "claim", "cognivium.object.claim.v1", claim_fields);
interval_authority_object!(MemoryRecord, "memory", "cognivium.object.memory.v1");

macro_rules! commit_authority_object {
    ($object:ty, $domain:literal, $type_url:literal $(, $pair:ident)?) => {
        impl AuthorityObject for $object {
            const DOMAIN: &'static str = $domain;
            const TYPE_URL: &'static str = $type_url;
            fn id(&self) -> &str {
                &self.id
            }
            fn tenant(&self) -> &str {
                &self.tenant_id
            }
            fn system_from(&self) -> u64 {
                self.commit_seq
            }
            fn system_to(&self) -> Option<u64> {
                None
            }
            fn set_system_to(&mut self, _end: Option<u64>) {}
            $(fn pair_fields(&mut self) -> Option<paired::Fields<'_>> {
                Some(paired::$pair(self))
            })?
        }
    };
}
commit_authority_object!(
    Observation,
    "observation",
    "cognivium.object.observation.v1",
    observation_fields
);
commit_authority_object!(Evidence, "evidence", "cognivium.object.evidence.v1");

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredObject<T> {
    pub(super) version: u32,
    pub(super) object: T,
}

/// Exact fixed envelope emitted by object_mutation for normalized v1 objects.
/// Object byte caps stay separate; callers still validate the decoded size.
pub(in crate::engine) const OBSERVATION_FRAME_BYTES: usize = b"{\"version\":1,\"object\":}".len();

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Closure {
    pub(super) version: u32,
    pub(super) domain: String,
    pub(super) tenant: String,
    pub(super) id: String,
    pub(super) system_from: u64,
    pub(super) system_to: u64,
}

pub(super) fn identity_digest(tenant: &str, id: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.object.identity.v1\0");
    for field in [tenant, id] {
        hasher.update(&(field.len() as u64).to_le_bytes());
        hasher.update(field.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

pub(super) fn object_key<T: AuthorityObject>(tenant: &str, id: &str) -> ResourceId {
    ResourceId::parse(format!(
        "{OBJECT_KEY_PREFIX}{}:{}",
        T::DOMAIN,
        blake3::Hash::from_bytes(identity_digest(tenant, id)).to_hex()
    ))
    .expect("fixed-size internal object key")
}

pub(super) const fn object_key_max_bytes<T: AuthorityObject>() -> usize {
    OBJECT_KEY_PREFIX.len() + T::DOMAIN.len() + 1 + IDENTITY_DIGEST_HEX_BYTES
}

pub(super) fn closure_key<T: AuthorityObject>(object: &T) -> ResourceId {
    ResourceId::parse(format!(
        "system:closed:1:{}:{}:{:020}",
        T::DOMAIN,
        blake3::Hash::from_bytes(identity_digest(object.tenant(), object.id())).to_hex(),
        object.system_from()
    ))
    .expect("fixed-size internal closure key")
}

pub(super) fn put(key: ResourceId, type_url: &str, payload: Vec<u8>) -> Mutation {
    Mutation {
        resource_id: key,
        type_url: type_url.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload,
    }
}

pub(super) fn object_mutation<T: AuthorityObject>(object: &T) -> Result<Mutation> {
    let mut normalized = object.clone();
    normalized.set_system_to(None);
    Ok(put(
        object_key::<T>(object.tenant(), object.id()),
        T::TYPE_URL,
        serde_json::to_vec(&StoredObject {
            version: 1,
            object: normalized,
        })?,
    ))
}

pub(super) fn closure_mutation<T: AuthorityObject>(object: &T, end: u64) -> Result<Mutation> {
    if object.system_from() == 0 || end <= object.system_from() {
        return Err(corrupt_message("object closure has an invalid interval"));
    }
    Ok(put(
        closure_key(object),
        "cognivium.object.closure.v1",
        serde_json::to_vec(&Closure {
            version: 1,
            domain: T::DOMAIN.into(),
            tenant: object.tenant().into(),
            id: object.id().into(),
            system_from: object.system_from(),
            system_to: end,
        })?,
    ))
}

#[cfg(test)]
pub(super) fn coverage_mutation(head: u64) -> Result<Mutation> {
    Ok(put(
        coverage_key(head),
        "cognivium.object.coverage.v1",
        serde_json::to_vec(&Coverage { version: 1, head })?,
    ))
}
