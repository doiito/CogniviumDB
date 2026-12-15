use super::*;
use cognivium_storage_api::SnapshotRow;

pub(super) const IDENTITY_BYTES: usize = 68;
const COVERAGE_BYTES: usize = 88;
const TYPE_URL: &str = "cognivium.object.security_identity.v1";
const COVERAGE_TYPE: &str = "cognivium.object.security_identity_coverage.v1";
const MAGIC: &[u8; 8] = b"CGOID001";
const COVERAGE_MAGIC: &[u8; 8] = b"CGOIC001";

fn kind_code(kind: ObjectKind) -> Result<u8> {
    Ok(match kind {
        ObjectKind::Claim => 1,
        ObjectKind::Evidence => 2,
        ObjectKind::Observation => 3,
        ObjectKind::Resource => 4,
        ObjectKind::Entity => 5,
        ObjectKind::Artifact => 6,
        ObjectKind::Chunk => 7,
        ObjectKind::Memory => 8,
        ObjectKind::Relationship => 9,
        ObjectKind::Provenance => 10,
        ObjectKind::ExecutionReceipt => 11,
        ObjectKind::SecurityPolicy => {
            return Err(Error::InvalidInput(
                "policy is not a business identity".into(),
            ));
        }
    })
}

pub(in crate::engine) fn key_digest(tenant: &str, kind: ObjectKind, id: &str) -> Result<[u8; 32]> {
    if tenant.is_empty() || id.is_empty() {
        return Err(Error::InvalidInput(
            "security identity requires tenant and ID".into(),
        ));
    }
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.object.security-identity.key.v1\0");
    hash.update(&[kind_code(kind)?]);
    for value in [tenant, id] {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    Ok(*hash.finalize().as_bytes())
}

pub(super) fn key(digest: [u8; 32]) -> ResourceId {
    ResourceId::parse(format!(
        "system:security-identity:1:{}",
        blake3::Hash::from_bytes(digest).to_hex()
    ))
    .expect("fixed security identity key")
}

pub(super) fn mutation(tenant: &str, id: &str, identity: ObjectIdentity) -> Result<Mutation> {
    let digest = key_digest(tenant, identity.kind, id)?;
    validate_stamp(identity)?;
    let mut bytes = vec![0; IDENTITY_BYTES];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10] = kind_code(identity.kind)?;
    bytes[11] = u8::from(identity.deleted);
    bytes[16..48].copy_from_slice(&digest);
    bytes[48..56].copy_from_slice(&identity.version.to_le_bytes());
    bytes[56..64].copy_from_slice(&identity.commit_seq.to_le_bytes());
    let crc = cognivium_common::checksum::hash(&bytes[..64]);
    bytes[64..].copy_from_slice(&crc.to_le_bytes());
    Ok(put(key(digest), TYPE_URL, bytes))
}

pub(super) fn decode(
    row: &SnapshotRow,
    digest: [u8; 32],
    kind: ObjectKind,
    head: u64,
) -> Result<ObjectIdentity> {
    let bytes = &row.payload;
    if bytes.len() != IDENTITY_BYTES
        || &bytes[..8] != MAGIC
        || bytes[8..10] != 1_u16.to_le_bytes()
        || bytes[10] != kind_code(kind)?
        || bytes[11] > 1
        || bytes[12..16] != [0; 4]
        || bytes[16..48] != digest
        || cognivium_common::checksum::hash(&bytes[..64])
            != u32::from_le_bytes(bytes[64..68].try_into().expect("fixed CRC"))
        || row.resource_id != key(digest)
        || row.schema_version != 1
        || row.type_url != TYPE_URL
    {
        return Err(corrupt_message(
            "security identity envelope or binding is invalid",
        ));
    }
    let identity = ObjectIdentity {
        kind,
        version: u64::from_le_bytes(bytes[48..56].try_into().expect("fixed version")),
        commit_seq: u64::from_le_bytes(bytes[56..64].try_into().expect("fixed commit")),
        deleted: bytes[11] == 1,
    };
    if identity.version == 0
        || identity.commit_seq == 0
        || identity.commit_seq > head
        || row.commit_seq.0 != identity.commit_seq
    {
        return Err(corrupt_message("security identity version is invalid"));
    }
    validate_stamp(identity)?;
    Ok(identity)
}

fn validate_stamp(value: ObjectIdentity) -> Result<()> {
    let version_valid = match value.kind {
        ObjectKind::Claim | ObjectKind::Observation | ObjectKind::Relationship => {
            value.version == value.commit_seq
        }
        ObjectKind::Evidence | ObjectKind::Provenance | ObjectKind::ExecutionReceipt => {
            value.version == 1
        }
        ObjectKind::Resource
        | ObjectKind::Entity
        | ObjectKind::Artifact
        | ObjectKind::Chunk
        | ObjectKind::Memory => true,
        ObjectKind::SecurityPolicy => false,
    };
    let tombstone_valid = !value.deleted
        || matches!(
            value.kind,
            ObjectKind::Resource
                | ObjectKind::Entity
                | ObjectKind::Artifact
                | ObjectKind::Chunk
                | ObjectKind::Memory
        );
    if value.version == 0
        || value.commit_seq == 0
        || value.version > value.commit_seq
        || !version_valid
        || !tombstone_valid
    {
        return Err(corrupt_message(
            "security identity kind/version contract is invalid",
        ));
    }
    Ok(())
}

fn coverage_key(head: u64) -> ResourceId {
    ResourceId::parse(format!("system:security-identity:1:coverage:{head:020}"))
        .expect("fixed security identity coverage key")
}

fn contract_digest() -> [u8; 32] {
    *blake3::hash(b"cognivium.object.security-identity.contract.v1\0claim=1;evidence=2;observation=3;resource=4;entity=5;artifact=6;chunk=7;memory=8;relationship=9;provenance=10;execution_receipt=11;latest-kind-occurrence;resource-memory-version;mutable-commit-version;immutable-one;68-le-crc32").as_bytes()
}

pub(in crate::engine::authority) fn coverage_mutation(
    head: u64,
    source: [u8; 32],
) -> Result<Mutation> {
    if head == 0 || source == [0; 32] {
        return Err(corrupt_message("invalid identity coverage source"));
    }
    let mut bytes = vec![0; COVERAGE_BYTES];
    bytes[..8].copy_from_slice(COVERAGE_MAGIC);
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&1_u16.to_le_bytes());
    bytes[12..20].copy_from_slice(&head.to_le_bytes());
    bytes[20..52].copy_from_slice(&contract_digest());
    bytes[52..84].copy_from_slice(&source);
    let crc = cognivium_common::checksum::hash(&bytes[..84]);
    bytes[84..88].copy_from_slice(&crc.to_le_bytes());
    Ok(put(coverage_key(head), COVERAGE_TYPE, bytes))
}

fn coverage_source(row: &SnapshotRow, head: u64) -> Result<[u8; 32]> {
    let bytes = &row.payload;
    if bytes.len() != COVERAGE_BYTES
        || &bytes[..8] != COVERAGE_MAGIC
        || bytes[8..10] != 1_u16.to_le_bytes()
        || bytes[10..12] != 1_u16.to_le_bytes()
        || bytes[12..20] != head.to_le_bytes()
        || bytes[20..52] != contract_digest()
        || bytes[52..84] == [0; 32]
        || cognivium_common::checksum::hash(&bytes[..84])
            != u32::from_le_bytes(bytes[84..88].try_into().expect("fixed coverage CRC"))
        || row.resource_id != coverage_key(head)
        || row.commit_seq.0 != head
        || row.schema_version != 1
        || row.type_url != COVERAGE_TYPE
        || head == 0
    {
        return Err(corrupt_message("security identity coverage is invalid"));
    }
    Ok(bytes[52..84].try_into().expect("fixed coverage source"))
}

fn bounded_row(
    snapshot: &dyn SnapshotReader,
    key: &ResourceId,
    deadline: Deadline,
) -> Result<Option<SnapshotRow>> {
    snapshot
        .get_row_with_payload_limit(
            key,
            COVERAGE_BYTES,
            PointBatchOptions {
                deadline: Some(deadline),
                observer: None,
            },
        )
        .map_err(read::authority_read_error)
}

pub(super) fn validate_snapshot_coverage(
    snapshot: &dyn SnapshotReader,
    head: u64,
    deadline: Deadline,
) -> Result<[u8; 32]> {
    let row = bounded_row(snapshot, &coverage_key(head), deadline)?
        .ok_or_else(|| corrupt_message("security identity migration is incomplete"))?;
    let source = coverage_source(&row, head)?;
    let original = bounded_row(snapshot, &coverage_v2_key(head), deadline)?
        .ok_or_else(|| corrupt_message("authority source coverage is missing"))?;
    if validate_coverage_row(&original, head)?.source_digest != source {
        return Err(corrupt_message(
            "security identity and authority sources disagree",
        ));
    }
    deadline.check().map_err(read::authority_read_error)?;
    Ok(source)
}

pub(in crate::engine::authority) fn needs_migration(
    snapshot: &dyn SnapshotReader,
    head: u64,
) -> Result<bool> {
    let deadline = Deadline::after(Duration::from_secs(30));
    match bounded_row(snapshot, &coverage_key(head), deadline)? {
        None => Ok(true),
        Some(row) => {
            coverage_source(&row, head)?;
            Ok(false)
        }
    }
}

pub(in crate::engine::authority) fn validate_coverage(
    snapshot: &dyn SnapshotReader,
    head: u64,
    source: [u8; 32],
) -> Result<()> {
    if validate_snapshot_coverage(snapshot, head, Deadline::after(Duration::from_secs(30)))?
        != source
    {
        return Err(corrupt_message(
            "security identity source differs from recovery proof",
        ));
    }
    Ok(())
}
