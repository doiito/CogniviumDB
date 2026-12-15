use super::*;
const MAGIC: &[u8; 8] = b"CGSLK001";
const COVERAGE_MAGIC: &[u8; 8] = b"CGSLC001";
const TYPE_URL: &str = "cognivium.object.security_link.v1";
const COVERAGE_TYPE: &str = "cognivium.object.security_link_coverage.v1";
pub(super) fn tenant_key(tenant: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.security-history.tenant.v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    *hash.finalize().as_bytes()
}
pub(super) fn key(tenant_key: [u8; 32], generation: u64) -> ResourceId {
    ResourceId::parse(format!(
        "system:security-link:1:{}:g{generation:016x}",
        blake3::Hash::from_bytes(tenant_key).to_hex()
    ))
    .expect("fixed security link key")
}
pub(super) fn coverage_key() -> ResourceId {
    ResourceId::parse("system:security-link:1:coverage").expect("fixed security coverage key")
}
fn put(key: ResourceId, type_url: &str, payload: Vec<u8>) -> Mutation {
    Mutation {
        resource_id: key,
        type_url: type_url.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload,
    }
}
pub(super) fn bytes(link: SecurityHistoryLink) -> [u8; LINK_BYTES] {
    let mut bytes = [0; LINK_BYTES];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10] = u8::from(link.previous.is_some());
    bytes[16..48].copy_from_slice(&link.tenant_key);
    encode_state(&mut bytes[48..128], link.current);
    if let Some(previous) = link.previous {
        encode_state(&mut bytes[128..208], previous);
    }
    bytes[208..240].copy_from_slice(&link.policy_digest);
    bytes[240..272].copy_from_slice(&link.record_fingerprint);
    let crc = cognivium_common::checksum::hash(&bytes[..272]);
    bytes[272..].copy_from_slice(&crc.to_le_bytes());
    bytes
}
fn encode_state(bytes: &mut [u8], state: SecurityChainState) {
    bytes[..8].copy_from_slice(&state.generation.to_le_bytes());
    bytes[8..16].copy_from_slice(&state.commit_seq.to_le_bytes());
    bytes[16..48].copy_from_slice(&state.digest);
    bytes[48..80].copy_from_slice(&state.labels_root);
}
fn state(bytes: &[u8]) -> SecurityChainState {
    SecurityChainState {
        generation: u64::from_le_bytes(bytes[..8].try_into().expect("fixed generation")),
        commit_seq: u64::from_le_bytes(bytes[8..16].try_into().expect("fixed commit")),
        digest: bytes[16..48].try_into().expect("fixed digest"),
        labels_root: bytes[48..80].try_into().expect("fixed root"),
    }
}
pub(super) fn decode(bytes: &[u8]) -> Result<SecurityHistoryLink> {
    if bytes.len() != LINK_BYTES
        || &bytes[..8] != MAGIC
        || bytes[8..10] != 1_u16.to_le_bytes()
        || bytes[10] > 1
        || bytes[11..16] != [0; 5]
        || cognivium_common::checksum::hash(&bytes[..272])
            != u32::from_le_bytes(bytes[272..].try_into().expect("fixed CRC"))
        || bytes[10] == 0 && bytes[128..208] != [0; 80]
    {
        return Err(corrupt_message("security link envelope is invalid"));
    }
    let current = state(&bytes[48..128]);
    if current.generation == 0 || current.commit_seq == 0 {
        return Err(corrupt_message("security link stamp is invalid"));
    }
    Ok(SecurityHistoryLink {
        tenant_key: bytes[16..48].try_into().expect("fixed tenant"),
        current,
        previous: (bytes[10] == 1).then(|| state(&bytes[128..208])),
        policy_digest: bytes[208..240].try_into().expect("fixed policy"),
        record_fingerprint: bytes[240..272].try_into().expect("fixed fingerprint"),
    })
}
pub(super) fn mutation(link: SecurityHistoryLink) -> Mutation {
    put(
        key(link.tenant_key, link.current.generation),
        TYPE_URL,
        bytes(link).to_vec(),
    )
}
pub(super) fn decode_row(
    row: &SnapshotRow,
    tenant: &str,
    generation: u64,
    head: u64,
) -> Result<SecurityHistoryLink> {
    let link = decode(&row.payload)?;
    if row.resource_id != key(tenant_key(tenant), generation)
        || row.schema_version != 1
        || row.type_url != TYPE_URL
        || link.current.generation != generation
        || link.current.commit_seq > head
        || row.commit_seq.0 != link.current.commit_seq
    {
        return Err(corrupt_message("security link row identity differs"));
    }
    link.verify(tenant)?;
    Ok(link)
}
fn contract() -> [u8; 32] {
    *blake3::hash(b"cognivium.security-history.coverage.v1\0legacy-predecessors;276-le-crc32;canonical-record-chain-v1").as_bytes()
}
pub(super) fn coverage_mutation(head: u64, source: [u8; 32]) -> Result<Mutation> {
    if head == 0 || source == [0; 32] {
        return Err(corrupt_message("security coverage source is invalid"));
    }
    let mut bytes = vec![0; COVERAGE_BYTES];
    bytes[..8].copy_from_slice(COVERAGE_MAGIC);
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&1_u16.to_le_bytes());
    bytes[12..20].copy_from_slice(&head.to_le_bytes());
    bytes[20..52].copy_from_slice(&contract());
    bytes[52..84].copy_from_slice(&source);
    let crc = cognivium_common::checksum::hash(&bytes[..84]);
    bytes[84..].copy_from_slice(&crc.to_le_bytes());
    Ok(put(coverage_key(), COVERAGE_TYPE, bytes))
}
fn coverage(bytes: &[u8]) -> Result<(u64, [u8; 32])> {
    if bytes.len() != COVERAGE_BYTES
        || &bytes[..8] != COVERAGE_MAGIC
        || bytes[8..10] != 1_u16.to_le_bytes()
        || bytes[10..12] != 1_u16.to_le_bytes()
        || bytes[20..52] != contract()
        || cognivium_common::checksum::hash(&bytes[..84])
            != u32::from_le_bytes(bytes[84..].try_into().expect("fixed CRC"))
    {
        return Err(corrupt_message("security history coverage is invalid"));
    }
    let head = u64::from_le_bytes(bytes[12..20].try_into().expect("fixed coverage head"));
    let source = bytes[52..84].try_into().expect("fixed coverage source");
    if head == 0 || source == [0; 32] {
        return Err(corrupt_message("security coverage source is invalid"));
    }
    Ok((head, source))
}
pub(super) fn covered(snapshot: &dyn SnapshotReader, head: u64, deadline: Deadline) -> Result<u64> {
    let options = PointBatchOptions {
        deadline: Some(deadline),
        observer: None,
    };
    let row = snapshot
        .get_row_with_payload_limit(&coverage_key(), COVERAGE_BYTES, options.clone())
        .map_err(read::authority_read_error)?;
    let Some(row) = row else { return Ok(0) };
    let (covered, source) = coverage(&row.payload)?;
    if row.resource_id != coverage_key()
        || row.schema_version != 1
        || row.type_url != COVERAGE_TYPE
        || covered > head
        || row.commit_seq.0 != covered
    {
        return Err(corrupt_message("security coverage row differs"));
    }
    let key = coverage_v2_key(covered);
    let prefix = snapshot
        .get_row_with_payload_limit(&key, 88, options)
        .map_err(read::authority_read_error)?
        .ok_or_else(|| corrupt_message("security coverage source prefix is missing"))?;
    if validate_coverage_row(&prefix, covered)?.source_digest != source {
        return Err(corrupt_message("security coverage source prefix differs"));
    }
    deadline.check().map_err(read::authority_read_error)?;
    Ok(covered)
}
pub(super) fn sorted_mutation(
    record: cognivium_external_sort::SortRecord,
) -> cognivium_common::Result<cognivium_storage_api::HistoryMutation> {
    let (key_bytes, payload) = record.into_parts();
    let decode = || -> Result<(u64, ResourceId, &str)> {
        if key_bytes == coverage_key().as_str().as_bytes() {
            let (head, _) = coverage(&payload)?;
            Ok((head, coverage_key(), COVERAGE_TYPE))
        } else {
            let link = decode(&payload)?;
            let key = key(link.tenant_key, link.current.generation);
            if key.as_str().as_bytes() != key_bytes {
                return Err(corrupt_message("sorted security link key differs"));
            }
            Ok((link.current.commit_seq, key, TYPE_URL))
        }
    };
    let (seq, key, type_url) = decode().map_err(|_| {
        cognivium_common::StableError::new("CORRUPTION", "sorted security history is invalid")
    })?;
    Ok(cognivium_storage_api::HistoryMutation {
        commit_seq: CommitSeq(seq),
        mutation: put(key, type_url, payload),
    })
}
