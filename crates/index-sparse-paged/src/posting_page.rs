use cognivium_common::{Result, StableError, checksum};
use cognivium_types::{CommitSeq, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

const MAGIC: &[u8; 8] = b"CVSPPG01";
const FORMAT_MAJOR: u16 = 1;
const FORMAT_MINOR: u16 = 0;
const FIXED_HEADER_BYTES: usize = 64;
const HEADER_CRC_OFFSET: usize = 56;
const FLAG_CONTINUATION: u32 = 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PostingPageLimits {
    pub maximum_page_bytes: u32,
    pub maximum_records: u32,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
}

impl PostingPageLimits {
    pub fn validate(self) -> Result<Self> {
        if !(256..=4 * 1024 * 1024).contains(&self.maximum_page_bytes)
            || self.maximum_records == 0
            || self.maximum_tenant_bytes == 0
            || self.maximum_tenant_bytes > 4_096
            || self.maximum_resource_id_bytes == 0
            || self.maximum_resource_id_bytes > 4_096
        {
            return Err(limit("weighted posting page limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingPageIdentity {
    pub tenant: TenantId,
    pub term_id: u32,
    pub page_ordinal: u64,
    pub previous_page_crc: u32,
    pub continuation: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PagedWeightedPosting {
    pub resource_id: ResourceId,
    pub source_commit: CommitSeq,
    pub weight: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedPostingPage {
    pub identity: PostingPageIdentity,
    pub postings: Vec<PagedWeightedPosting>,
}

pub fn encode_posting_page(
    identity: &PostingPageIdentity,
    postings: &[PagedWeightedPosting],
    limits: PostingPageLimits,
) -> Result<Vec<u8>> {
    let limits = limits.validate()?;
    let tenant = identity.tenant.as_str().as_bytes();
    validate_length(tenant.len(), limits.maximum_tenant_bytes, "tenant")?;
    if postings.is_empty() || postings.len() > limits.maximum_records as usize {
        return Err(limit("weighted posting record count is outside its limit"));
    }
    validate_postings(postings, limits)?;

    let payload_bytes = postings.iter().try_fold(0_usize, |total, posting| {
        total
            .checked_add(4)
            .and_then(|value| value.checked_add(posting.resource_id.as_str().len()))
            .and_then(|value| value.checked_add(12))
            .ok_or_else(|| limit("weighted posting payload length overflows"))
    })?;
    let header_bytes = FIXED_HEADER_BYTES
        .checked_add(tenant.len())
        .ok_or_else(|| limit("weighted posting header length overflows"))?;
    let total_bytes = header_bytes
        .checked_add(payload_bytes)
        .ok_or_else(|| limit("weighted posting page length overflows"))?;
    if total_bytes > limits.maximum_page_bytes as usize {
        return Err(limit("weighted posting page exceeds its byte limit"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(total_bytes)
        .map_err(|_| limit("weighted posting page allocation failed"))?;
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, FORMAT_MAJOR);
    put_u16(&mut output, FORMAT_MINOR);
    put_u32(&mut output, checked_u32(header_bytes, "header")?);
    put_u32(
        &mut output,
        if identity.continuation {
            FLAG_CONTINUATION
        } else {
            0
        },
    );
    put_u32(&mut output, checked_u32(tenant.len(), "tenant")?);
    put_u32(&mut output, identity.term_id);
    put_u32(&mut output, checked_u32(postings.len(), "record count")?);
    put_u64(&mut output, identity.page_ordinal);
    put_u32(&mut output, identity.previous_page_crc);
    put_u32(&mut output, checked_u32(payload_bytes, "payload")?);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    debug_assert_eq!(output.len(), FIXED_HEADER_BYTES);
    output.extend_from_slice(tenant);
    let payload_start = output.len();
    for posting in postings {
        let id = posting.resource_id.as_str().as_bytes();
        put_u32(&mut output, checked_u32(id.len(), "resource ID")?);
        output.extend_from_slice(id);
        put_u64(&mut output, posting.source_commit.0);
        put_u32(&mut output, posting.weight.to_bits());
    }
    debug_assert_eq!(output.len(), total_bytes);
    let payload_crc = checksum::hash(&output[payload_start..]);
    overwrite_u32(&mut output, 48, payload_crc)?;
    overwrite_u32(&mut output, 52, payload_crc)?;
    let header_crc = calculate_header_crc(&output[..header_bytes])?;
    overwrite_u32(&mut output, HEADER_CRC_OFFSET, header_crc)?;
    Ok(output)
}

pub fn decode_posting_page(bytes: &[u8], limits: PostingPageLimits) -> Result<DecodedPostingPage> {
    let limits = limits.validate()?;
    if bytes.len() > limits.maximum_page_bytes as usize || bytes.len() < FIXED_HEADER_BYTES {
        return Err(corrupt("weighted posting page length is invalid"));
    }
    if bytes.get(..8) != Some(MAGIC) {
        return Err(corrupt("weighted posting page magic is invalid"));
    }
    if read_u16(bytes, 8)? != FORMAT_MAJOR || read_u16(bytes, 10)? != FORMAT_MINOR {
        return Err(incompatible("weighted posting page version is unsupported"));
    }
    let header_bytes = read_usize_u32(bytes, 12)?;
    let flags = read_u32(bytes, 16)?;
    let tenant_bytes = read_usize_u32(bytes, 20)?;
    let term_id = read_u32(bytes, 24)?;
    let record_count = read_usize_u32(bytes, 28)?;
    let page_ordinal = read_u64(bytes, 32)?;
    let previous_page_crc = read_u32(bytes, 40)?;
    let payload_bytes = read_usize_u32(bytes, 44)?;
    let encoded_crc = read_u32(bytes, 48)?;
    let decoded_crc = read_u32(bytes, 52)?;
    let header_crc = read_u32(bytes, HEADER_CRC_OFFSET)?;
    if flags & !FLAG_CONTINUATION != 0 || read_u32(bytes, 60)? != 0 {
        return Err(corrupt(
            "weighted posting page flags or reserved field is invalid",
        ));
    }
    validate_length(tenant_bytes, limits.maximum_tenant_bytes, "tenant")?;
    if record_count == 0 || record_count > limits.maximum_records as usize {
        return Err(corrupt("weighted posting page record count is invalid"));
    }
    let expected_header = FIXED_HEADER_BYTES
        .checked_add(tenant_bytes)
        .ok_or_else(|| corrupt("weighted posting header length overflows"))?;
    let expected_total = header_bytes
        .checked_add(payload_bytes)
        .ok_or_else(|| corrupt("weighted posting page length overflows"))?;
    if header_bytes != expected_header || expected_total != bytes.len() {
        return Err(corrupt("weighted posting page lengths are inconsistent"));
    }
    if calculate_header_crc(&bytes[..header_bytes])? != header_crc {
        return Err(corrupt("weighted posting page header CRC mismatch"));
    }
    let payload = &bytes[header_bytes..];
    if !crate::raw_crc::matches(payload, encoded_crc, decoded_crc) {
        return Err(corrupt("weighted posting page payload CRC mismatch"));
    }
    let tenant = std::str::from_utf8(&bytes[FIXED_HEADER_BYTES..header_bytes])
        .map_err(|_| corrupt("weighted posting tenant is not UTF-8"))?;
    let tenant =
        TenantId::parse(tenant).map_err(|_| corrupt("weighted posting tenant is invalid"))?;
    let mut cursor = Cursor::new(payload);
    let mut postings = Vec::new();
    postings
        .try_reserve_exact(record_count)
        .map_err(|_| limit("weighted posting decode allocation failed"))?;
    for _ in 0..record_count {
        let id_bytes = cursor.take_length_prefixed(limits.maximum_resource_id_bytes)?;
        let id = std::str::from_utf8(id_bytes)
            .map_err(|_| corrupt("weighted posting resource ID is not UTF-8"))?;
        let resource_id = ResourceId::parse(id)
            .map_err(|_| corrupt("weighted posting resource ID is invalid"))?;
        let source_commit = CommitSeq(cursor.u64()?);
        let weight = f32::from_bits(cursor.u32()?);
        postings.push(PagedWeightedPosting {
            resource_id,
            source_commit,
            weight,
        });
    }
    if !cursor.finished() {
        return Err(corrupt("weighted posting page has trailing payload bytes"));
    }
    validate_postings(&postings, limits).map_err(|error| corrupt(error.message))?;
    Ok(DecodedPostingPage {
        identity: PostingPageIdentity {
            tenant,
            term_id,
            page_ordinal,
            previous_page_crc,
            continuation: flags == FLAG_CONTINUATION,
        },
        postings,
    })
}

pub fn posting_page_chain_crc(bytes: &[u8]) -> u32 {
    checksum::hash(bytes)
}

pub(crate) fn posting_page_total_bytes(bytes: &[u8]) -> Result<usize> {
    if bytes.len() < FIXED_HEADER_BYTES {
        return Err(corrupt("weighted posting page header is truncated"));
    }
    let header = read_usize_u32(bytes, 12)?;
    let payload = read_usize_u32(bytes, 44)?;
    header
        .checked_add(payload)
        .filter(|&total| total >= FIXED_HEADER_BYTES && total <= bytes.len())
        .ok_or_else(|| corrupt("weighted posting page length is invalid"))
}

pub(crate) fn posting_page_overhead(identity: &PostingPageIdentity) -> Result<usize> {
    FIXED_HEADER_BYTES
        .checked_add(identity.tenant.as_str().len())
        .ok_or_else(|| limit("weighted posting page overhead overflows"))
}

pub(crate) fn posting_record_encoded_bytes(posting: &PagedWeightedPosting) -> Result<usize> {
    16_usize
        .checked_add(posting.resource_id.as_str().len())
        .ok_or_else(|| limit("weighted posting record length overflows"))
}

fn validate_postings(postings: &[PagedWeightedPosting], limits: PostingPageLimits) -> Result<()> {
    let mut previous: Option<&ResourceId> = None;
    for posting in postings {
        validate_length(
            posting.resource_id.as_str().len(),
            limits.maximum_resource_id_bytes,
            "resource ID",
        )?;
        if !posting.weight.is_finite()
            || posting.weight <= 0.0
            || previous.is_some_and(|value| value >= &posting.resource_id)
        {
            return Err(limit(
                "weighted postings must have increasing IDs and finite positive weights",
            ));
        }
        previous = Some(&posting.resource_id);
    }
    Ok(())
}

fn calculate_header_crc(header: &[u8]) -> Result<u32> {
    if header.len() < FIXED_HEADER_BYTES {
        return Err(corrupt("weighted posting header is truncated"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&header[..HEADER_CRC_OFFSET]);
    hasher.update(&[0; 4]);
    hasher.update(&header[HEADER_CRC_OFFSET + 4..]);
    Ok(hasher.finalize())
}

fn validate_length(actual: usize, maximum: u32, field: &str) -> Result<()> {
    if actual == 0 || actual > maximum as usize {
        return Err(limit(format!("weighted posting {field} length is invalid")));
    }
    Ok(())
}

fn checked_u32(value: usize, field: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("weighted posting {field} exceeds u32")))
}

fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn overwrite_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    output
        .get_mut(offset..offset + 4)
        .ok_or_else(|| corrupt("weighted posting header patch is outside the page"))?
        .copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read_array(bytes, offset)?))
}

fn read_usize_u32(bytes: &[u8], offset: usize) -> Result<usize> {
    usize::try_from(read_u32(bytes, offset)?)
        .map_err(|_| corrupt("weighted posting length does not fit this architecture"))
}

fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("weighted posting page is truncated"))?
        .try_into()
        .map_err(|_| corrupt("weighted posting field width is invalid"))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt("weighted posting payload offset overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("weighted posting payload is truncated"))?;
        self.position = end;
        Ok(value)
    }

    fn take_length_prefixed(&mut self, maximum: u32) -> Result<&'a [u8]> {
        let length = usize::try_from(self.u32()?)
            .map_err(|_| corrupt("weighted posting string length is invalid"))?;
        if length == 0 || length > maximum as usize {
            return Err(corrupt("weighted posting string length exceeds its limit"));
        }
        self.take(length)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().map_err(
            |_| corrupt("weighted posting u32 is truncated"),
        )?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().map_err(
            |_| corrupt("weighted posting u64 is truncated"),
        )?))
    }

    fn finished(&self) -> bool {
        self.position == self.bytes.len()
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

fn incompatible(message: impl Into<String>) -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;

    use super::*;

    fn limits() -> PostingPageLimits {
        PostingPageLimits {
            maximum_page_bytes: 4_096,
            maximum_records: 16,
            maximum_tenant_bytes: 32,
            maximum_resource_id_bytes: 64,
        }
    }

    fn identity() -> PostingPageIdentity {
        PostingPageIdentity {
            tenant: TenantId::parse("tenant-a").unwrap(),
            term_id: 42,
            page_ordinal: 7,
            previous_page_crc: 0x1020_3040,
            continuation: true,
        }
    }

    fn postings() -> Vec<PagedWeightedPosting> {
        vec![
            PagedWeightedPosting {
                resource_id: ResourceId::parse("doc-a").unwrap(),
                source_commit: CommitSeq(11),
                weight: 0.5,
            },
            PagedWeightedPosting {
                resource_id: ResourceId::parse("doc-z").unwrap(),
                source_commit: CommitSeq(12),
                weight: 3.25,
            },
        ]
    }

    #[test]
    fn single_pass_crc_preserves_both_posting_fields() {
        let page = encode_posting_page(&identity(), &postings(), limits()).unwrap();
        let header = read_usize_u32(&page, 12).unwrap();
        crate::raw_crc::tests::check_fields(
            &page,
            header,
            HEADER_CRC_OFFSET,
            "weighted posting page payload CRC mismatch",
            |bytes| decode_posting_page(bytes, limits()).map(|_| ()),
        );
    }

    #[test]
    fn page_round_trips_and_has_a_cross_architecture_golden() {
        let page = encode_posting_page(&identity(), &postings(), limits()).unwrap();
        assert_eq!(
            decode_posting_page(&page, limits()).unwrap(),
            DecodedPostingPage {
                identity: identity(),
                postings: postings(),
            }
        );
        assert_eq!(
            Digest::blake3(&page).value,
            "1a02c4dc5a4e24ea391652eae142ba0bcae8dfc2858cc67aa862199d043af5dd"
        );
    }

    #[test]
    fn header_payload_and_chain_damage_are_detected() {
        let page = encode_posting_page(&identity(), &postings(), limits()).unwrap();
        for offset in [8, 24, 64, page.len() - 1] {
            let mut damaged = page.clone();
            damaged[offset] ^= 1;
            assert!(decode_posting_page(&damaged, limits()).is_err());
        }
        assert_ne!(posting_page_chain_crc(&page), 0);
    }

    #[test]
    fn limits_order_weights_and_trailing_bytes_fail_closed() {
        let mut invalid = postings();
        invalid[1].resource_id = invalid[0].resource_id.clone();
        assert!(encode_posting_page(&identity(), &invalid, limits()).is_err());
        let mut invalid = postings();
        invalid[0].weight = f32::NAN;
        assert!(encode_posting_page(&identity(), &invalid, limits()).is_err());
        let mut page = encode_posting_page(&identity(), &postings(), limits()).unwrap();
        page.push(0);
        assert!(decode_posting_page(&page, limits()).is_err());
        let mut tiny = limits();
        tiny.maximum_page_bytes = 256;
        assert!(encode_posting_page(&identity(), &postings(), tiny).is_ok());
        tiny.maximum_resource_id_bytes = 4;
        assert!(encode_posting_page(&identity(), &postings(), tiny).is_err());
    }
}
