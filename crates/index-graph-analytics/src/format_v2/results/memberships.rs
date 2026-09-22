use cognivium_common::Result;

use super::super::{corrupt, limit};
use super::data::{
    HEADER_BYTES, MAXIMUM_KEY_BYTES, put_u16, put_u32, put_u64, read_u16, read_u32, read_u64, text,
    to_u16, to_u32,
};

const MAGIC: &[u8; 8] = b"CGAMEMD2";
const LOGICAL_VERSION: u16 = 1;
const ROW_KIND: u8 = 1;
const ROW_BYTES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MembershipRow {
    pub(crate) ordinal: u32,
    pub(crate) community: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MembershipPage {
    pub(crate) route_ordinal: u64,
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) job: String,
    pub(crate) tenant: String,
    pub(crate) rows: Vec<MembershipRow>,
}

pub(crate) fn encode_membership_page(
    page: &MembershipPage,
    tenant_first: u32,
    tenant_last: u32,
    maximum_page_bytes: u32,
) -> Result<Vec<u8>> {
    validate_page(page, tenant_first, tenant_last, maximum_page_bytes)?;
    let header_bytes = HEADER_BYTES
        .checked_add(page.job.len())
        .and_then(|bytes| bytes.checked_add(page.tenant.len()))
        .ok_or_else(|| limit("membership page header length overflow"))?;
    let total = header_bytes
        .checked_add(
            page.rows
                .len()
                .checked_mul(ROW_BYTES)
                .ok_or_else(|| limit("membership row bytes overflow"))?,
        )
        .filter(|bytes| *bytes <= maximum_page_bytes as usize)
        .ok_or_else(|| limit("membership page exceeds decoded page bound"))?;
    let mut output = vec![0_u8; HEADER_BYTES];
    output
        .try_reserve_exact(total - HEADER_BYTES)
        .map_err(|_| limit("membership page allocation failed"))?;
    output[..8].copy_from_slice(MAGIC);
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    output[10] = ROW_KIND;
    output[11] = u8::from(page.continues_from_previous) | (u8::from(page.continues_to_next) << 1);
    put_u32(&mut output, 12, to_u32(page.rows.len())?)?;
    put_u32(&mut output, 16, page.rows[0].ordinal)?;
    put_u32(&mut output, 20, page.rows[page.rows.len() - 1].ordinal)?;
    put_u64(&mut output, 24, page.route_ordinal)?;
    put_u16(&mut output, 32, to_u16(page.job.len())?)?;
    put_u16(&mut output, 34, to_u16(page.tenant.len())?)?;
    put_u16(&mut output, 36, ROW_BYTES as u16)?;
    put_u16(&mut output, 38, to_u16(header_bytes)?)?;
    output.extend_from_slice(page.job.as_bytes());
    output.extend_from_slice(page.tenant.as_bytes());
    for row in &page.rows {
        output.extend_from_slice(&row.ordinal.to_le_bytes());
        output.extend_from_slice(&row.community.to_le_bytes());
    }
    Ok(output)
}

pub(crate) fn decode_membership_page(
    bytes: &[u8],
    tenant_first: u32,
    tenant_last: u32,
    maximum_page_bytes: u32,
) -> Result<MembershipPage> {
    if bytes.len() < HEADER_BYTES || bytes.len() > maximum_page_bytes as usize {
        return Err(corrupt("membership data page length is invalid"));
    }
    if bytes.get(..8) != Some(MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || bytes[10] != ROW_KIND
        || bytes[11] & !3 != 0
        || bytes[40..48].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("membership data page header is incompatible"));
    }
    let count = read_u32(bytes, 12)? as usize;
    let job_bytes = read_u16(bytes, 32)? as usize;
    let tenant_bytes = read_u16(bytes, 34)? as usize;
    let header_bytes = read_u16(bytes, 38)? as usize;
    let expected_header = HEADER_BYTES
        .checked_add(job_bytes)
        .and_then(|value| value.checked_add(tenant_bytes))
        .ok_or_else(|| corrupt("membership header length overflow"))?;
    let expected_total = expected_header
        .checked_add(
            count
                .checked_mul(ROW_BYTES)
                .ok_or_else(|| corrupt("membership row length overflow"))?,
        )
        .ok_or_else(|| corrupt("membership page length overflow"))?;
    if count == 0
        || job_bytes == 0
        || tenant_bytes == 0
        || job_bytes > MAXIMUM_KEY_BYTES
        || tenant_bytes > MAXIMUM_KEY_BYTES
        || read_u16(bytes, 36)? as usize != ROW_BYTES
        || header_bytes != expected_header
        || bytes.len() != expected_total
    {
        return Err(corrupt("membership data page shape differs"));
    }
    let job_end = HEADER_BYTES + job_bytes;
    let job = text(&bytes[HEADER_BYTES..job_end])?.to_owned();
    let tenant = text(&bytes[job_end..header_bytes])?.to_owned();
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| limit("membership row allocation failed"))?;
    for row in bytes[header_bytes..].as_chunks::<ROW_BYTES>().0 {
        rows.push(MembershipRow {
            ordinal: read_u32(row, 0)?,
            community: read_u32(row, 4)?,
        });
    }
    let page = MembershipPage {
        route_ordinal: read_u64(bytes, 24)?,
        continues_from_previous: bytes[11] & 1 != 0,
        continues_to_next: bytes[11] & 2 != 0,
        job,
        tenant,
        rows,
    };
    validate_page(&page, tenant_first, tenant_last, maximum_page_bytes)?;
    if read_u32(bytes, 16)? != page.rows[0].ordinal
        || read_u32(bytes, 20)? != page.rows[page.rows.len() - 1].ordinal
    {
        return Err(corrupt("membership page row fence differs"));
    }
    Ok(page)
}

fn validate_page(
    page: &MembershipPage,
    tenant_first: u32,
    tenant_last: u32,
    maximum_page_bytes: u32,
) -> Result<()> {
    if !(32 * 1024..=64 * 1024).contains(&maximum_page_bytes)
        || tenant_first > tenant_last
        || page.job.is_empty()
        || page.tenant.is_empty()
        || page.job.len() > MAXIMUM_KEY_BYTES
        || page.tenant.len() > MAXIMUM_KEY_BYTES
        || page.rows.is_empty()
    {
        return Err(limit("membership page identity or bound is invalid"));
    }
    for (index, row) in page.rows.iter().enumerate() {
        if !(tenant_first..=tenant_last).contains(&row.ordinal)
            || !(tenant_first..=tenant_last).contains(&row.community)
            || index > 0 && page.rows[index - 1].ordinal.checked_add(1) != Some(row.ordinal)
        {
            return Err(corrupt(
                "membership rows are not contiguous inside tenant span",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page() -> MembershipPage {
        MembershipPage {
            route_ordinal: 4,
            continues_from_previous: true,
            continues_to_next: false,
            job: "wcc".into(),
            tenant: "tenant-a".into(),
            rows: vec![
                MembershipRow {
                    ordinal: 10,
                    community: 10,
                },
                MembershipRow {
                    ordinal: 11,
                    community: 10,
                },
            ],
        }
    }

    #[test]
    fn membership_rows_round_trip_with_stable_fence() {
        let bytes = encode_membership_page(&page(), 10, 20, 32 * 1024).unwrap();
        assert_eq!(
            decode_membership_page(&bytes, 10, 20, 32 * 1024).unwrap(),
            page()
        );
        assert_eq!(super::super::data::result_fence(4, 10)[0], 1);
    }

    #[test]
    fn community_escape_gap_and_header_damage_fail_closed() {
        let mut invalid = page();
        invalid.rows[1].community = 9;
        assert!(encode_membership_page(&invalid, 10, 20, 32 * 1024).is_err());
        invalid = page();
        invalid.rows[1].ordinal = 12;
        assert!(encode_membership_page(&invalid, 10, 20, 32 * 1024).is_err());

        let mut bytes = encode_membership_page(&page(), 10, 20, 32 * 1024).unwrap();
        bytes[40] = 1;
        assert!(decode_membership_page(&bytes, 10, 20, 32 * 1024).is_err());
        bytes[40] = 0;
        bytes[36..38].copy_from_slice(&9_u16.to_le_bytes());
        assert!(decode_membership_page(&bytes, 10, 20, 32 * 1024).is_err());
    }
}
