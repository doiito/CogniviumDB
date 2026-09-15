use cognivium_common::Result;

use super::super::{corrupt, limit};

const MAGIC: &[u8; 8] = b"CGASCRD2";
const LOGICAL_VERSION: u16 = 1;
const HEADER_BYTES: usize = 48;
const VERTEX_SCORE_KIND: u8 = 1;
const SIMILARITY_KIND: u8 = 2;
const VERTEX_SCORE_BYTES: usize = 12;
const SIMILARITY_BYTES: usize = 20;
const MAXIMUM_KEY_BYTES: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum ScoreRow {
    Vertex {
        ordinal: u32,
        value: f64,
    },
    Similarity {
        pair_ordinal: u32,
        left: u32,
        right: u32,
        value: f64,
    },
}

impl ScoreRow {
    fn ordinal(self) -> u32 {
        match self {
            Self::Vertex { ordinal, .. } => ordinal,
            Self::Similarity { pair_ordinal, .. } => pair_ordinal,
        }
    }

    fn kind(self) -> u8 {
        match self {
            Self::Vertex { .. } => VERTEX_SCORE_KIND,
            Self::Similarity { .. } => SIMILARITY_KIND,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ScorePage {
    pub(crate) route_ordinal: u64,
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) job: String,
    pub(crate) tenant: String,
    pub(crate) rows: Vec<ScoreRow>,
}

pub(crate) fn result_fence(route_ordinal: u64, row_ordinal: u32) -> [u8; 32] {
    let mut output = [0_u8; 32];
    output[0] = 1;
    output[1..9].copy_from_slice(&route_ordinal.to_be_bytes());
    output[9..13].copy_from_slice(&row_ordinal.to_be_bytes());
    output
}

pub(crate) fn encode_score_page(
    page: &ScorePage,
    tenant_first: u32,
    tenant_last: u32,
    maximum_page_bytes: u32,
) -> Result<Vec<u8>> {
    let (kind, row_bytes) = validate_page(page, tenant_first, tenant_last, maximum_page_bytes)?;
    let header_bytes = HEADER_BYTES
        .checked_add(page.job.len())
        .and_then(|bytes| bytes.checked_add(page.tenant.len()))
        .ok_or_else(|| limit("score page header length overflow"))?;
    let total = header_bytes
        .checked_add(
            page.rows
                .len()
                .checked_mul(row_bytes)
                .ok_or_else(|| limit("score row bytes overflow"))?,
        )
        .filter(|bytes| *bytes <= maximum_page_bytes as usize)
        .ok_or_else(|| limit("score page exceeds decoded page bound"))?;
    let mut output = vec![0_u8; HEADER_BYTES];
    output
        .try_reserve_exact(total - HEADER_BYTES)
        .map_err(|_| limit("score page allocation failed"))?;
    output[..8].copy_from_slice(MAGIC);
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    output[10] = kind;
    output[11] = u8::from(page.continues_from_previous) | (u8::from(page.continues_to_next) << 1);
    put_u32(&mut output, 12, to_u32(page.rows.len())?)?;
    put_u32(&mut output, 16, page.rows[0].ordinal())?;
    put_u32(&mut output, 20, page.rows[page.rows.len() - 1].ordinal())?;
    put_u64(&mut output, 24, page.route_ordinal)?;
    put_u16(&mut output, 32, to_u16(page.job.len())?)?;
    put_u16(&mut output, 34, to_u16(page.tenant.len())?)?;
    put_u16(&mut output, 36, row_bytes as u16)?;
    put_u16(&mut output, 38, to_u16(header_bytes)?)?;
    output.extend_from_slice(page.job.as_bytes());
    output.extend_from_slice(page.tenant.as_bytes());
    for row in &page.rows {
        match *row {
            ScoreRow::Vertex { ordinal, value } => {
                output.extend_from_slice(&ordinal.to_le_bytes());
                output.extend_from_slice(&canonical_value(value)?.to_bits().to_le_bytes());
            }
            ScoreRow::Similarity {
                pair_ordinal,
                left,
                right,
                value,
            } => {
                output.extend_from_slice(&pair_ordinal.to_le_bytes());
                output.extend_from_slice(&left.to_le_bytes());
                output.extend_from_slice(&right.to_le_bytes());
                output.extend_from_slice(&canonical_value(value)?.to_bits().to_le_bytes());
            }
        }
    }
    Ok(output)
}

pub(crate) fn decode_score_page(
    bytes: &[u8],
    tenant_first: u32,
    tenant_last: u32,
    maximum_page_bytes: u32,
) -> Result<ScorePage> {
    if bytes.len() < HEADER_BYTES || bytes.len() > maximum_page_bytes as usize {
        return Err(corrupt("score data page length is invalid"));
    }
    if bytes.get(..8) != Some(MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || bytes[11] & !3 != 0
        || bytes[40..48].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("score data page header is incompatible"));
    }
    let kind = bytes[10];
    let expected_width = match kind {
        VERTEX_SCORE_KIND => VERTEX_SCORE_BYTES,
        SIMILARITY_KIND => SIMILARITY_BYTES,
        _ => return Err(corrupt("score row kind is unknown")),
    };
    let count = read_u32(bytes, 12)? as usize;
    let job_bytes = read_u16(bytes, 32)? as usize;
    let tenant_bytes = read_u16(bytes, 34)? as usize;
    let row_bytes = read_u16(bytes, 36)? as usize;
    let header_bytes = read_u16(bytes, 38)? as usize;
    let expected_header = HEADER_BYTES
        .checked_add(job_bytes)
        .and_then(|value| value.checked_add(tenant_bytes))
        .ok_or_else(|| corrupt("score header length overflow"))?;
    let expected_total = expected_header
        .checked_add(
            count
                .checked_mul(expected_width)
                .ok_or_else(|| corrupt("score row length overflow"))?,
        )
        .ok_or_else(|| corrupt("score page length overflow"))?;
    if count == 0
        || job_bytes == 0
        || tenant_bytes == 0
        || job_bytes > MAXIMUM_KEY_BYTES
        || tenant_bytes > MAXIMUM_KEY_BYTES
        || row_bytes != expected_width
        || header_bytes != expected_header
        || bytes.len() != expected_total
    {
        return Err(corrupt("score data page shape differs"));
    }
    let job_end = HEADER_BYTES + job_bytes;
    let job = text(&bytes[HEADER_BYTES..job_end])?.to_owned();
    let tenant = text(&bytes[job_end..header_bytes])?.to_owned();
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| limit("score row allocation failed"))?;
    for row in bytes[header_bytes..].chunks_exact(expected_width) {
        let ordinal = read_u32(row, 0)?;
        match kind {
            VERTEX_SCORE_KIND => rows.push(ScoreRow::Vertex {
                ordinal,
                value: decoded_value(read_u64(row, 4)?)?,
            }),
            SIMILARITY_KIND => rows.push(ScoreRow::Similarity {
                pair_ordinal: ordinal,
                left: read_u32(row, 4)?,
                right: read_u32(row, 8)?,
                value: decoded_value(read_u64(row, 12)?)?,
            }),
            _ => unreachable!("kind validated"),
        }
    }
    let page = ScorePage {
        route_ordinal: read_u64(bytes, 24)?,
        continues_from_previous: bytes[11] & 1 != 0,
        continues_to_next: bytes[11] & 2 != 0,
        job,
        tenant,
        rows,
    };
    validate_page(&page, tenant_first, tenant_last, maximum_page_bytes)?;
    if read_u32(bytes, 16)? != page.rows[0].ordinal()
        || read_u32(bytes, 20)? != page.rows[page.rows.len() - 1].ordinal()
    {
        return Err(corrupt("score page row fence differs"));
    }
    Ok(page)
}

fn validate_page(
    page: &ScorePage,
    tenant_first: u32,
    tenant_last: u32,
    maximum_page_bytes: u32,
) -> Result<(u8, usize)> {
    if !(32 * 1024..=64 * 1024).contains(&maximum_page_bytes)
        || tenant_first > tenant_last
        || page.job.is_empty()
        || page.tenant.is_empty()
        || page.job.len() > MAXIMUM_KEY_BYTES
        || page.tenant.len() > MAXIMUM_KEY_BYTES
        || page.rows.is_empty()
    {
        return Err(limit("score page identity or bound is invalid"));
    }
    let kind = page.rows[0].kind();
    let row_bytes = if kind == VERTEX_SCORE_KIND {
        VERTEX_SCORE_BYTES
    } else {
        SIMILARITY_BYTES
    };
    for (index, row) in page.rows.iter().copied().enumerate() {
        if row.kind() != kind
            || index > 0 && page.rows[index - 1].ordinal().checked_add(1) != Some(row.ordinal())
        {
            return Err(corrupt("score rows are not homogeneous and contiguous"));
        }
        match row {
            ScoreRow::Vertex { ordinal, value } => {
                if !(tenant_first..=tenant_last).contains(&ordinal) {
                    return Err(corrupt("score vertex ordinal exceeds tenant span"));
                }
                canonical_value(value)?;
            }
            ScoreRow::Similarity {
                left, right, value, ..
            } => {
                if !(tenant_first..=tenant_last).contains(&left)
                    || !(tenant_first..=tenant_last).contains(&right)
                {
                    return Err(corrupt("similarity endpoint exceeds tenant span"));
                }
                canonical_value(value)?;
            }
        }
    }
    Ok((kind, row_bytes))
}

fn canonical_value(value: f64) -> Result<f64> {
    if !value.is_finite() {
        return Err(corrupt("score value is not finite"));
    }
    Ok(if value == 0.0 { 0.0 } else { value })
}

fn decoded_value(bits: u64) -> Result<f64> {
    let value = f64::from_bits(bits);
    if !value.is_finite() || bits == (-0.0_f64).to_bits() {
        return Err(corrupt("score value bits are not canonical finite f64"));
    }
    Ok(value)
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("score page key is not valid UTF-8"))
}

fn to_u16(value: usize) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit("score page value exceeds u16"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("score page value exceeds u32"))
}

fn put_u16(output: &mut [u8], offset: usize, value: u16) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

fn put_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

fn put_u64(output: &mut [u8], offset: usize, value: u64) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

fn put(output: &mut [u8], offset: usize, value: &[u8]) -> Result<()> {
    output
        .get_mut(offset..offset.saturating_add(value.len()))
        .ok_or_else(|| corrupt("score fixed field is outside header"))?
        .copy_from_slice(value);
    Ok(())
}

fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read(input, offset)?))
}

fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read(input, offset)?))
}

fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read(input, offset)?))
}

fn read<const N: usize>(input: &[u8], offset: usize) -> Result<[u8; N]> {
    input
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("score fixed field is truncated"))?
        .try_into()
        .map_err(|_| corrupt("score fixed field width differs"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vertex_and_similarity_pages_round_trip_with_canonical_zero() {
        let vertex = ScorePage {
            route_ordinal: 2,
            continues_from_previous: false,
            continues_to_next: true,
            job: "rank".into(),
            tenant: "tenant-a".into(),
            rows: vec![
                ScoreRow::Vertex {
                    ordinal: 10,
                    value: -0.0,
                },
                ScoreRow::Vertex {
                    ordinal: 11,
                    value: 0.75,
                },
            ],
        };
        let bytes = encode_score_page(&vertex, 10, 20, 32 * 1024).unwrap();
        let decoded = decode_score_page(&bytes, 10, 20, 32 * 1024).unwrap();
        assert_eq!(
            decoded.rows[0],
            ScoreRow::Vertex {
                ordinal: 10,
                value: 0.0
            }
        );
        assert_eq!(
            result_fence(2, 10)[..13],
            [1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 10]
        );

        let similarity = ScorePage {
            route_ordinal: 3,
            continues_from_previous: true,
            continues_to_next: false,
            job: "similarity".into(),
            tenant: "tenant-a".into(),
            rows: vec![ScoreRow::Similarity {
                pair_ordinal: 0,
                left: 10,
                right: 20,
                value: 1.25,
            }],
        };
        let bytes = encode_score_page(&similarity, 10, 20, 32 * 1024).unwrap();
        assert_eq!(
            decode_score_page(&bytes, 10, 20, 32 * 1024).unwrap(),
            similarity
        );
    }

    #[test]
    fn damage_non_finite_and_tenant_escape_fail_closed() {
        let page = ScorePage {
            route_ordinal: 0,
            continues_from_previous: false,
            continues_to_next: false,
            job: "rank".into(),
            tenant: "tenant".into(),
            rows: vec![ScoreRow::Vertex {
                ordinal: 4,
                value: 1.0,
            }],
        };
        assert!(encode_score_page(&page, 5, 9, 32 * 1024).is_err());
        let mut invalid = page.clone();
        invalid.rows[0] = ScoreRow::Vertex {
            ordinal: 4,
            value: f64::NAN,
        };
        assert!(encode_score_page(&invalid, 4, 9, 32 * 1024).is_err());

        let mut bytes = encode_score_page(&page, 4, 9, 32 * 1024).unwrap();
        let value_offset = HEADER_BYTES + page.job.len() + page.tenant.len() + 4;
        bytes[value_offset..value_offset + 8].copy_from_slice(&(-0.0_f64).to_bits().to_le_bytes());
        assert!(decode_score_page(&bytes, 4, 9, 32 * 1024).is_err());
        bytes[40] = 1;
        assert!(decode_score_page(&bytes, 4, 9, 32 * 1024).is_err());
    }
}
