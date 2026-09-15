use cognivium_common::Result;

use super::super::{corrupt, limit};

pub(super) const HEADER_BYTES: usize = 48;
pub(super) const MAXIMUM_KEY_BYTES: usize = 4_096;

pub(crate) fn result_fence(route_ordinal: u64, row_ordinal: u32) -> [u8; 32] {
    let mut output = [0_u8; 32];
    output[0] = 1;
    output[1..9].copy_from_slice(&route_ordinal.to_be_bytes());
    output[9..13].copy_from_slice(&row_ordinal.to_be_bytes());
    output
}

pub(super) fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("result page key is not valid UTF-8"))
}

pub(super) fn to_u16(value: usize) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit("result page value exceeds u16"))
}

pub(super) fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("result page value exceeds u32"))
}

pub(super) fn put_u16(output: &mut [u8], offset: usize, value: u16) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

pub(super) fn put_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

pub(super) fn put_u64(output: &mut [u8], offset: usize, value: u64) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

fn put(output: &mut [u8], offset: usize, value: &[u8]) -> Result<()> {
    output
        .get_mut(offset..offset.saturating_add(value.len()))
        .ok_or_else(|| corrupt("result fixed field is outside header"))?
        .copy_from_slice(value);
    Ok(())
}

pub(super) fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read(input, offset)?))
}

pub(super) fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read(input, offset)?))
}

pub(super) fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read(input, offset)?))
}

fn read<const N: usize>(input: &[u8], offset: usize) -> Result<[u8; N]> {
    input
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("result fixed field is truncated"))?
        .try_into()
        .map_err(|_| corrupt("result fixed field width differs"))
}
