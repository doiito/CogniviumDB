use cognivium_common::{Result, checksum};

use super::corrupt;

pub(crate) fn put_u16(output: &mut [u8], offset: usize, value: u16) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

pub(crate) fn put_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

pub(crate) fn put_u64(output: &mut [u8], offset: usize, value: u64) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}

pub(crate) fn put(output: &mut [u8], offset: usize, value: &[u8]) -> Result<()> {
    output
        .get_mut(offset..offset.saturating_add(value.len()))
        .ok_or_else(|| corrupt("v2 field is outside its fixed buffer"))?
        .copy_from_slice(value);
    Ok(())
}

pub(crate) fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(take(input, offset)?))
}

pub(crate) fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(take(input, offset)?))
}

pub(crate) fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(take(input, offset)?))
}

fn take<const N: usize>(input: &[u8], offset: usize) -> Result<[u8; N]> {
    input
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("v2 fixed field is truncated"))?
        .try_into()
        .map_err(|_| corrupt("v2 fixed field width differs"))
}

pub(crate) fn seal_crc(output: &mut [u8], offset: usize) -> Result<()> {
    if offset.checked_add(4) != Some(output.len()) {
        return Err(corrupt("v2 CRC is not the last fixed field"));
    }
    put_u32(output, offset, 0)?;
    let value = checksum::hash(output);
    put_u32(output, offset, value)
}

pub(crate) fn verify_crc(input: &[u8], offset: usize) -> Result<()> {
    let expected = read_u32(input, offset)?;
    let mut copy = input.to_vec();
    put_u32(&mut copy, offset, 0)?;
    if checksum::hash(&copy) != expected {
        return Err(corrupt("v2 fixed header CRC differs"));
    }
    Ok(())
}

pub(crate) fn reserved_zero(input: &[u8], start: usize, end: usize) -> Result<()> {
    if input
        .get(start..end)
        .ok_or_else(|| corrupt("v2 reserved field is truncated"))?
        .iter()
        .any(|byte| *byte != 0)
    {
        return Err(corrupt("v2 reserved field is non-zero"));
    }
    Ok(())
}
