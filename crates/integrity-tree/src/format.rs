use cognivium_common::{Digest, Result, checksum};

use crate::{
    TreeDescriptor, corrupt,
    plan::{DIGEST_BYTES, HEADER_PREFIX_BYTES, LEVEL_DESCRIPTOR_BYTES, TreePlanView},
};

const MAGIC: &[u8; 16] = b"COGNIVIUMMTREE1\0";
const MINOR_VERSION: u16 = 0;
const CRC_OFFSET: usize = 176;
const CONFIG_OFFSET: usize = HEADER_PREFIX_BYTES as usize;

pub(crate) fn encode_header(
    descriptor: &TreeDescriptor,
    plan: &impl TreePlanView,
) -> Result<Vec<u8>> {
    descriptor.validate()?;
    require_plan_binding(descriptor, plan)?;
    let header_length = usize::try_from(plan.header_bytes())
        .map_err(|_| crate::limit("integrity header length exceeds the current architecture"))?;
    let mut header = Vec::new();
    header
        .try_reserve_exact(header_length)
        .map_err(|_| crate::limit("integrity header allocation failed"))?;
    header.resize(header_length, 0_u8);
    header[..16].copy_from_slice(MAGIC);
    put_u16(&mut header, 16, crate::FORMAT_VERSION);
    put_u16(&mut header, 18, MINOR_VERSION);
    put_u16(&mut header, 20, descriptor.algorithm.id);
    put_u16(&mut header, 22, descriptor.algorithm.version);
    put_u16(&mut header, 24, DIGEST_BYTES as u16);
    put_u32(&mut header, 28, descriptor.leaf_bytes);
    put_u64(&mut header, 32, descriptor.payload_bytes);
    put_u64(&mut header, 40, descriptor.leaf_count);
    put_u64(&mut header, 48, descriptor.node_count);
    put_u32(&mut header, 56, descriptor.level_count);
    put_u32(
        &mut header,
        60,
        u32::try_from(descriptor.algorithm_config.len())
            .map_err(|_| crate::limit("integrity configuration length exceeds u32"))?,
    );
    put_u64(&mut header, 64, plan.header_bytes());
    put_u64(&mut header, 72, plan.sidecar_bytes());
    header[80..112].copy_from_slice(&digest_bytes(&descriptor.algorithm_config_digest)?);
    header[112..144].copy_from_slice(&digest_bytes(&descriptor.root_digest)?);
    header[144..176].copy_from_slice(&digest_bytes(&descriptor.file_digest)?);
    let config_end = CONFIG_OFFSET
        .checked_add(descriptor.algorithm_config.len())
        .ok_or_else(|| crate::limit("integrity configuration offset overflows"))?;
    header[CONFIG_OFFSET..config_end].copy_from_slice(&descriptor.algorithm_config);
    let mut cursor = config_end;
    for (&offset, &count) in plan.level_offsets().iter().zip(plan.level_counts()) {
        let absolute = plan.node_offset_bytes(offset)?;
        put_u64(&mut header, cursor, absolute);
        put_u64(&mut header, cursor + 8, count);
        cursor += LEVEL_DESCRIPTOR_BYTES as usize;
    }
    let crc = checksum::hash(&header);
    put_u32(&mut header, CRC_OFFSET, crc);
    Ok(header)
}

pub(crate) fn decode_and_validate_header(
    sidecar: &[u8],
    expected: &TreeDescriptor,
    plan: &impl TreePlanView,
) -> Result<()> {
    let header_bytes = usize::try_from(plan.header_bytes())
        .map_err(|_| corrupt("integrity header length exceeds this architecture"))?;
    if sidecar.len()
        != usize::try_from(plan.sidecar_bytes())
            .map_err(|_| corrupt("integrity sidecar length exceeds this architecture"))?
        || header_bytes > sidecar.len()
    {
        return Err(corrupt("integrity sidecar length differs from its plan"));
    }
    decode_and_validate_header_bytes(&sidecar[..header_bytes], expected, plan)
}

pub(crate) fn decode_and_validate_header_bytes(
    header: &[u8],
    expected: &TreeDescriptor,
    plan: &impl TreePlanView,
) -> Result<()> {
    let header_bytes = usize::try_from(plan.header_bytes())
        .map_err(|_| corrupt("integrity header length exceeds this architecture"))?;
    if header.len() != header_bytes {
        return Err(corrupt("integrity sidecar header length differs"));
    }
    if &header[..16] != MAGIC
        || get_u16(header, 16)? != crate::FORMAT_VERSION
        || get_u16(header, 18)? != MINOR_VERSION
        || get_u16(header, 20)? != expected.algorithm.id
        || get_u16(header, 22)? != expected.algorithm.version
        || get_u16(header, 24)? != DIGEST_BYTES as u16
        || get_u16(header, 26)? != 0
        || get_u32(header, 28)? != expected.leaf_bytes
        || get_u64(header, 32)? != expected.payload_bytes
        || get_u64(header, 40)? != expected.leaf_count
        || get_u64(header, 48)? != expected.node_count
        || get_u32(header, 56)? != expected.level_count
        || get_u32(header, 60)? as usize != expected.algorithm_config.len()
        || get_u64(header, 64)? != plan.header_bytes()
        || get_u64(header, 72)? != plan.sidecar_bytes()
        || header[80..112] != digest_bytes(&expected.algorithm_config_digest)?
        || header[112..144] != digest_bytes(&expected.root_digest)?
        || header[144..176] != digest_bytes(&expected.file_digest)?
        || header[180..192].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt(
            "integrity sidecar header differs from its descriptor",
        ));
    }
    let mut crc_input = Vec::new();
    crc_input
        .try_reserve_exact(header.len())
        .map_err(|_| crate::limit("integrity CRC buffer allocation failed"))?;
    crc_input.extend_from_slice(header);
    let actual_crc = get_u32(header, CRC_OFFSET)?;
    put_u32(&mut crc_input, CRC_OFFSET, 0);
    if checksum::hash(&crc_input) != actual_crc {
        return Err(corrupt("integrity sidecar header CRC differs"));
    }
    let config_end = CONFIG_OFFSET
        .checked_add(expected.algorithm_config.len())
        .ok_or_else(|| corrupt("integrity sidecar configuration offset overflows"))?;
    if header[CONFIG_OFFSET..config_end] != expected.algorithm_config {
        return Err(corrupt("integrity sidecar configuration differs"));
    }
    let mut cursor = config_end;
    for (&offset, &count) in plan.level_offsets().iter().zip(plan.level_counts()) {
        if get_u64(header, cursor)? != plan.node_offset_bytes(offset)?
            || get_u64(header, cursor + 8)? != count
        {
            return Err(corrupt("integrity sidecar level directory differs"));
        }
        cursor += LEVEL_DESCRIPTOR_BYTES as usize;
    }
    if header[cursor..].iter().any(|byte| *byte != 0) {
        return Err(corrupt("integrity sidecar header padding is nonzero"));
    }
    Ok(())
}

fn require_plan_binding(descriptor: &TreeDescriptor, plan: &impl TreePlanView) -> Result<()> {
    if descriptor.algorithm != plan.configuration().algorithm
        || descriptor.algorithm_config != plan.configuration().algorithm_config
        || descriptor.leaf_bytes != plan.configuration().leaf_bytes
        || descriptor.payload_bytes != plan.payload_bytes()
        || descriptor.leaf_count != plan.leaf_count()
        || descriptor.node_count != plan.node_count()
        || descriptor.level_count != plan.level_counts().len() as u32
    {
        return Err(corrupt("integrity descriptor differs from its frozen plan"));
    }
    Ok(())
}

pub(crate) fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    crate::validate_digest(digest, "binary")?;
    let hash = blake3::Hash::from_hex(&digest.value)
        .map_err(|_| corrupt("integrity digest hexadecimal decoding failed"))?;
    Ok(*hash.as_bytes())
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_be_bytes());
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_be_bytes());
}

fn get_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_be_bytes(
        take(bytes, offset, 2)?.try_into().expect("fixed length"),
    ))
}

fn get_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_be_bytes(
        take(bytes, offset, 4)?.try_into().expect("fixed length"),
    ))
}

fn get_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_be_bytes(
        take(bytes, offset, 8)?.try_into().expect("fixed length"),
    ))
}

fn take(bytes: &[u8], offset: usize, length: usize) -> Result<&[u8]> {
    let end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt("integrity header offset overflows"))?;
    bytes
        .get(offset..end)
        .ok_or_else(|| corrupt("integrity header is truncated"))
}
