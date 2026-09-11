use cognivium_common::{Result, StableError, checksum};

pub const FILE_HEADER_BYTES: usize = 64;
pub const PAGE_HEADER_BYTES: usize = 64;
pub const RECORD_HEADER_BYTES: usize = 16;
const FILE_MAGIC: &[u8; 8] = b"CVRPACK1";
const PAGE_MAGIC: &[u8; 4] = b"CVPG";
pub const FORMAT_VERSION: u16 = 1;
pub const CODEC_RAW: u16 = 0;
pub const CODEC_ZSTD_LEVEL1: u16 = 1;
pub const CODEC_LZ4_FAST: u16 = 2;

#[derive(Debug, Clone, Copy)]
pub struct FileHeader {
    pub page_target: u32,
    pub first_seq: u64,
    pub last_seq: u64,
    pub records: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct PageHeader {
    pub codec: u16,
    pub encoded_bytes: u32,
    pub decoded_bytes: u32,
    pub records: u32,
    pub first_seq: u64,
    pub last_seq: u64,
    pub encoded_crc32: u32,
    pub decoded_crc32: u32,
}

pub fn file_header(header: FileHeader) -> [u8; FILE_HEADER_BYTES] {
    let mut bytes = [0; FILE_HEADER_BYTES];
    bytes[..8].copy_from_slice(FILE_MAGIC);
    put_u16(&mut bytes, 8, FORMAT_VERSION);
    put_u16(&mut bytes, 10, 0);
    put_u32(&mut bytes, 12, FILE_HEADER_BYTES as u32);
    put_u32(&mut bytes, 16, header.page_target);
    put_u64(&mut bytes, 24, header.first_seq);
    put_u64(&mut bytes, 32, header.last_seq);
    put_u64(&mut bytes, 40, header.records);
    let crc = checksum::hash(&bytes[..60]);
    put_u32(&mut bytes, 60, crc);
    bytes
}

pub fn parse_file(bytes: &[u8; FILE_HEADER_BYTES]) -> Result<FileHeader> {
    if &bytes[..8] != FILE_MAGIC
        || get_u16(bytes, 8) != FORMAT_VERSION
        || get_u16(bytes, 10) != 0
        || get_u32(bytes, 12) != FILE_HEADER_BYTES as u32
        || bytes[20..24].iter().any(|byte| *byte != 0)
        || bytes[48..60].iter().any(|byte| *byte != 0)
        || checksum::hash(&bytes[..60]) != get_u32(bytes, 60)
    {
        return Err(corrupt("recovery pack file header is invalid"));
    }
    Ok(FileHeader {
        page_target: get_u32(bytes, 16),
        first_seq: get_u64(bytes, 24),
        last_seq: get_u64(bytes, 32),
        records: get_u64(bytes, 40),
    })
}

pub fn page_header(header: PageHeader) -> [u8; PAGE_HEADER_BYTES] {
    let mut bytes = [0; PAGE_HEADER_BYTES];
    bytes[..4].copy_from_slice(PAGE_MAGIC);
    put_u16(&mut bytes, 4, FORMAT_VERSION);
    put_u16(&mut bytes, 6, header.codec);
    put_u32(&mut bytes, 8, PAGE_HEADER_BYTES as u32);
    put_u32(&mut bytes, 12, header.encoded_bytes);
    put_u32(&mut bytes, 16, header.decoded_bytes);
    put_u32(&mut bytes, 20, header.records);
    put_u64(&mut bytes, 24, header.first_seq);
    put_u64(&mut bytes, 32, header.last_seq);
    put_u32(&mut bytes, 40, header.encoded_crc32);
    put_u32(&mut bytes, 44, header.decoded_crc32);
    let crc = checksum::hash(&bytes[..60]);
    put_u32(&mut bytes, 60, crc);
    bytes
}

pub fn parse_page(bytes: &[u8; PAGE_HEADER_BYTES]) -> Result<PageHeader> {
    let codec = get_u16(bytes, 6);
    if &bytes[..4] != PAGE_MAGIC
        || get_u16(bytes, 4) != FORMAT_VERSION
        || !matches!(codec, CODEC_RAW | CODEC_ZSTD_LEVEL1 | CODEC_LZ4_FAST)
        || get_u32(bytes, 8) != PAGE_HEADER_BYTES as u32
        || bytes[48..60].iter().any(|byte| *byte != 0)
        || checksum::hash(&bytes[..60]) != get_u32(bytes, 60)
    {
        return Err(corrupt("recovery pack page header is invalid"));
    }
    Ok(PageHeader {
        codec,
        encoded_bytes: get_u32(bytes, 12),
        decoded_bytes: get_u32(bytes, 16),
        records: get_u32(bytes, 20),
        first_seq: get_u64(bytes, 24),
        last_seq: get_u64(bytes, 32),
        encoded_crc32: get_u32(bytes, 40),
        decoded_crc32: get_u32(bytes, 44),
    })
}

pub fn push_record(output: &mut Vec<u8>, seq: u64, payload: &[u8]) -> Result<()> {
    let length = u32::try_from(payload.len()).map_err(|_| limit("record length exceeds u32"))?;
    output.extend_from_slice(&seq.to_le_bytes());
    output.extend_from_slice(&length.to_le_bytes());
    output.extend_from_slice(&checksum::hash(payload).to_le_bytes());
    output.extend_from_slice(payload);
    Ok(())
}

pub fn record_header(bytes: &[u8]) -> Result<(u64, usize, u32)> {
    if bytes.len() < RECORD_HEADER_BYTES {
        return Err(corrupt("truncated recovery record header"));
    }
    Ok((
        get_u64(bytes, 0),
        get_u32(bytes, 8) as usize,
        get_u32(bytes, 12),
    ))
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}
fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}
fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}
fn get_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().expect("fixed field"))
}
fn get_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("fixed field"))
}
fn get_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("fixed field"))
}
pub fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("RECOVERY_PACK_CORRUPT", message)
}
pub fn limit(message: impl Into<String>) -> StableError {
    StableError::new("RECOVERY_PACK_LIMIT", message)
}
pub fn io_error(error: std::io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    StableError::new("RECOVERY_PACK_IO", error.to_string())
}

pub fn governed_io_error(error: StableError) -> StableError {
    if error.code == "IO_ERROR" {
        StableError::new("RECOVERY_PACK_IO", error.message)
    } else {
        error
    }
}
