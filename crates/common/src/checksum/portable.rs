//! Reflected IEEE slicing-by-8. Tables are derived at compile time, not copied.
const TABLE: [[u32; 256]; 8] = tables();

const fn tables() -> [[u32; 256]; 8] {
    let mut tables = [[0; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut value = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            value = (value >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(value & 1));
            bit += 1;
        }
        tables[0][byte] = value;
        byte += 1;
    }
    let mut slice = 1;
    while slice < 8 {
        byte = 0;
        while byte < 256 {
            let value = tables[slice - 1][byte];
            tables[slice][byte] = (value >> 8) ^ tables[0][(value & 255) as usize];
            byte += 1;
        }
        slice += 1;
    }
    tables
}

pub(super) fn update(mut crc: u32, bytes: &[u8]) -> u32 {
    let mut chunks = bytes.chunks_exact(8);
    for block in &mut chunks {
        let low = u32::from_le_bytes(block[..4].try_into().expect("exact eight-byte chunk")) ^ crc;
        crc = TABLE[7][(low & 255) as usize]
            ^ TABLE[6][((low >> 8) & 255) as usize]
            ^ TABLE[5][((low >> 16) & 255) as usize]
            ^ TABLE[4][(low >> 24) as usize]
            ^ TABLE[3][block[4] as usize]
            ^ TABLE[2][block[5] as usize]
            ^ TABLE[1][block[6] as usize]
            ^ TABLE[0][block[7] as usize];
    }
    for &byte in chunks.remainder() {
        crc = (crc >> 8) ^ TABLE[0][((crc ^ u32::from(byte)) & 255) as usize];
    }
    crc
}
