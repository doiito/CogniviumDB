use super::*;

const BLOCK_BYTES: usize = 64;
const BITS_PER_KEY: usize = 12;
const SALTS: [u64; 8] = salts();

#[derive(Debug)]
pub struct BlockedBloom12;

impl BlockedBloom12 {
    fn blocks(key_count: usize) -> Result<usize> {
        key_count
            .checked_mul(BITS_PER_KEY)
            .and_then(|bits| bits.checked_add(511))
            .map(|bits| (bits / 512).max(1))
            .ok_or_else(|| limit("membership key count overflow"))
    }

    fn location(bytes: &[u8], key: Fingerprint) -> Result<(usize, [u64; 8])> {
        let body = bytes
            .len()
            .checked_sub(HEADER_BYTES)
            .ok_or_else(|| corrupt("missing membership header"))?;
        if body == 0 || body % BLOCK_BYTES != 0 {
            return Err(corrupt("invalid blocked membership length"));
        }
        let blocks = body / BLOCK_BYTES;
        let index = ((u128::from(key.low) * blocks as u128) >> 64) as usize;
        let masks = SALTS.map(|salt| 1u64 << (key.high.wrapping_mul(salt) >> 58));
        Ok((HEADER_BYTES + index * BLOCK_BYTES, masks))
    }
}

impl FilterAlgorithm for BlockedBloom12 {
    fn id(&self) -> u16 {
        1
    }
    fn version(&self) -> u16 {
        1
    }
    fn encoded_len(&self, key_count: usize) -> Result<usize> {
        Self::blocks(key_count)?
            .checked_mul(BLOCK_BYTES)
            .and_then(|n| n.checked_add(HEADER_BYTES))
            .filter(|n| *n <= MAX_ENCODED_BYTES)
            .ok_or_else(|| limit("membership filter exceeds format size"))
    }
    fn build(
        &self,
        keys: &mut dyn Iterator<Item = &[u8]>,
        key_count: usize,
        maximum: usize,
    ) -> Result<Vec<u8>> {
        let length = self.encoded_len(key_count)?;
        let mut bytes = Envelope {
            algorithm_id: self.id(),
            algorithm_version: self.version(),
            hash_id: HASH_BLAKE3_128,
            key_count: u64::try_from(key_count).map_err(|_| limit("key count exceeds u64"))?,
            body_bytes: length - HEADER_BYTES,
        }
        .allocate(maximum)?;
        let mut inserted = 0usize;
        for key in keys {
            inserted = inserted
                .checked_add(1)
                .filter(|n| *n <= key_count)
                .ok_or_else(|| corrupt("build received more keys than declared"))?;
            let (start, masks) = Self::location(&bytes, Fingerprint::for_key(key))?;
            for (lane, mask) in masks.into_iter().enumerate() {
                let offset = start + lane * 8;
                let word = u64::from_le_bytes(
                    bytes[offset..offset + 8]
                        .try_into()
                        .expect("validated block"),
                );
                bytes[offset..offset + 8].copy_from_slice(&(word | mask).to_le_bytes());
            }
        }
        if inserted != key_count {
            return Err(corrupt("build received fewer keys than declared"));
        }
        Ok(bytes)
    }
    fn validate(&self, bytes: &[u8]) -> Result<()> {
        let envelope = Envelope::parse(bytes)?;
        if envelope.algorithm_id != self.id()
            || envelope.algorithm_version != self.version()
            || envelope.hash_id != HASH_BLAKE3_128
            || self.encoded_len(
                usize::try_from(envelope.key_count)
                    .map_err(|_| corrupt("key count exceeds address space"))?,
            )? != bytes.len()
        {
            return Err(corrupt(
                "blocked membership identity or length is inconsistent",
            ));
        }
        Ok(())
    }
    fn contains(&self, bytes: &[u8], key: Fingerprint) -> Result<bool> {
        let (start, masks) = Self::location(bytes, key)?;
        for (lane, mask) in masks.into_iter().enumerate() {
            let offset = start + lane * 8;
            let word = u64::from_le_bytes(
                bytes[offset..offset + 8]
                    .try_into()
                    .expect("validated block"),
            );
            if word & mask == 0 {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Fixed unsigned arithmetic is part of algorithm 1/version 1, not a process seed.
const fn salts() -> [u64; 8] {
    let mut result = [0; 8];
    let mut lane = 0;
    let mut state = 0x434f_474e_4956_4955u64;
    while lane < 8 {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = state;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        result[lane] = (value ^ (value >> 31)) | 1;
        lane += 1;
    }
    result
}
