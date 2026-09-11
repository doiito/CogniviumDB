use std::mem::size_of;

use cognivium_common::{Result, StableError};
use lz4_flex::block::{
    CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};

use crate::registry::{PageCodec, PageCodecDecoder, PageCodecEncoder, PageCodecKey, invalid};

const LARGE_TABLE_HEAP_BYTES: usize = 4 * 1024 * size_of::<u32>();
const ENCODER_SESSION_BYTES: usize = LARGE_TABLE_HEAP_BYTES + size_of::<CompressTable>();
const DECODER_SESSION_BYTES: usize = 64;

#[derive(Debug)]
pub(crate) struct Lz4FastCodec;

struct Lz4FastEncoder {
    table: CompressTable,
}

#[derive(Debug)]
struct Lz4FastDecoder;

impl std::fmt::Debug for Lz4FastEncoder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Lz4FastEncoder")
    }
}

impl PageCodec for Lz4FastCodec {
    fn key(&self) -> PageCodecKey {
        PageCodecKey::lz4_fast()
    }

    fn name(&self) -> &'static str {
        "lz4_fast"
    }

    fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
        let bound = decoded_bytes
            .checked_mul(110)
            .map(|bytes| bytes / 100)
            .and_then(|bytes| bytes.checked_add(20))
            .filter(|bytes| *bytes <= isize::MAX as usize)
            .ok_or_else(|| invalid("lz4 maximum encoded byte bound overflows"))?;
        debug_assert_eq!(bound, get_maximum_output_size(decoded_bytes));
        Ok(bound)
    }

    fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
        Ok(ENCODER_SESSION_BYTES)
    }

    fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
        Ok(DECODER_SESSION_BYTES)
    }

    fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
        Ok(Box::new(Lz4FastEncoder {
            table: CompressTable::large(),
        }))
    }

    fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
        Ok(Box::new(Lz4FastDecoder))
    }
}

impl PageCodecEncoder for Lz4FastEncoder {
    fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
        let start = encoded.len();
        let bound = Lz4FastCodec.maximum_encoded_bytes(decoded.len())?;
        let end = start
            .checked_add(bound)
            .ok_or_else(|| invalid("lz4 output length overflows"))?;
        encoded.resize(end, 0);
        match compress_into_with_table(decoded, &mut encoded[start..], &mut self.table) {
            Ok(written) if written <= bound => {
                encoded.truncate(start + written);
                Ok(())
            }
            Ok(_) => {
                encoded.truncate(start);
                Err(codec_failure("lz4 encoder exceeded its output bound"))
            }
            Err(error) => {
                encoded.truncate(start);
                Err(codec_failure(error))
            }
        }
    }

    fn retained_memory_bytes(&mut self) -> usize {
        ENCODER_SESSION_BYTES
    }
}

impl PageCodecDecoder for Lz4FastDecoder {
    fn decode_into(
        &mut self,
        encoded: &[u8],
        decoded_bytes: usize,
        decoded: &mut Vec<u8>,
    ) -> Result<()> {
        let start = decoded.len();
        let end = start
            .checked_add(decoded_bytes)
            .ok_or_else(|| invalid("lz4 decoded output length overflows"))?;
        decoded.resize(end, 0);
        match decompress_into(encoded, &mut decoded[start..]) {
            Ok(written) if written == decoded_bytes => Ok(()),
            Ok(_) => {
                decoded.truncate(start);
                Err(codec_failure(
                    "lz4 decoded length does not match its declaration",
                ))
            }
            Err(error) => {
                decoded.truncate(start);
                Err(codec_failure(error))
            }
        }
    }

    fn retained_memory_bytes(&mut self) -> usize {
        DECODER_SESSION_BYTES
    }
}

fn codec_failure(error: impl std::fmt::Display) -> StableError {
    StableError::new("PAGE_CODEC_FAILURE", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(size: usize, seed: u64) -> Vec<u8> {
        let mut state = seed;
        (0..size)
            .map(|index| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                if index % 113 < 89 {
                    (index % 17) as u8
                } else {
                    state as u8
                }
            })
            .collect()
    }

    #[test]
    fn round_trips_boundaries_and_reused_sessions_deterministically() {
        let codec = Lz4FastCodec;
        let mut encoder = codec.encoder().unwrap();
        let mut decoder = codec.decoder().unwrap();
        for size in [
            0,
            1,
            12,
            13,
            127,
            128,
            4096,
            16 * 1024,
            32 * 1024,
            65_535,
            65_536,
        ] {
            let input = bytes(size, 0x5eed_u64 ^ size as u64);
            let mut first = b"prefix".to_vec();
            encoder.encode_into(&input, &mut first).unwrap();
            let mut second = Vec::new();
            encoder.encode_into(&input, &mut second).unwrap();
            assert_eq!(&first[6..], second);
            assert!(second.len() <= codec.maximum_encoded_bytes(size).unwrap());

            let mut decoded = b"prefix".to_vec();
            decoder.decode_into(&second, size, &mut decoded).unwrap();
            assert_eq!(&decoded[..6], b"prefix");
            assert_eq!(&decoded[6..], input);
        }
        assert_eq!(
            encoder.retained_memory_bytes(),
            codec.encoder_session_memory_bound(65_536).unwrap()
        );
        assert_eq!(
            decoder.retained_memory_bytes(),
            codec.decoder_session_memory_bound(65_536).unwrap()
        );
    }

    #[test]
    fn rejects_corruption_and_wrong_decoded_lengths_without_stale_output() {
        let codec = Lz4FastCodec;
        let input = vec![7_u8; 32 * 1024];
        let mut encoder = codec.encoder().unwrap();
        let mut encoded = Vec::new();
        encoder.encode_into(&input, &mut encoded).unwrap();

        let mut decoder = codec.decoder().unwrap();
        for decoded_bytes in [input.len() - 1, input.len() + 1] {
            let mut output = b"prefix".to_vec();
            assert!(
                decoder
                    .decode_into(&encoded, decoded_bytes, &mut output)
                    .is_err()
            );
            assert_eq!(output, b"prefix");
        }
        encoded.truncate(encoded.len() / 2);
        let mut output = b"prefix".to_vec();
        assert!(
            decoder
                .decode_into(&encoded, input.len(), &mut output)
                .is_err()
        );
        assert_eq!(output, b"prefix");
    }

    #[test]
    fn maximum_output_bound_is_checked_before_calling_the_dependency() {
        let codec = Lz4FastCodec;
        assert_eq!(codec.maximum_encoded_bytes(0).unwrap(), 20);
        assert_eq!(
            codec.maximum_encoded_bytes(65_536).unwrap(),
            get_maximum_output_size(65_536)
        );
        assert!(codec.maximum_encoded_bytes(usize::MAX).is_err());
    }
}
