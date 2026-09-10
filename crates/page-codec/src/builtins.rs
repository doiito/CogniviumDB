use cognivium_common::{Result, StableError};

use crate::registry::{PageCodec, PageCodecDecoder, PageCodecEncoder, PageCodecKey, invalid};

#[derive(Debug)]
pub(crate) struct RawCodec;

#[derive(Debug)]
struct RawSession;

impl PageCodec for RawCodec {
    fn key(&self) -> PageCodecKey {
        PageCodecKey::raw()
    }

    fn name(&self) -> &'static str {
        "raw"
    }

    fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
        Ok(decoded_bytes)
    }

    fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
        Ok(Box::new(RawSession))
    }

    fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
        Ok(Box::new(RawSession))
    }
}

impl PageCodecEncoder for RawSession {
    fn encode(&mut self, decoded: &[u8]) -> Result<Vec<u8>> {
        Ok(decoded.to_vec())
    }
}

impl PageCodecDecoder for RawSession {
    fn decode(&mut self, encoded: &[u8], decoded_bytes: usize) -> Result<Vec<u8>> {
        if encoded.len() != decoded_bytes {
            return Err(invalid("raw page lengths disagree"));
        }
        Ok(encoded.to_vec())
    }
}

#[derive(Debug)]
pub(crate) struct ZstdLevel1Codec;

struct ZstdEncoder(zstd::bulk::Compressor<'static>);

struct ZstdDecoder(zstd::bulk::Decompressor<'static>);

impl std::fmt::Debug for ZstdEncoder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ZstdEncoder")
    }
}

impl std::fmt::Debug for ZstdDecoder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ZstdDecoder")
    }
}

impl PageCodec for ZstdLevel1Codec {
    fn key(&self) -> PageCodecKey {
        PageCodecKey::zstd_level1()
    }

    fn name(&self) -> &'static str {
        "zstd_level1"
    }

    fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
        Ok(zstd::zstd_safe::compress_bound(decoded_bytes))
    }

    fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
        zstd::bulk::Compressor::new(1)
            .map(|value| Box::new(ZstdEncoder(value)) as Box<dyn PageCodecEncoder>)
            .map_err(codec_error)
    }

    fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
        zstd::bulk::Decompressor::new()
            .map(|value| Box::new(ZstdDecoder(value)) as Box<dyn PageCodecDecoder>)
            .map_err(codec_error)
    }
}

impl PageCodecEncoder for ZstdEncoder {
    fn encode(&mut self, decoded: &[u8]) -> Result<Vec<u8>> {
        self.0.compress(decoded).map_err(codec_error)
    }
}

impl PageCodecDecoder for ZstdDecoder {
    fn decode(&mut self, encoded: &[u8], decoded_bytes: usize) -> Result<Vec<u8>> {
        self.0
            .decompress(encoded, decoded_bytes)
            .map_err(codec_error)
    }
}

fn codec_error(error: std::io::Error) -> StableError {
    StableError::new("PAGE_CODEC_FAILURE", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtins_round_trip_boundaries() {
        for codec in [
            &RawCodec as &dyn PageCodec,
            &ZstdLevel1Codec as &dyn PageCodec,
        ] {
            let mut encoder = codec.encoder().unwrap();
            let mut decoder = codec.decoder().unwrap();
            for size in [0, 1, 7, 8, 127, 128, 32 * 1024, 64 * 1024] {
                let input: Vec<_> = (0..size).map(|index| (index % 251) as u8).collect();
                let encoded = encoder.encode(&input).unwrap();
                assert!(encoded.len() <= codec.maximum_encoded_bytes(size).unwrap());
                assert_eq!(decoder.decode(&encoded, size).unwrap(), input);
            }
        }
    }
}
