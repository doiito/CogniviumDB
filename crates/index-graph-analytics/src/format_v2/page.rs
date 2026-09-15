use cognivium_common::{Result, checksum};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey};

use super::bytes::{
    put, put_u16, put_u32, put_u64, read_u16, read_u32, read_u64, reserved_zero, seal_crc,
    verify_crc,
};
use super::envelope::FileSpec;
use super::{corrupt, incompatible, limit};

pub(crate) const PAGE_HEADER_BYTES: usize = 128;
const PAGE_MAGIC: &[u8; 8] = b"CGAPAGE2";
const PAGE_ENVELOPE_VERSION: u8 = 1;
const PAGE_HEADER_CRC_OFFSET: usize = 124;
const COMPRESSION_MINIMUM_SAVINGS: usize = 32;
const MAXIMUM_EXPANSION_RATIO: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum PageKind {
    Data = 1,
    Directory = 2,
    Root = 3,
}

impl PageKind {
    fn parse(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Data),
            2 => Ok(Self::Directory),
            3 => Ok(Self::Root),
            _ => Err(incompatible("v2 graph page kind is unknown")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageHeader {
    pub(crate) kind: PageKind,
    pub(crate) page_id: u64,
    pub(crate) next_offset: u64,
    pub(crate) decoded_bytes: u32,
    pub(crate) encoded_bytes: u32,
    pub(crate) record_count: u32,
    pub(crate) codec: PageCodecKey,
    pub(crate) first_fence: [u8; 32],
    pub(crate) last_fence: [u8; 32],
    pub(crate) decoded_crc: u32,
    pub(crate) encoded_crc: u32,
}

impl PageHeader {
    pub(crate) fn encode(self, spec: FileSpec) -> Result<[u8; PAGE_HEADER_BYTES]> {
        self.validate(spec)?;
        let mut output = [0_u8; PAGE_HEADER_BYTES];
        put(&mut output, 0, PAGE_MAGIC)?;
        output[8] = PAGE_ENVELOPE_VERSION;
        output[9] = self.kind as u8;
        put_u32(&mut output, 12, PAGE_HEADER_BYTES as u32)?;
        put_u64(&mut output, 16, self.page_id)?;
        put_u64(&mut output, 24, self.next_offset)?;
        put_u32(&mut output, 32, self.decoded_bytes)?;
        put_u32(&mut output, 36, self.encoded_bytes)?;
        put_u32(&mut output, 40, self.record_count)?;
        put_u16(&mut output, 44, self.codec.id)?;
        put_u16(&mut output, 46, self.codec.version)?;
        put(&mut output, 48, &self.first_fence)?;
        put(&mut output, 80, &self.last_fence)?;
        put_u32(&mut output, 112, self.decoded_crc)?;
        put_u32(&mut output, 116, self.encoded_crc)?;
        seal_crc(&mut output, PAGE_HEADER_CRC_OFFSET)?;
        Ok(output)
    }

    pub(crate) fn parse(
        input: &[u8],
        spec: FileSpec,
        expected_page_id: u64,
        current_offset: u64,
        footer_offset: u64,
    ) -> Result<Self> {
        if input.len() != PAGE_HEADER_BYTES || input.get(..8) != Some(PAGE_MAGIC) {
            return Err(corrupt("v2 graph page header magic or length differs"));
        }
        if input[8] != PAGE_ENVELOPE_VERSION || read_u32(input, 12)? != PAGE_HEADER_BYTES as u32 {
            return Err(incompatible("v2 graph page envelope identity differs"));
        }
        reserved_zero(input, 10, 12)?;
        reserved_zero(input, 120, 124)?;
        verify_crc(input, PAGE_HEADER_CRC_OFFSET)?;
        let mut first_fence = [0_u8; 32];
        first_fence.copy_from_slice(&input[48..80]);
        let mut last_fence = [0_u8; 32];
        last_fence.copy_from_slice(&input[80..112]);
        let header = Self {
            kind: PageKind::parse(input[9])?,
            page_id: read_u64(input, 16)?,
            next_offset: read_u64(input, 24)?,
            decoded_bytes: read_u32(input, 32)?,
            encoded_bytes: read_u32(input, 36)?,
            record_count: read_u32(input, 40)?,
            codec: PageCodecKey::new(read_u16(input, 44)?, read_u16(input, 46)?),
            first_fence,
            last_fence,
            decoded_crc: read_u32(input, 112)?,
            encoded_crc: read_u32(input, 116)?,
        };
        header.validate(spec)?;
        if header.page_id != expected_page_id {
            return Err(corrupt("v2 graph page id is not contiguous"));
        }
        let physical_end = current_offset
            .checked_add(PAGE_HEADER_BYTES as u64)
            .and_then(|value| value.checked_add(u64::from(header.encoded_bytes)))
            .ok_or_else(|| corrupt("v2 graph page physical range overflow"))?;
        if physical_end > footer_offset
            || (header.next_offset != 0 && header.next_offset != physical_end)
            || ((physical_end == footer_offset) != (header.next_offset == 0))
        {
            return Err(corrupt("v2 graph page chain is not physically contiguous"));
        }
        Ok(header)
    }

    fn validate(self, spec: FileSpec) -> Result<Self> {
        spec.validate()?;
        let no_fence = self.first_fence == [0; 32] && self.last_fence == [0; 32];
        if self.decoded_bytes == 0
            || self.decoded_bytes > spec.page_payload_bytes
            || self.encoded_bytes == 0
            || self.codec.id == 0
            || self.codec.version == 0
            || (self.kind == PageKind::Data && self.record_count == 0)
            || (self.first_fence == [0; 32]) != (self.last_fence == [0; 32])
            || (!no_fence && self.first_fence > self.last_fence)
        {
            return Err(corrupt("v2 graph page shape is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedPage {
    pub(crate) header: PageHeader,
    pub(crate) payload: Vec<u8>,
}

impl EncodedPage {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build(
        spec: FileSpec,
        kind: PageKind,
        page_id: u64,
        current_offset: u64,
        terminal: bool,
        record_count: u32,
        first_fence: [u8; 32],
        last_fence: [u8; 32],
        decoded: &[u8],
        encoders: &mut PageCodecEncoderPool,
    ) -> Result<Self> {
        spec.validate()?;
        if decoded.is_empty() || decoded.len() > spec.page_payload_bytes as usize {
            return Err(limit("v2 decoded page exceeds its configured bound"));
        }
        let (codec, payload) = encode_payload(spec, decoded, encoders)?;
        let physical_end = current_offset
            .checked_add(PAGE_HEADER_BYTES as u64)
            .and_then(|value| value.checked_add(payload.len() as u64))
            .ok_or_else(|| limit("v2 encoded page offset overflow"))?;
        let header = PageHeader {
            kind,
            page_id,
            next_offset: if terminal { 0 } else { physical_end },
            decoded_bytes: u32::try_from(decoded.len())
                .map_err(|_| limit("v2 decoded page length exceeds u32"))?,
            encoded_bytes: u32::try_from(payload.len())
                .map_err(|_| limit("v2 encoded page length exceeds u32"))?,
            record_count,
            codec,
            first_fence,
            last_fence,
            decoded_crc: checksum::hash(decoded),
            encoded_crc: checksum::hash(&payload),
        };
        header.validate(spec)?;
        Ok(Self { header, payload })
    }

    pub(crate) fn wire_bytes(&self, spec: FileSpec) -> Result<Vec<u8>> {
        let header = self.header.encode(spec)?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(PAGE_HEADER_BYTES + self.payload.len())
            .map_err(|_| limit("v2 page wire allocation failed"))?;
        output.extend_from_slice(&header);
        output.extend_from_slice(&self.payload);
        Ok(output)
    }
}

fn encode_payload(
    spec: FileSpec,
    decoded: &[u8],
    encoders: &mut PageCodecEncoderPool,
) -> Result<(PageCodecKey, Vec<u8>)> {
    if spec.default_codec == PageCodecKey::raw() {
        return Ok((PageCodecKey::raw(), decoded.to_vec()));
    }
    let maximum = encoders
        .runtime()
        .registry()
        .require(spec.default_codec)?
        .maximum_encoded_bytes(decoded.len())?;
    let encoded = encoders.encode(
        spec.default_codec,
        decoded,
        spec.page_payload_bytes as usize,
        maximum,
    )?;
    if encoded
        .len()
        .checked_add(COMPRESSION_MINIMUM_SAVINGS)
        .is_some_and(|charged| charged <= decoded.len())
    {
        Ok((spec.default_codec, encoded))
    } else {
        Ok((PageCodecKey::raw(), decoded.to_vec()))
    }
}

pub(crate) fn decode_page(
    header: PageHeader,
    encoded: &[u8],
    spec: FileSpec,
    decoders: &mut PageCodecDecoderPool,
) -> Result<Vec<u8>> {
    header.validate(spec)?;
    if encoded.len() != header.encoded_bytes as usize
        || checksum::hash(encoded) != header.encoded_crc
    {
        return Err(corrupt("v2 encoded page length or CRC differs"));
    }
    let codec = decoders.runtime().registry().require(header.codec)?;
    let maximum_encoded = codec.maximum_encoded_bytes(header.decoded_bytes as usize)?;
    if encoded.len() > maximum_encoded {
        return Err(corrupt("v2 encoded page exceeds codec bound"));
    }
    let decoded = decoders.decode(
        header.codec,
        encoded,
        header.decoded_bytes as usize,
        spec.page_payload_bytes as usize,
        MAXIMUM_EXPANSION_RATIO,
    )?;
    if decoded.len() != header.decoded_bytes as usize
        || checksum::hash(&decoded) != header.decoded_crc
    {
        return Err(corrupt("v2 decoded page length or CRC differs"));
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use cognivium_page_codec::{
        PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
    };

    use super::super::envelope::{FileKind, FileSpec};
    use super::*;

    fn spec(codec: PageCodecKey) -> FileSpec {
        FileSpec {
            kind: FileKind::Topology,
            page_payload_bytes: 32 * 1024,
            default_codec: codec,
            snapshot: 77,
            config_digest: [9; 32],
        }
    }

    #[test]
    fn every_builtin_codec_round_trips_and_keeps_independent_crcs() {
        for key in [
            PageCodecKey::raw(),
            PageCodecKey::lz4_fast(),
            PageCodecKey::zstd_level1(),
        ] {
            let runtime = PageCodecRuntime::isolated_with_builtins();
            let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
            let mut decoders = PageCodecDecoderPool::with_runtime(runtime);
            let decoded = vec![42; 24 * 1024];
            let page = EncodedPage::build(
                spec(key),
                PageKind::Data,
                0,
                128,
                true,
                10,
                [1; 32],
                [2; 32],
                &decoded,
                &mut encoders,
            )
            .unwrap();
            assert_eq!(
                page.wire_bytes(spec(key)).unwrap().len(),
                PAGE_HEADER_BYTES + page.payload.len()
            );
            assert_eq!(
                decode_page(page.header, &page.payload, spec(key), &mut decoders).unwrap(),
                decoded
            );
            let mut damaged = page.payload.clone();
            damaged[0] ^= 1;
            assert_eq!(
                decode_page(page.header, &damaged, spec(key), &mut decoders)
                    .unwrap_err()
                    .code,
                "GRAPH_ANALYTICS_V2_CORRUPT"
            );
        }
    }

    #[test]
    fn incompressible_payload_falls_back_to_raw_deterministically() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime);
        let decoded = (0_u32..8_000)
            .flat_map(u32::to_le_bytes)
            .collect::<Vec<_>>();
        let page = EncodedPage::build(
            spec(PageCodecKey::lz4_fast()),
            PageKind::Data,
            4,
            9_000,
            false,
            8_000,
            [3; 32],
            [4; 32],
            &decoded,
            &mut encoders,
        )
        .unwrap();
        assert_eq!(page.header.codec, PageCodecKey::raw());
        assert_eq!(page.payload, decoded);
        assert_eq!(page.header.next_offset, 9_000 + 128 + 32_000);
    }

    #[test]
    fn page_header_crc_reserved_and_chain_fail_closed() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime);
        let page = EncodedPage::build(
            spec(PageCodecKey::raw()),
            PageKind::Root,
            0,
            128,
            true,
            0,
            [0; 32],
            [0; 32],
            b"root",
            &mut encoders,
        )
        .unwrap();
        let mut header = page.header.encode(spec(PageCodecKey::raw())).unwrap();
        let footer_offset = 128 + 128 + page.payload.len() as u64;
        assert_eq!(
            PageHeader::parse(&header, spec(PageCodecKey::raw()), 0, 128, footer_offset).unwrap(),
            page.header
        );
        header[120] = 1;
        assert!(
            PageHeader::parse(&header, spec(PageCodecKey::raw()), 0, 128, footer_offset).is_err()
        );
    }
}
