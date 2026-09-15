use cognivium_common::Result;
use cognivium_page_codec::PageCodecKey;

use super::bytes::{
    put, put_u16, put_u32, put_u64, read_u16, read_u32, read_u64, reserved_zero, seal_crc,
    verify_crc,
};
use super::{corrupt, incompatible, limit};

pub(crate) const FILE_HEADER_BYTES: usize = 128;
pub(crate) const FILE_FOOTER_BYTES: usize = 192;
const HEADER_MAGIC: &[u8; 8] = b"CGAPGV2\0";
const FOOTER_MAGIC: &[u8; 8] = b"CGAPEND2";
const FORMAT_MAJOR: u16 = 2;
const FORMAT_MINOR: u16 = 0;
const LITTLE_ENDIAN_ID: u8 = 1;
const CRC32_ISO_HDLC_ID: u16 = 1;
const HEADER_CRC_OFFSET: usize = 124;
const FOOTER_CRC_OFFSET: usize = 188;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum FileKind {
    Vertices = 1,
    Topology = 2,
    Scores = 3,
    Memberships = 4,
    WeightedLevel = 5,
}

impl FileKind {
    fn parse(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Vertices),
            2 => Ok(Self::Topology),
            3 => Ok(Self::Scores),
            4 => Ok(Self::Memberships),
            5 => Ok(Self::WeightedLevel),
            _ => Err(incompatible("v2 graph file kind is unknown")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileSpec {
    pub(crate) kind: FileKind,
    pub(crate) page_payload_bytes: u32,
    pub(crate) default_codec: PageCodecKey,
    pub(crate) snapshot: u64,
    pub(crate) config_digest: [u8; 32],
}

impl FileSpec {
    pub(crate) fn validate(self) -> Result<Self> {
        if !(32 * 1024..=64 * 1024).contains(&self.page_payload_bytes)
            || !self.page_payload_bytes.is_power_of_two()
            || self.default_codec.id == 0
            || self.default_codec.version == 0
            || self.config_digest == [0; 32]
        {
            return Err(limit("v2 graph file specification is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileLayout {
    pub(crate) root_page_count: u32,
    pub(crate) root_offset: u64,
    pub(crate) root_encoded_span_bytes: u64,
    pub(crate) root_decoded_bytes: u64,
    pub(crate) record_count: u64,
    pub(crate) page_count: u64,
    pub(crate) total_decoded_page_bytes: u64,
}

impl FileLayout {
    pub(crate) fn validate(self) -> Result<Self> {
        if self.root_page_count == 0
            || self.root_offset < FILE_HEADER_BYTES as u64
            || self.root_encoded_span_bytes < 128
            || self.root_decoded_bytes == 0
            || u64::from(self.root_page_count) > self.page_count
            || self.root_decoded_bytes > self.total_decoded_page_bytes
        {
            return Err(limit("v2 graph file layout is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileHeader {
    pub(crate) spec: FileSpec,
    pub(crate) layout: FileLayout,
}

impl FileHeader {
    pub(crate) fn encode(self) -> Result<[u8; FILE_HEADER_BYTES]> {
        self.spec.validate()?;
        self.layout.validate()?;
        let mut output = [0_u8; FILE_HEADER_BYTES];
        put(&mut output, 0, HEADER_MAGIC)?;
        put_u16(&mut output, 8, FORMAT_MAJOR)?;
        put_u16(&mut output, 10, FORMAT_MINOR)?;
        output[12] = LITTLE_ENDIAN_ID;
        output[13] = self.spec.kind as u8;
        put_u32(&mut output, 16, self.spec.page_payload_bytes)?;
        put_u16(&mut output, 20, self.spec.default_codec.id)?;
        put_u16(&mut output, 22, self.spec.default_codec.version)?;
        put_u16(&mut output, 24, CRC32_ISO_HDLC_ID)?;
        put_u16(&mut output, 26, FILE_HEADER_BYTES as u16)?;
        put_u32(&mut output, 28, self.layout.root_page_count)?;
        put_u64(&mut output, 32, self.layout.root_offset)?;
        put_u64(&mut output, 40, self.layout.root_encoded_span_bytes)?;
        put_u64(&mut output, 48, self.layout.root_decoded_bytes)?;
        put_u64(&mut output, 56, self.layout.record_count)?;
        put_u64(&mut output, 64, self.layout.page_count)?;
        put_u64(&mut output, 72, self.layout.total_decoded_page_bytes)?;
        put_u64(&mut output, 80, self.spec.snapshot)?;
        put(&mut output, 88, &self.spec.config_digest)?;
        seal_crc(&mut output, HEADER_CRC_OFFSET)?;
        Ok(output)
    }

    pub(crate) fn parse(input: &[u8]) -> Result<Self> {
        if input.len() != FILE_HEADER_BYTES || input.get(..8) != Some(HEADER_MAGIC) {
            return Err(incompatible("v2 graph file header magic or length differs"));
        }
        if read_u16(input, 8)? != FORMAT_MAJOR
            || read_u16(input, 10)? != FORMAT_MINOR
            || input[12] != LITTLE_ENDIAN_ID
            || read_u16(input, 24)? != CRC32_ISO_HDLC_ID
            || read_u16(input, 26)? != FILE_HEADER_BYTES as u16
        {
            return Err(incompatible("v2 graph file header identity differs"));
        }
        reserved_zero(input, 14, 16)?;
        reserved_zero(input, 120, 124)?;
        verify_crc(input, HEADER_CRC_OFFSET)?;
        let mut config_digest = [0_u8; 32];
        config_digest.copy_from_slice(&input[88..120]);
        Ok(Self {
            spec: FileSpec {
                kind: FileKind::parse(input[13])?,
                page_payload_bytes: read_u32(input, 16)?,
                default_codec: PageCodecKey::new(read_u16(input, 20)?, read_u16(input, 22)?),
                snapshot: read_u64(input, 80)?,
                config_digest,
            }
            .validate()?,
            layout: FileLayout {
                root_page_count: read_u32(input, 28)?,
                root_offset: read_u64(input, 32)?,
                root_encoded_span_bytes: read_u64(input, 40)?,
                root_decoded_bytes: read_u64(input, 48)?,
                record_count: read_u64(input, 56)?,
                page_count: read_u64(input, 64)?,
                total_decoded_page_bytes: read_u64(input, 72)?,
            }
            .validate()?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileFooter {
    pub(crate) spec: FileSpec,
    pub(crate) layout: FileLayout,
    pub(crate) file_bytes: u64,
    pub(crate) root_digest: [u8; 32],
    pub(crate) content_digest: [u8; 32],
}

impl FileFooter {
    pub(crate) fn encode(self) -> Result<[u8; FILE_FOOTER_BYTES]> {
        self.validate()?;
        let mut output = [0_u8; FILE_FOOTER_BYTES];
        put(&mut output, 0, FOOTER_MAGIC)?;
        put_u16(&mut output, 8, FORMAT_MAJOR)?;
        put_u16(&mut output, 10, FORMAT_MINOR)?;
        output[12] = self.spec.kind as u8;
        put_u64(&mut output, 16, self.file_bytes)?;
        put_u64(&mut output, 24, self.layout.root_offset)?;
        put_u64(&mut output, 32, self.layout.root_encoded_span_bytes)?;
        put_u64(&mut output, 40, self.layout.root_decoded_bytes)?;
        put_u64(&mut output, 48, self.layout.record_count)?;
        put_u64(&mut output, 56, self.layout.page_count)?;
        put_u64(&mut output, 64, self.layout.total_decoded_page_bytes)?;
        put_u64(&mut output, 72, self.spec.snapshot)?;
        put(&mut output, 80, &self.spec.config_digest)?;
        put(&mut output, 112, &self.root_digest)?;
        put(&mut output, 144, &self.content_digest)?;
        seal_crc(&mut output, FOOTER_CRC_OFFSET)?;
        Ok(output)
    }

    pub(crate) fn parse(input: &[u8], header: FileHeader, actual_bytes: u64) -> Result<Self> {
        if input.len() != FILE_FOOTER_BYTES || input.get(..8) != Some(FOOTER_MAGIC) {
            return Err(incompatible("v2 graph file footer magic or length differs"));
        }
        if read_u16(input, 8)? != FORMAT_MAJOR || read_u16(input, 10)? != FORMAT_MINOR {
            return Err(incompatible("v2 graph file footer version differs"));
        }
        reserved_zero(input, 13, 16)?;
        reserved_zero(input, 176, 188)?;
        verify_crc(input, FOOTER_CRC_OFFSET)?;
        let mut config_digest = [0_u8; 32];
        config_digest.copy_from_slice(&input[80..112]);
        let mut root_digest = [0_u8; 32];
        root_digest.copy_from_slice(&input[112..144]);
        let mut content_digest = [0_u8; 32];
        content_digest.copy_from_slice(&input[144..176]);
        let kind = FileKind::parse(input[12])?;
        let snapshot = read_u64(input, 72)?;
        let layout = FileLayout {
            root_page_count: header.layout.root_page_count,
            root_offset: read_u64(input, 24)?,
            root_encoded_span_bytes: read_u64(input, 32)?,
            root_decoded_bytes: read_u64(input, 40)?,
            record_count: read_u64(input, 48)?,
            page_count: read_u64(input, 56)?,
            total_decoded_page_bytes: read_u64(input, 64)?,
        };
        let footer = Self {
            spec: header.spec,
            layout,
            file_bytes: read_u64(input, 16)?,
            root_digest,
            content_digest,
        };
        if kind != header.spec.kind
            || snapshot != header.spec.snapshot
            || config_digest != header.spec.config_digest
            || footer.layout.root_offset != header.layout.root_offset
            || footer.layout.root_encoded_span_bytes != header.layout.root_encoded_span_bytes
            || footer.layout.root_decoded_bytes != header.layout.root_decoded_bytes
            || footer.layout.record_count != header.layout.record_count
            || footer.layout.page_count != header.layout.page_count
            || footer.layout.total_decoded_page_bytes != header.layout.total_decoded_page_bytes
            || footer.file_bytes != actual_bytes
        {
            return Err(corrupt("v2 graph file header and footer disagree"));
        }
        footer.validate()
    }

    fn validate(self) -> Result<Self> {
        self.spec.validate()?;
        self.layout.validate()?;
        self.validate_footer_only()
    }

    fn validate_footer_only(self) -> Result<Self> {
        if self.file_bytes < (FILE_HEADER_BYTES + FILE_FOOTER_BYTES) as u64
            || self.root_digest == [0; 32]
            || self.content_digest == [0; 32]
        {
            return Err(corrupt("v2 graph file footer values are invalid"));
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(kind: FileKind) -> FileSpec {
        FileSpec {
            kind,
            page_payload_bytes: 32 * 1024,
            default_codec: PageCodecKey::lz4_fast(),
            snapshot: 91,
            config_digest: [7; 32],
        }
    }

    fn layout() -> FileLayout {
        FileLayout {
            root_page_count: 2,
            root_offset: 4_096,
            root_encoded_span_bytes: 1_024,
            root_decoded_bytes: 1_500,
            record_count: 800,
            page_count: 7,
            total_decoded_page_bytes: 98_000,
        }
    }

    #[test]
    fn file_header_is_exact_round_trip_and_reserved_bytes_fail() {
        for kind in [
            FileKind::Vertices,
            FileKind::Topology,
            FileKind::Scores,
            FileKind::Memberships,
        ] {
            let header = FileHeader {
                spec: spec(kind),
                layout: layout(),
            };
            let mut encoded = header.encode().unwrap();
            assert_eq!(FileHeader::parse(&encoded).unwrap(), header);
            assert_eq!(&encoded[..8], HEADER_MAGIC);
            assert_eq!(&encoded[16..20], &(32_u32 * 1024).to_le_bytes());
            assert_eq!(&encoded[32..40], &4_096_u64.to_le_bytes());
            encoded[120] = 1;
            assert_eq!(
                FileHeader::parse(&encoded).unwrap_err().code,
                "GRAPH_ANALYTICS_V2_CORRUPT"
            );
        }
    }

    #[test]
    fn footer_repeats_header_identity_and_rejects_cross_file_binding() {
        let header = FileHeader {
            spec: spec(FileKind::Topology),
            layout: layout(),
        };
        let footer = FileFooter {
            spec: header.spec,
            layout: header.layout,
            file_bytes: 8_192,
            root_digest: [3; 32],
            content_digest: [5; 32],
        };
        let encoded = footer.encode().unwrap();
        assert_eq!(FileFooter::parse(&encoded, header, 8_192).unwrap(), footer);
        let wrong = FileHeader {
            spec: spec(FileKind::Vertices),
            layout: layout(),
        };
        assert_eq!(
            FileFooter::parse(&encoded, wrong, 8_192).unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CORRUPT"
        );
        assert_eq!(
            FileFooter::parse(&encoded, header, 8_193).unwrap_err().code,
            "GRAPH_ANALYTICS_V2_CORRUPT"
        );
    }

    #[test]
    fn raw_header_bytes_have_a_cross_architecture_golden_digest() {
        let encoded = FileHeader {
            spec: spec(FileKind::Topology),
            layout: layout(),
        }
        .encode()
        .unwrap();
        assert_eq!(
            blake3::hash(&encoded).to_hex().as_str(),
            "cecb0a58149f375b97b18057aca1debc6faf71010a2f979b78a91ea6ec166869"
        );
    }
}
