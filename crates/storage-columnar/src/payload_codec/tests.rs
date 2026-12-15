use super::*;
use std::sync::Arc;

use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRegistry};

fn decoder_pool() -> PageCodecDecoderPool {
    PageCodecDecoderPool::new(Arc::new(PageCodecRegistry::with_builtins()))
}

fn descriptor(bytes: &[u8], decoded: &[u8], codec_id: u16) -> PageDescriptor {
    PageDescriptor {
        decoded_len: decoded.len(),
        codec_id,
        codec_version: PAGE_CODEC_VERSION,
        encoded_crc32: checksum::hash(bytes),
        decoded_crc32: checksum::hash(decoded),
    }
}

#[test]
fn raw_validates_both_crc_declarations_lengths_and_version() {
    let bytes = b"123456789";
    let page = descriptor(bytes, bytes, PAGE_CODEC_RAW);
    let limits = ColumnarLimits::default();
    let mut decoder = decoder_pool();
    assert_eq!(
        decode_checked(bytes, page, &limits, &mut decoder).unwrap(),
        bytes
    );
    for corrupt_page in [
        PageDescriptor {
            encoded_crc32: page.encoded_crc32 ^ 1,
            ..page
        },
        PageDescriptor {
            decoded_crc32: page.decoded_crc32 ^ 1,
            ..page
        },
        PageDescriptor {
            decoded_len: bytes.len() + 1,
            ..page
        },
        PageDescriptor {
            decoded_len: bytes.len() - 1,
            ..page
        },
    ] {
        assert_eq!(
            decode_checked(bytes, corrupt_page, &limits, &mut decoder)
                .unwrap_err()
                .code,
            "COLUMNAR_CORRUPT"
        );
    }
    for corrupt_page in [
        PageDescriptor {
            codec_version: 0,
            ..page
        },
        PageDescriptor {
            codec_id: 0,
            ..page
        },
        PageDescriptor {
            codec_id: u16::MAX,
            ..page
        },
    ] {
        assert_eq!(
            decode_checked(bytes, corrupt_page, &limits, &mut decoder)
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
    }
    let mut changed = bytes.to_vec();
    changed[0] ^= 1;
    assert_eq!(
        decode_checked(&changed, page, &limits, &mut decoder)
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );
    assert_eq!(
        decode_checked(
            bytes,
            PageDescriptor {
                decoded_len: 0,
                ..page
            },
            &limits,
            &mut decoder
        )
        .unwrap_err()
        .code,
        "COLUMNAR_LIMIT"
    );
}

#[test]
fn accounted_page_borrows_only_checked_raw_input_and_owns_compressed_bytes() {
    let limits = ColumnarLimits::default();
    let mut decoder = decoder_pool();
    let mut usage = PayloadCodecUsage::default();
    let source = (0..32_770).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    let bytes = &source[1..32_769];
    let page = descriptor(bytes, bytes, PAGE_CODEC_RAW);
    let raw = decode_checked_accounted(bytes, page, &limits, &mut decoder, &mut usage).unwrap();
    assert!(matches!(raw, Cow::Borrowed(slice) if std::ptr::eq(slice, bytes)));
    assert_eq!(decoder.sessions(), 0);
    let encoded = zstd::bulk::compress(bytes, 1).unwrap();
    let compressed = descriptor(&encoded, bytes, PAGE_CODEC_ZSTD);
    let result =
        decode_checked_accounted(&encoded, compressed, &limits, &mut decoder, &mut usage).unwrap();
    assert!(matches!(result, Cow::Owned(_)));
    assert_eq!(result.as_ref(), bytes);
    assert_eq!(usage.raw_pages, 1);
    assert_eq!(usage.compressed_pages, 1);
    assert_eq!(usage.encoded_crc_calls, 2);
    assert_eq!(
        usage.encoded_crc_bytes,
        (bytes.len() + encoded.len()) as u64
    );
    assert_eq!(usage.decoded_crc_calls, 1);
    assert_eq!(usage.decoded_crc_bytes, bytes.len() as u64);
    assert_eq!(usage.codec_decode.calls, 1);
    assert_eq!(usage.errors, 0);
    assert!(usage.invariants_hold());
}

#[test]
fn raw_checksum_errors_precede_version_and_length_without_decoder_work() {
    let limits = ColumnarLimits::default();
    let mut decoder = decoder_pool();
    let mut usage = PayloadCodecUsage::default();
    let bytes = b"123456789";
    let mut page = descriptor(bytes, bytes, PAGE_CODEC_RAW);
    page.codec_version = 0;
    page.decoded_len = 0;
    page.encoded_crc32 ^= 1;
    page.decoded_crc32 ^= 1;
    for (code, message) in [
        ("COLUMNAR_CORRUPT", "encoded payload page checksum"),
        ("COLUMNAR_CORRUPT", "decoded payload page checksum"),
        ("INCOMPATIBLE_FORMAT", "codec version"),
        ("COLUMNAR_LIMIT", "expansion"),
    ] {
        let error =
            decode_checked_accounted(bytes, page, &limits, &mut decoder, &mut usage).unwrap_err();
        assert_eq!(error.code, code);
        assert!(error.message.contains(message));
        match usage.errors {
            1 => page.encoded_crc32 ^= 1,
            2 => page.decoded_crc32 ^= 1,
            3 => page.codec_version = PAGE_CODEC_VERSION,
            _ => {}
        }
    }
    assert_eq!(usage.errors, 4);
    assert_eq!(usage.raw_pages, 4);
    assert_eq!(usage.encoded_crc_calls, 4);
    assert_eq!(usage.decoded_crc_calls, 0);
    assert_eq!(usage.codec_decode.calls, 0);
    assert_eq!(decoder.sessions(), 0);
    assert!(usage.invariants_hold());
}

#[test]
fn compressed_crc_checks_cannot_be_coalesced_and_expansion_is_bounded() {
    let bytes: Vec<_> = (0..32768).map(|index| (index % 251) as u8).collect();
    let encoded = zstd::bulk::compress(&bytes, 1).unwrap();
    let page = descriptor(&encoded, &bytes, PAGE_CODEC_ZSTD);
    assert_ne!(page.encoded_crc32, page.decoded_crc32);
    let limits = ColumnarLimits::default();
    let mut decoder = decoder_pool();
    assert_eq!(
        decode_checked(&encoded, page, &limits, &mut decoder).unwrap(),
        bytes
    );
    assert_eq!(decoder.sessions(), 1);
    for bad_page in [
        PageDescriptor {
            encoded_crc32: page.encoded_crc32 ^ 1,
            ..page
        },
        PageDescriptor {
            decoded_crc32: page.decoded_crc32 ^ 1,
            ..page
        },
        PageDescriptor {
            decoded_crc32: page.encoded_crc32,
            ..page
        },
        PageDescriptor {
            decoded_len: page.decoded_len + 1,
            ..page
        },
    ] {
        assert!(decode_checked(&encoded, bad_page, &limits, &mut decoder).is_err());
    }
    let small = ColumnarLimits {
        max_page_expansion_ratio: 2,
        ..limits.clone()
    };
    assert_eq!(
        decode_checked(&encoded, page, &small, &mut decoder)
            .unwrap_err()
            .code,
        "COLUMNAR_LIMIT"
    );
    let bad_stream = vec![0; encoded.len()];
    let bad_page = PageDescriptor {
        encoded_crc32: checksum::hash(&bad_stream),
        ..page
    };
    assert_eq!(
        decode_checked(&bad_stream, bad_page, &limits, &mut decoder)
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );
}

#[test]
fn shared_checked_decoder_matches_legacy_two_hash_oracle() {
    let limits = ColumnarLimits::default();
    let mut encoder = zstd::bulk::Compressor::new(1).unwrap();
    let mut decoder = decoder_pool();
    for length in [1, 7, 8, 63, 64, 127, 128, 4096, 32768] {
        let bytes: Vec<_> = (0..length).map(|index| (index % 251) as u8).collect();
        for codec in [PAGE_CODEC_RAW, PAGE_CODEC_ZSTD] {
            let encoded = if codec == PAGE_CODEC_RAW {
                bytes.clone()
            } else {
                encoder.compress(&bytes).unwrap()
            };
            let page = descriptor(&encoded, &bytes, codec);
            assert_eq!(checksum::hash(&encoded), page.encoded_crc32);
            let legacy = decode_payload_page(
                &encoded,
                length,
                codec,
                PAGE_CODEC_VERSION,
                &limits,
                &mut decoder,
            )
            .unwrap();
            assert_eq!(checksum::hash(&legacy), page.decoded_crc32);
            assert_eq!(
                decode_checked(&encoded, page, &limits, &mut decoder).unwrap(),
                legacy.as_ref()
            );
            assert_eq!(legacy.as_ref(), bytes);
        }
    }
}
