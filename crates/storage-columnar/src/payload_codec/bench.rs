use std::hint::black_box;
use std::time::Instant;

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_testkit::benchmark::{
    distribution, paired_change_ci95, report_from_env, write_report,
};
use serde_json::json;

use super::*;
use crate::{PayloadCompression, format_v3};

fn legacy_checked(
    encoded: &[u8],
    page: PageDescriptor,
    limits: &ColumnarLimits,
    decoder: &mut Option<zstd::bulk::Decompressor<'static>>,
) -> Result<Vec<u8>> {
    if checksum::hash(encoded) != page.encoded_crc32 {
        return Err(corrupt("v3 encoded payload page checksum is invalid"));
    }
    let decoded = match page.codec_id {
        PAGE_CODEC_RAW if encoded.len() == page.decoded_len => encoded.to_vec(),
        PAGE_CODEC_RAW => return Err(corrupt("v3 raw payload page length is invalid")),
        PAGE_CODEC_ZSTD => {
            if decoder.is_none() {
                *decoder = Some(zstd::bulk::Decompressor::new().map_err(codec_error_io)?);
            }
            decoder
                .as_mut()
                .expect("legacy decoder initialized above")
                .decompress(encoded, page.decoded_len)
                .map_err(codec_error_io)?
        }
        _ => return Err(corrupt("legacy payload codec is unsupported")),
    };
    if decoded.len() != page.decoded_len
        || page.decoded_len > limits.payload_page_bytes
        || page.decoded_len
            > encoded
                .len()
                .saturating_mul(limits.max_page_expansion_ratio)
    {
        return Err(limit(
            "legacy payload page expansion exceeds configured limits",
        ));
    }
    if checksum::hash(&decoded) != page.decoded_crc32 {
        return Err(corrupt("v3 decoded payload page checksum is invalid"));
    }
    Ok(decoded)
}

fn codec_error_io(error: std::io::Error) -> StableError {
    corrupt(&error.to_string())
}

#[test]
#[ignore = "requires new COGNIVIUM_CODEC_BENCH_REPORT on persistent storage"]
fn checked_page_ab() {
    let (report, environment) = report_from_env("COGNIVIUM_CODEC_BENCH_REPORT").unwrap();
    let mut cases = Vec::new();
    for size in [16 * 1024, 32 * 1024, 64 * 1024] {
        for (pattern, compression) in [
            ("repeated", PayloadCompression::Raw),
            ("random", PayloadCompression::Raw),
            ("repeated", PayloadCompression::AdaptiveZstdLevel1),
            ("periodic251", PayloadCompression::AdaptiveZstdLevel1),
            ("random", PayloadCompression::AdaptiveZstdLevel1),
            ("repeated", PayloadCompression::AdaptiveLz4Fast),
            ("periodic251", PayloadCompression::AdaptiveLz4Fast),
            ("random", PayloadCompression::AdaptiveLz4Fast),
        ] {
            let limits = ColumnarLimits {
                payload_page_bytes: size,
                payload_compression: compression,
                ..ColumnarLimits::default()
            };
            let mut seed = 0x128f_a78c_9143_ef01u64;
            let bytes: Vec<_> = (0..size)
                .map(|index| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    if pattern == "random" {
                        seed as u8
                    } else if pattern == "periodic251" {
                        (index % 251) as u8
                    } else {
                        (index % 64) as u8
                    }
                })
                .collect();
            let runtime =
                PageCodecRuntime::with_builtins(SharedMemoryBudget::new(32 * 1024 * 1024)).unwrap();
            let mut compressor = PageCodecEncoderPool::with_runtime(runtime.clone());
            let (encoded, codec) =
                format_v3::encode_payload_page(&bytes, &limits, &mut compressor).unwrap();
            let expected_codec = match (pattern, compression) {
                ("repeated", PayloadCompression::AdaptiveZstdLevel1) => PageCodecKey::zstd_level1(),
                ("repeated", PayloadCompression::AdaptiveLz4Fast) => PageCodecKey::lz4_fast(),
                _ => PageCodecKey::raw(),
            };
            assert_eq!(codec, expected_codec);
            assert!(encoded.len() <= bytes.len());
            let descriptor = PageDescriptor {
                decoded_len: bytes.len(),
                codec_id: codec.id,
                codec_version: codec.version,
                encoded_crc32: checksum::hash(&encoded),
                decoded_crc32: checksum::hash(&bytes),
            };
            let iterations = 128;
            let mut legacy_decoder = None;
            let mut decoder = PageCodecDecoderPool::with_runtime(runtime.clone());
            for _ in 0..8 {
                assert_eq!(
                    legacy_checked(&encoded, descriptor, &limits, &mut legacy_decoder).unwrap(),
                    bytes
                );
                assert_eq!(
                    decode_checked(&encoded, descriptor, &limits, &mut decoder).unwrap(),
                    bytes
                );
            }
            let mut old = Vec::new();
            let mut new = Vec::new();
            let mut encode = Vec::new();
            for sample in 0..30 {
                for position in 0..2 {
                    let optimized = (sample + position) % 2 == 0;
                    let start = Instant::now();
                    let mut observed = Vec::new();
                    for _ in 0..iterations {
                        let output = if optimized {
                            decode_checked(
                                black_box(&encoded),
                                black_box(descriptor),
                                &limits,
                                &mut decoder,
                            )
                        } else {
                            legacy_checked(
                                black_box(&encoded),
                                black_box(descriptor),
                                &limits,
                                &mut legacy_decoder,
                            )
                        }
                        .unwrap();
                        observed = black_box(output);
                    }
                    let elapsed = start.elapsed().as_nanos() as u64;
                    if optimized {
                        new.push(elapsed);
                    } else {
                        old.push(elapsed);
                    }
                    assert_eq!(observed, bytes);
                }
                let start = Instant::now();
                let mut observed = (Vec::new(), PageCodecKey::raw());
                for _ in 0..iterations {
                    observed = black_box(
                        format_v3::encode_payload_page(black_box(&bytes), &limits, &mut compressor)
                            .unwrap(),
                    );
                }
                encode.push(start.elapsed().as_nanos() as u64);
                assert_eq!(observed, (encoded.clone(), codec));
            }
            let memory = runtime.memory_snapshot();
            assert!(memory.sessions.used <= memory.sessions.limit);
            assert!(memory.sessions.peak <= memory.sessions.limit);
            cases.push(json!({"page_bytes":size,"pattern":pattern,"compression":format!("{compression:?}"),
                "codec_id":codec.id,"codec_version":codec.version,"encoded_bytes":encoded.len(),"iterations_per_sample":iterations,"digest":Digest::blake3(&bytes),
                "legacy_dual_hash_decode":distribution(&old),"shared_checked_decode":distribution(&new),
                "encode_page_without_crc":distribution(&encode),"decode_relative_change_ci95":paired_change_ci95(&old,&new),
                "codec_session_memory":memory}));
        }
    }
    write_report(report, &json!({"schema":1,"kind":"checked-page-cpu-ab","environment":environment,
        "kernel":checksum::process_kernel().info(),"scope":"CPU resident 16/32/64 KiB pages, 30 alternating pairs, 128 operations per batch. The legacy path is the prior direct codec dispatch and the current path uses the versioned registry, reused sessions, a shared governed memory runtime and exact work accounting. Session reservation and factory creation finish before timed loops; per-call retained-memory contract checks remain timed. Raw legacy decoding hashes the identical encoded/decoded bytes twice; current Raw decoding shares one CRC. Successfully compressed pages keep distinct encoded and decoded CRC checks. Timings include page allocations and previous output Drop, exclude final Drop/oracle. Encode includes actual adaptive prescreen/compression but not CRC or file descriptors. No WAL/fsync/HDD/HTTP/whole-process budget claim.","cases":cases})).unwrap();
}
