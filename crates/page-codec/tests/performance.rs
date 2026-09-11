use std::hint::black_box;
use std::time::Instant;

use cognivium_common::{Digest, SharedMemoryBudget, checksum};
use cognivium_page_codec::{
    CODEC_RAW, PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_testkit::benchmark::{command, distribution, report_from_env, write_report};
use serde_json::json;

const OPERATIONS_PER_SAMPLE: usize = 64;
const SAMPLES: usize = 30;

#[test]
#[ignore = "requires a new COGNIVIUM_LZ4_CPU_REPORT on persistent storage"]
fn raw_lz4_zstd_cpu_ab() {
    let (report, mut environment) = report_from_env("COGNIVIUM_LZ4_CPU_REPORT").unwrap();
    environment["cache_state"] =
        json!("resident input and encoded pages; CPU codec/CRC comparison only; no storage claim");
    let mut cases = Vec::new();
    for page_bytes in [16 * 1024, 32 * 1024, 64 * 1024] {
        for pattern in ["repeated", "periodic251", "random"] {
            let input = input(page_bytes, pattern);
            let runtime =
                PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
            let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
            let mut decoders = PageCodecDecoderPool::with_runtime(runtime.clone());
            let keys = [
                PageCodecKey::raw(),
                PageCodecKey::lz4_fast(),
                PageCodecKey::zstd_level1(),
            ];
            for key in keys {
                encoders.prepare(key, page_bytes).unwrap();
                decoders.prepare(key, page_bytes).unwrap();
            }
            let mut encoded_bytes = [0usize; 3];
            let mut encoded_digests = [String::new(), String::new(), String::new()];
            let mut encode_samples = [Vec::new(), Vec::new(), Vec::new()];
            let mut decode_samples = [Vec::new(), Vec::new(), Vec::new()];
            for sample in 0..SAMPLES {
                for position in 0..keys.len() {
                    let index = (sample + position) % keys.len();
                    let key = keys[index];
                    let started = Instant::now();
                    let mut last = Vec::new();
                    for _ in 0..OPERATIONS_PER_SAMPLE {
                        let decoded_crc = checksum::hash(black_box(&input));
                        let encoded = encoders
                            .encode(key, black_box(&input), page_bytes, page_bytes * 2)
                            .unwrap();
                        let encoded_crc = if key.id == CODEC_RAW {
                            decoded_crc
                        } else {
                            checksum::hash(&encoded)
                        };
                        black_box((decoded_crc, encoded_crc));
                        last = encoded;
                    }
                    encode_samples[index]
                        .push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                    if encoded_digests[index].is_empty() {
                        encoded_bytes[index] = last.len();
                        encoded_digests[index] = Digest::blake3(&last).value;
                    } else {
                        assert_eq!(last.len(), encoded_bytes[index]);
                        assert_eq!(Digest::blake3(&last).value, encoded_digests[index]);
                    }

                    let encoded = last;
                    let encoded_crc = checksum::hash(&encoded);
                    let decoded_crc = checksum::hash(&input);
                    let started = Instant::now();
                    let mut observed = Vec::new();
                    for _ in 0..OPERATIONS_PER_SAMPLE {
                        assert_eq!(checksum::hash(black_box(&encoded)), encoded_crc);
                        let decoded = decoders
                            .decode(key, black_box(&encoded), page_bytes, page_bytes, 4096)
                            .unwrap();
                        if key.id != CODEC_RAW {
                            assert_eq!(checksum::hash(&decoded), decoded_crc);
                        }
                        observed = black_box(decoded);
                    }
                    decode_samples[index]
                        .push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                    assert_eq!(observed, input);
                }
            }
            let names = ["raw", "lz4_fast", "zstd_level1"];
            let algorithms: Vec<_> = names
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    json!({
                        "algorithm":name,
                        "codec_id":keys[index].id,
                        "codec_version":keys[index].version,
                        "encoded_bytes":encoded_bytes[index],
                        "encoded_digest":encoded_digests[index],
                        "encoded_to_decoded_ratio":encoded_bytes[index] as f64 / page_bytes as f64,
                        "encode_with_production_crc":distribution(&encode_samples[index]),
                        "decode_with_production_crc":distribution(&decode_samples[index]),
                    })
                })
                .collect();
            cases.push(json!({
                "page_bytes":page_bytes,
                "pattern":pattern,
                "input_digest":Digest::blake3(&input),
                "operations_per_sample":OPERATIONS_PER_SAMPLE,
                "rotating_order":true,
                "algorithms":algorithms,
                "codec_session_memory":runtime.memory_snapshot(),
            }));
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-lz4-page-codec-cpu-ab-v1",
            "environment":environment,
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "samples_per_algorithm":SAMPLES,
            "timed_scope":"session-reused page encode/decode, bounded output allocation, retained-memory contract check and production CRC semantics",
            "excluded_scope":"adaptive prescreen, file descriptors, I/O, fsync, WAL, HTTP and whole-process memory",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn input(size: usize, pattern: &str) -> Vec<u8> {
    let mut seed = 0x954a_4e31_778d_28cbu64;
    (0..size)
        .map(|index| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            match pattern {
                "repeated" => (index % 64) as u8,
                "periodic251" => (index % 251) as u8,
                "random" => seed as u8,
                _ => unreachable!(),
            }
        })
        .collect()
}
