//! Counts actual sealed-frame reads through the original authenticated reader.
#![cfg(unix)]
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::atomic::Ordering;

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_immutable::{CHUNK_BYTES, EncryptedReader};
use cognivium_storage_columnar::{RowGroupCachePool, SegmentIntegrityState};
use cognivium_types::CommitSeq;

#[path = "metadata_tail/support.rs"]
mod support;
use support::*;

#[test]
fn aligned_metadata_reduces_actual_frame_authentication_with_unchanged_full_preflight() {
    for phase in [0, 1, CHUNK_BYTES as u64 - 1] {
        let fixture = Fixture::new(phase);
        for full in [false, true] {
            let mut work = Vec::new();
            for aligned in [false, true] {
                fixture.physical.reads.lock().unwrap().clear();
                let encrypted_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
                let source = fixture.source(&encrypted_memory);
                let preflight = fixture.physical.reads.lock().unwrap().clone();
                assert_eq!(preflight, fixture.expected_open_reads());
                let digest_calls =
                    fixture.binding.physical_bytes.div_ceil(CHUNK_BYTES as u64) as usize;
                let header_bytes: usize = preflight[..2].iter().map(|r| r.bytes).sum();
                let digest = &preflight[2..2 + digest_calls];
                let digest_bytes: usize = digest.iter().map(|r| r.bytes).sum();
                let frame_preflight = &preflight[2 + digest_calls..];
                let frame_preflight_bytes: usize = frame_preflight.iter().map(|r| r.bytes).sum();
                assert_eq!(digest_bytes as u64, fixture.binding.physical_bytes);
                assert_eq!(frame_preflight.len(), fixture.frames.len() + 1);
                assert_eq!(header_bytes + frame_preflight_bytes, digest_bytes);
                fixture.physical.reads.lock().unwrap().clear();
                let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
                let cache =
                    RowGroupCachePool::from_limits_with_memory(&fixture.limits, parent.clone())
                        .unwrap();
                let reader = fixture.columnar(source.clone(), cache.clone(), full, aligned);
                let actual = fixture.physical.reads.lock().unwrap().clone();
                let logical = source.logical_reads.lock().unwrap().clone();
                let expected: Vec<_> = logical
                    .iter()
                    .flat_map(|(at, bytes)| fixture.frames_for(*at, *bytes))
                    .collect();
                assert_eq!(actual, expected);
                assert_eq!(
                    reader.integrity_state(),
                    if full {
                        SegmentIntegrityState::FullyVerified
                    } else {
                        SegmentIntegrityState::DeferredPayload
                    }
                );
                assert_eq!(reader.file_digest(), &fixture.proof.segment.digest);
                assert_eq!(reader.file_crc32(), fixture.proof.segment.crc32);
                let bytes: usize = actual.iter().map(|r| r.bytes).sum();
                let preflight_bytes: usize = preflight.iter().map(|r| r.bytes).sum();
                work.push((actual.len(), bytes));
                eprintln!(
                    "ADR0912_ENCRYPTED {{\"phase\":{phase},\"full\":{full},\"aligned\":{aligned},\"encrypted_open_calls\":{},\"encrypted_open_bytes\":{preflight_bytes},\"header_calls\":2,\"header_bytes\":{header_bytes},\"cipher_digest_calls\":{digest_calls},\"cipher_digest_bytes\":{digest_bytes},\"frame_preflight_calls\":{},\"frame_preflight_bytes\":{frame_preflight_bytes},\"columnar_calls\":{},\"columnar_bytes\":{bytes}}}",
                    preflight.len(),
                    frame_preflight.len(),
                    actual.len()
                );
                assert_eq!(reader.all_rows().unwrap(), fixture.values);
                let ids: Vec<_> = fixture.values.iter().map(|r| &r.resource_id).collect();
                let batch: Vec<_> = reader
                    .visible_lazy_batch(&ids, CommitSeq(1), None)
                    .unwrap()
                    .into_iter()
                    .map(|r| r.unwrap().materialize().unwrap())
                    .collect();
                assert_eq!(batch, fixture.values);
                reader.verify().unwrap();
                drop(reader);
                drop(source);
                drop(cache);
                assert_eq!(parent.usage().used, 0);
                assert_eq!(encrypted_memory.usage().used, 0);
            }
            assert!(work[1].0 < work[0].0);
            assert!(work[1].1 < work[0].1);
        }
        assert_eq!(fixture.provider.decrypted.load(Ordering::Relaxed), 4);
    }
}

#[test]
fn aligned_metadata_retains_frame_authentication_for_later_queries_and_fresh_verify() {
    let fixture = Fixture::new(0);
    let encrypted_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let source = fixture.source(&encrypted_memory);
    let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
    let reader = fixture.columnar(source.clone(), cache, false, true);
    assert_eq!(reader.all_rows().unwrap(), fixture.values);
    let mut mutate = fixture.physical.file.try_clone().unwrap();
    let at = fixture.frames[1].at + 17;
    mutate.seek(SeekFrom::Start(at)).unwrap();
    let mut saved = [0];
    mutate.read_exact(&mut saved).unwrap();
    mutate.seek(SeekFrom::Start(at)).unwrap();
    mutate.write_all(&[saved[0] ^ 1]).unwrap();
    let mut output = [0xa5; 7];
    assert_eq!(
        source
            .reader
            .read_exact_at(CHUNK_BYTES as u64 + 1, &mut output)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(output, [0; 7]);
    assert!(reader.all_rows().is_err());
    assert!(reader.verify().is_err());
    let reopened_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    assert!(
        EncryptedReader::open(
            fixture.physical.clone(),
            &fixture.provider,
            KEY,
            identity(),
            fixture.binding,
            fixture.binding.logical_bytes,
            &reopened_memory
        )
        .is_err()
    );
    assert_eq!(reopened_memory.usage().used, 0);
    assert_eq!(fixture.provider.decrypted.load(Ordering::Relaxed), 1);
    mutate.seek(SeekFrom::Start(at)).unwrap();
    mutate.write_all(&saved).unwrap();
    assert_eq!(reader.all_rows().unwrap(), fixture.values);
    reader.verify().unwrap();
    drop(reader);
    drop(source);
    assert_eq!(encrypted_memory.usage().used, 0);
}
