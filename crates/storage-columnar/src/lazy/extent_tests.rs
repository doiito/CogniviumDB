use super::*;
use crate::model::V3PayloadPage;
use crate::page_directory::PageDirectoryBuilder;
use crate::payload_codec::{PAGE_CODEC_RAW, PAGE_CODEC_VERSION, PAGE_CODEC_ZSTD};
use cognivium_common::{SharedMemoryBudget, checksum};
use std::sync::atomic::{AtomicBool, AtomicUsize};

#[derive(Debug)]
struct Probe {
    data: Vec<u8>,
    resident: bool,
    corrupt_once: AtomicBool,
    reads: Mutex<Vec<(u64, usize)>>,
    last_buffer: AtomicUsize,
}

impl ByteSource for Probe {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn resident_slice(&self, offset: u64, length: usize) -> Option<&[u8]> {
        self.resident
            .then(|| &self.data[offset as usize..offset as usize + length])
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.reads.lock().unwrap().push((offset, buffer.len()));
        self.last_buffer
            .store(buffer.as_ptr() as usize, Ordering::Relaxed);
        buffer.copy_from_slice(&self.data[offset as usize..offset as usize + buffer.len()]);
        if self.corrupt_once.swap(false, Ordering::Relaxed) {
            *buffer.last_mut().unwrap() ^= 1;
        }
        Ok(())
    }
}

struct Fixture {
    parent: SharedMemoryBudget,
    reader: Arc<PayloadPageReader>,
    probe: Arc<Probe>,
    logical: Vec<u8>,
}

#[derive(Clone, Copy)]
enum SecondPage {
    Raw,
    Zstd,
    EqualLengthZstd,
}

fn fixture(resident: bool, second: SecondPage, observed: bool) -> Fixture {
    let parent = SharedMemoryBudget::new(1 << 20);
    let pool = ReadMemoryPool::new(&parent);
    let mut pages = PageDirectoryBuilder::new(2, Some(&pool)).unwrap();
    // Offset seven within a region that begins at source offset six.
    let mut data = vec![0; 13];
    let mut logical = Vec::new();
    let tail = match second {
        SecondPage::Raw => (PAGE_CODEC_RAW, vec![b'b'; 64], vec![b'b'; 64]),
        SecondPage::Zstd => (
            PAGE_CODEC_ZSTD,
            vec![b'b'; 64],
            zstd::bulk::compress(&[b'b'; 64], 1).unwrap(),
        ),
        // A single RLE block. Its frame and decoded payload both have length ten.
        SecondPage::EqualLengthZstd => (
            PAGE_CODEC_ZSTD,
            vec![b'b'; 10],
            vec![0x28, 0xb5, 0x2f, 0xfd, 0x20, 10, 0x53, 0, 0, b'b'],
        ),
    };
    for (codec_id, page, encoded) in [(PAGE_CODEC_RAW, vec![b'a'; 64], vec![b'a'; 64]), tail] {
        let start = data.len() - 6;
        pages
            .push(V3PayloadPage {
                logical_range: logical.len()..logical.len() + page.len(),
                physical_range: start..start + encoded.len(),
                encoded_crc32: checksum::hash(&encoded),
                decoded_crc32: checksum::hash(&page),
                codec_id,
                codec_version: PAGE_CODEC_VERSION,
            })
            .unwrap();
        data.extend_from_slice(&encoded);
        logical.extend_from_slice(&page);
    }
    let probe = Arc::new(Probe {
        data,
        resident,
        corrupt_once: AtomicBool::new(false),
        reads: Mutex::default(),
        last_buffer: AtomicUsize::new(0),
    });
    let reader = PayloadPageReader::new(
        probe.clone(),
        6,
        pages.finish().unwrap(),
        &ColumnarLimits {
            payload_page_bytes: 64,
            max_read_extent_bytes: 128,
            ..Default::default()
        },
        LazyReadScope::new(
            Arc::default(),
            observed.then(LazyReadOperationObserver::new),
        ),
        PageCodecRuntime::isolated_with_builtins(),
        pool,
    );
    Fixture {
        parent,
        reader,
        probe,
        logical,
    }
}

#[test]
fn raw_and_mixed_extents_preserve_offsets_cache_ownership_and_observers() {
    for resident in [false, true] {
        for second in [SecondPage::Raw, SecondPage::Zstd] {
            let mixed = matches!(second, SecondPage::Zstd);
            for observed in [false, true] {
                let Fixture {
                    parent,
                    reader,
                    probe,
                    logical,
                } = fixture(resident, second, observed);
                let mut results = reader.materialize_many(&[5..34, 70..112], None).unwrap();
                assert_eq!(results[0], logical[5..34]);
                assert_eq!(results[1], logical[70..112]);
                results[0].fill(0);
                assert_eq!(reader.materialize(&(6..122)).unwrap(), logical[6..122]);
                let count = probe.data.len() - 13;
                let reads = probe.reads.lock().unwrap();
                if resident {
                    assert!(reads.is_empty());
                } else {
                    assert_eq!(&*reads, &[(13, count)]);
                }
                let usage = reader.read.counters.usage();
                assert_eq!(usage.payload_read_extents, 1);
                assert_eq!(usage.payload_read_pages, 2);
                assert_eq!(usage.payload_read_bytes, count as u64);
                assert_eq!(usage.payload_decoded_bytes, 128);
                assert_eq!(usage.payload_codec.encoded_crc_calls, 2);
                assert_eq!(usage.payload_codec.decoded_crc_calls, u64::from(mixed));
                assert!(usage.payload_codec.invariants_hold());
                if let Some(operation) = reader.read.operation.as_ref() {
                    let receipt = operation.receipt();
                    assert_eq!(receipt.lazy, usage);
                    assert_eq!(receipt.source.source_calls, u64::from(!resident));
                    assert_eq!(receipt.source.resident_calls, u64::from(resident));
                    assert_eq!(
                        receipt.source.source_completed_bytes + receipt.source.resident_bytes,
                        count as u64
                    );
                }
                let memory = reader.read_memory.usage();
                assert_eq!(memory.lazy_extent.used, 128);
                assert_eq!(memory.source.used, 0);
                assert_eq!(memory.lazy_decode.used, 0);
                let slot = reader.cached.lock().unwrap();
                let cached = &slot.as_ref().unwrap().bytes;
                assert_eq!(cached, &logical);
                if resident {
                    assert_ne!(cached.as_ptr(), probe.data[13..].as_ptr());
                } else if mixed {
                    assert_ne!(
                        cached.as_ptr() as usize,
                        probe.last_buffer.load(Ordering::Relaxed)
                    );
                }
                drop(slot);
                drop(reader);
                assert_eq!(parent.usage().used, 0);
            }
        }
    }
}

#[test]
fn equal_length_zstd_never_exposes_encoded_bytes_in_single_or_mixed_extents() {
    for observed in [false, true] {
        let Fixture {
            parent,
            reader,
            probe,
            logical,
        } = fixture(false, SecondPage::EqualLengthZstd, observed);
        assert_eq!(probe.data.len() - 13, logical.len());
        assert_ne!(&probe.data[13..], logical.as_slice());
        for range in [64..74, 0..74] {
            assert_eq!(reader.materialize(&range).unwrap(), logical[range.clone()]);
            let state = reader.cached.lock().unwrap();
            let cached = &state.as_ref().unwrap().bytes;
            assert_eq!(cached.as_slice(), &logical[range]);
            assert_ne!(
                cached.as_ptr() as usize,
                probe.last_buffer.load(Ordering::Relaxed)
            );
        }
        assert_eq!(&*probe.reads.lock().unwrap(), &[(77, 10), (13, 74)]);
        let usage = reader.read.counters.usage();
        assert_eq!(usage.payload_codec.compressed_pages, 2);
        assert_eq!(usage.payload_codec.decoded_crc_calls, 2);
        assert_eq!(usage.payload_codec.encoded_crc_calls, 3);
        assert_eq!(usage.payload_decoded_bytes, 84);
        assert_eq!(usage.payload_read_bytes, 84);
        drop(reader);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn raw_extent_replaces_the_old_slot_with_only_one_extent_of_headroom() {
    let Fixture {
        parent,
        reader,
        probe,
        logical,
    } = fixture(false, SecondPage::Raw, true);
    // Exactly one 64-byte slot, one page of scratch, and one source read.
    let held = parent.reserve(parent.available_bytes() - 3 * 64).unwrap();
    for request in [0..32, 64..112, 0..1] {
        assert_eq!(reader.materialize(&request).unwrap(), logical[request]);
        assert_eq!(parent.available_bytes(), 2 * 64);
    }
    assert_eq!(
        &*probe.reads.lock().unwrap(),
        &[(13, 64), (77, 64), (13, 64)]
    );
    drop((reader, held));
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn raw_extent_keeps_all_three_admissions_and_retries_after_last_page_corruption() {
    let Fixture {
        parent,
        reader,
        probe,
        logical,
    } = fixture(false, SecondPage::Raw, true);
    let live = parent.usage().used;
    for free in [127, 191, 319] {
        let held = parent.reserve(parent.available_bytes() - free).unwrap();
        let err = reader.materialize(&(1..127)).unwrap_err();
        assert_eq!(err.code, "COLUMNAR_READ_MEMORY");
        assert!(err.retryable);
        assert!(probe.reads.lock().unwrap().is_empty());
        drop(held);
        assert_eq!(parent.usage().used, live);
    }
    let usage = reader.read_memory.usage();
    assert_eq!(usage.lazy_extent_rejections, 1);
    assert_eq!(usage.lazy_decode_rejections, 1);
    assert_eq!(usage.source_rejections, 1);
    probe.corrupt_once.store(true, Ordering::Relaxed);
    assert_eq!(
        reader.materialize(&(1..127)).unwrap_err().code,
        "COLUMNAR_CORRUPT"
    );
    assert!(reader.cached.lock().unwrap().is_none());
    assert_eq!(parent.usage().used, live);
    assert_eq!(reader.materialize(&(1..127)).unwrap(), logical[1..127]);
    assert_eq!(reader.materialize(&(7..12)).unwrap(), logical[7..12]);
    assert_eq!(&*probe.reads.lock().unwrap(), &[(13, 128), (13, 128)]);
    let receipt = reader.read.operation.as_ref().unwrap().receipt();
    assert_eq!(receipt.source.source_calls, 2);
    assert_eq!(receipt.lazy.payload_codec.encoded_crc_calls, 4);
    assert_eq!(receipt.lazy.payload_codec.errors, 1);
    assert_eq!(receipt.lazy.payload_read_extents, 1);
    assert_eq!(parent.usage().used, live + 128);
    drop(reader);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn raw_file_cache_takes_the_original_read_buffer() {
    for observed in [false, true] {
        let Fixture {
            parent,
            reader,
            probe,
            logical,
        } = fixture(false, SecondPage::Raw, observed);
        for (request, extent) in [(1..7, 0..64), (65..120, 64..128), (1..120, 0..128)] {
            assert_eq!(reader.materialize(&request).unwrap(), logical[request]);
            let state = reader.cached.lock().unwrap();
            let slot = state.as_ref().unwrap();
            assert_eq!(slot.bytes, logical[extent]);
            assert_eq!(
                slot.bytes.as_ptr() as usize,
                probe.last_buffer.load(Ordering::Relaxed)
            );
            assert_eq!(
                reader.read_memory.usage().lazy_extent.used,
                slot.bytes.len()
            );
        }
        assert_eq!(
            &*probe.reads.lock().unwrap(),
            &[(13, 64), (77, 64), (13, 128)]
        );
        drop(reader);
        assert_eq!(parent.usage().used, 0);
    }
}
