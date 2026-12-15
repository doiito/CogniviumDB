use std::io::{Cursor, ErrorKind, Read, Seek, SeekFrom, Write};
use std::sync::atomic::Ordering;

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::ObjectKind;
use cognivium_envelope_immutable::{
    CHUNK_BYTES, EncryptedAppendSpool, maximum_physical_bytes, maximum_writer_memory_bytes,
};

#[path = "spool/support.rs"]
mod support;
use support::*;

#[test]
fn persistent_spool_exceeds_fixed_memory_and_preserves_cross_frame_reads_without_plaintext() {
    let bytes = payload(64 * CHUNK_BYTES + 7);
    let length = bytes.len() as u64;
    let required = maximum_writer_memory_bytes(length, 0).unwrap();
    assert!(bytes.len() > required * 10);
    let memory = SharedMemoryBudget::new(required);
    let provider = Provider::default();
    let file = tempfile::tempfile().unwrap();
    let mut inspect = file.try_clone().unwrap();
    let mut spool =
        EncryptedAppendSpool::new(file, &provider, KEY_ID, identity(), length, &memory).unwrap();
    assert!(spool.is_empty());
    for chunk in bytes.chunks(4093) {
        spool.append(chunk).unwrap();
        assert_eq!(memory.usage().used, required);
    }
    assert_eq!(spool.len(), length);
    let mut reader = spool.finish_writing().unwrap();
    assert_eq!(reader.len(), length);
    assert!(!reader.is_empty());
    inspect.rewind().unwrap();
    let mut physical = Vec::new();
    inspect.read_to_end(&mut physical).unwrap();
    assert!(physical.len() > required);
    assert!(physical.len() as u64 <= maximum_physical_bytes(length).unwrap());
    assert!(!physical.windows(MARKER.len()).any(|part| part == MARKER));
    let mut position = 0;
    let mut buffer = [0; 4079];
    while position < bytes.len() {
        let count = buffer.len().min(bytes.len() - position);
        reader.read_exact(&mut buffer[..count]).unwrap();
        assert_eq!(&buffer[..count], &bytes[position..position + count]);
        position += count;
    }
    assert_eq!(reader.read(&mut buffer).unwrap(), 0);
    for start in [0, CHUNK_BYTES - 3, CHUNK_BYTES + 7, bytes.len() - 13] {
        reader.seek(SeekFrom::Start(start as u64)).unwrap();
        let mut actual = [0; 13];
        reader.read_exact(&mut actual).unwrap();
        assert_eq!(actual, bytes[start..start + 13]);
    }
    reader.seek(SeekFrom::End(-13)).unwrap();
    assert_eq!(reader.seek(SeekFrom::Current(3)).unwrap(), length - 10);
    assert_eq!(memory.usage().peak, required);
    assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn empty_partial_and_exact_frame_spools_read_back_with_original_memory_quote() {
    for length in [
        0,
        1,
        CHUNK_BYTES - 1,
        CHUNK_BYTES,
        CHUNK_BYTES + 1,
        3 * CHUNK_BYTES,
    ] {
        let expected = payload(length);
        let required = maximum_writer_memory_bytes(length as u64, 0).unwrap();
        let memory = SharedMemoryBudget::new(required);
        let provider = Provider::default();
        let mut spool = EncryptedAppendSpool::new(
            Cursor::new(Vec::new()),
            &provider,
            KEY_ID,
            identity(),
            length as u64,
            &memory,
        )
        .unwrap();
        spool.append(&[]).unwrap();
        spool.append(&expected).unwrap();
        let mut reader = spool.finish_writing().unwrap();
        assert_eq!(reader.is_empty(), length == 0);
        let mut actual = Vec::new();
        reader.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(memory.usage().used, required);
        drop(reader);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn invalid_identity_length_and_short_memory_precede_kms_and_file_operations() {
    for scenario in 0..3 {
        let maximum = if scenario == 1 { u64::MAX } else { 128 };
        let required = maximum_writer_memory_bytes(128, 0).unwrap();
        let memory = SharedMemoryBudget::new(if scenario == 2 {
            required - 1
        } else {
            required
        });
        let signals = Signals::new(&memory);
        let provider = Provider::default();
        let mut object = identity();
        if scenario == 0 {
            object.kind = ObjectKind::Storage;
        }
        let error = EncryptedAppendSpool::new(
            ProbeFile::new(&signals),
            &provider,
            KEY_ID,
            object,
            maximum,
            &memory,
        )
        .unwrap_err();
        assert_eq!(
            error.kind(),
            if scenario == 2 {
                ErrorKind::WouldBlock
            } else {
                ErrorKind::InvalidInput
            }
        );
        assert_eq!(provider.generated.load(Ordering::Relaxed), 0);
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
        assert_eq!(signals.operations(), 0);
        assert_eq!(signals.drops.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(memory.usage().peak, 0);
    }
}

#[test]
fn kms_and_initial_seek_failures_keep_error_categories_and_refund_original_parent() {
    for scenario in 0..3 {
        let memory = SharedMemoryBudget::new(maximum_writer_memory_bytes(128, 0).unwrap());
        let signals = Signals::new(&memory);
        let provider = Provider::default();
        if scenario == 0 {
            signals.seek_failure.store(true, Ordering::Relaxed);
        } else {
            provider.failure.store(scenario, Ordering::Relaxed);
        }
        let error = EncryptedAppendSpool::new(
            ProbeFile::new(&signals),
            &provider,
            KEY_ID,
            identity(),
            128,
            &memory,
        )
        .unwrap_err();
        assert_eq!(
            error.kind(),
            match scenario {
                0 => ErrorKind::Other,
                1 => ErrorKind::WouldBlock,
                _ => ErrorKind::PermissionDenied,
            }
        );
        assert_eq!(
            provider.generated.load(Ordering::Relaxed),
            usize::from(scenario != 0)
        );
        assert_eq!(signals.writes.load(Ordering::Relaxed), 0);
        assert_eq!(signals.reads.load(Ordering::Relaxed), 0);
        assert_eq!(signals.drops.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn exact_logical_limit_accepts_then_one_more_and_empty_append_cannot_recover_failure() {
    let length = CHUNK_BYTES + 1;
    let memory = SharedMemoryBudget::new(maximum_writer_memory_bytes(length as u64, 0).unwrap());
    let signals = Signals::new(&memory);
    let provider = Provider::default();
    let mut spool = EncryptedAppendSpool::new(
        ProbeFile::new(&signals),
        &provider,
        KEY_ID,
        identity(),
        length as u64,
        &memory,
    )
    .unwrap();
    spool.append(&payload(length)).unwrap();
    assert_eq!(spool.len(), length as u64);
    let before = signals.operations();
    assert_eq!(
        spool.append(b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        spool.append(&[]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        spool.finish_writing().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(signals.operations(), before);
    assert_eq!(signals.drops.load(Ordering::Relaxed), 1);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn actual_spilled_ciphertext_tampering_is_rejected_without_another_kms_call() {
    let length = 4 * CHUNK_BYTES + 1;
    let memory = SharedMemoryBudget::new(maximum_writer_memory_bytes(length as u64, 0).unwrap());
    let provider = Provider::default();
    let file = tempfile::tempfile().unwrap();
    let mut mutate = file.try_clone().unwrap();
    let mut spool =
        EncryptedAppendSpool::new(file, &provider, KEY_ID, identity(), length as u64, &memory)
            .unwrap();
    spool.append(&payload(length)).unwrap();
    let mut reader = spool.finish_writing().unwrap();
    mutate.seek(SeekFrom::Start(10)).unwrap();
    let mut encoded_header_length = [0; 4];
    mutate.read_exact(&mut encoded_header_length).unwrap();
    let position = 14 + u64::from(u32::from_le_bytes(encoded_header_length)) + 17;
    mutate.seek(SeekFrom::Start(position)).unwrap();
    let mut changed = [0];
    mutate.read_exact(&mut changed).unwrap();
    changed[0] ^= 0x5a;
    mutate.seek(SeekFrom::Start(position)).unwrap();
    mutate.write_all(&changed).unwrap();
    reader
        .seek(SeekFrom::Start(CHUNK_BYTES as u64 + 1))
        .unwrap();
    assert_eq!(
        reader.read(&mut [0; 7]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        reader.read(&mut [0; 7]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    drop(reader);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn partial_physical_write_failure_poisoning_releases_file_owner_and_memory() {
    let length = 4 * CHUNK_BYTES;
    let memory = SharedMemoryBudget::new(maximum_writer_memory_bytes(length as u64, 0).unwrap());
    let signals = Signals::new(&memory);
    let provider = Provider::default();
    let mut spool = EncryptedAppendSpool::new(
        ProbeFile::new(&signals),
        &provider,
        KEY_ID,
        identity(),
        length as u64,
        &memory,
    )
    .unwrap();
    let previous_writes = signals.writes.load(Ordering::Relaxed);
    signals.writable_bytes.store(7, Ordering::Relaxed);
    assert_eq!(
        spool.append(&payload(length)).unwrap_err().kind(),
        ErrorKind::Other
    );
    assert!(signals.writes.load(Ordering::Relaxed) >= previous_writes + 2);
    assert_eq!(
        spool.append(b"retry").unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        spool.finish_writing().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(signals.drops.load(Ordering::Relaxed), 1);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn spilled_read_or_seek_failure_remains_closed_and_retains_charge_through_owner_cleanup() {
    let length = 4 * CHUNK_BYTES;
    let required = maximum_writer_memory_bytes(length as u64, 0).unwrap();
    for fail_seek in [false, true] {
        let memory = SharedMemoryBudget::new(required);
        let signals = Signals::new(&memory);
        let provider = Provider::default();
        let mut spool = EncryptedAppendSpool::new(
            ProbeFile::new(&signals),
            &provider,
            KEY_ID,
            identity(),
            length as u64,
            &memory,
        )
        .unwrap();
        spool.append(&payload(length)).unwrap();
        let mut reader = spool.finish_writing().unwrap();
        reader
            .seek(SeekFrom::Start(CHUNK_BYTES as u64 + 1))
            .unwrap();
        if fail_seek {
            signals.seek_failure.store(true, Ordering::Relaxed);
        } else {
            signals.read_failure.store(true, Ordering::Relaxed);
        }
        assert_eq!(
            reader.read(&mut [0; 11]).unwrap_err().kind(),
            ErrorKind::Other
        );
        assert_eq!(
            reader.read(&mut [0; 11]).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
        drop(reader);
        assert_eq!(signals.drops.load(Ordering::Relaxed), 1);
        assert_eq!(signals.memory_during_drop.load(Ordering::Relaxed), required);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn unwind_drops_the_same_scratch_owner_and_refunds_parent_once() {
    let length = CHUNK_BYTES + 7;
    let required = maximum_writer_memory_bytes(length as u64, 0).unwrap();
    let memory = SharedMemoryBudget::new(required);
    let signals = Signals::new(&memory);
    let provider = Provider::default();
    let mut spool = EncryptedAppendSpool::new(
        ProbeFile::new(&signals),
        &provider,
        KEY_ID,
        identity(),
        length as u64,
        &memory,
    )
    .unwrap();
    spool.append(&payload(length)).unwrap();
    let reader = spool.finish_writing().unwrap();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _owned_reader = reader;
        panic!("abort recomputable metadata build");
    }));
    assert!(panicked.is_err());
    assert_eq!(signals.drops.load(Ordering::Relaxed), 1);
    assert_eq!(signals.memory_during_drop.load(Ordering::Relaxed), required);
    assert_eq!(memory.usage().used, 0);
}
