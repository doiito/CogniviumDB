use super::*;
use cognivium_common::StableError;
use std::sync::Arc;
use std::sync::atomic::Ordering;

mod support;
use support::*;

#[test]
fn frame_scope_one_and_two_slots_reuse_and_evict_exact_frames() {
    for policy in [
        FrameReadScopePolicy::SingleFrame,
        FrameReadScopePolicy::TwoFrames,
    ] {
        let fixture = Fixture::new(3 * CHUNK_BYTES + 17);
        let quote = fixture.quote(policy, 0);
        let memory = fixture.root.child(quote);
        let scope = fixture.scope(policy, 0, &memory);
        for frame in [0, 0, 1, 0, 2, 0] {
            let offset = frame * CHUNK_BYTES + 11;
            let mut output = [0; 31];
            scope.read_exact_at(offset as u64, &mut output).unwrap();
            assert_eq!(output, fixture.plain[offset..offset + output.len()]);
        }
        assert_eq!(
            fixture.source.calls(),
            if policy == FrameReadScopePolicy::SingleFrame {
                5
            } else {
                3
            }
        );
        assert_eq!(memory.usage().used, quote);
        assert_eq!(memory.usage().peak, quote);
        assert_eq!(fixture.provider.decrypted.load(Ordering::Relaxed), 1);
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn frame_scope_tail_crossing_regions_and_empty_reads_match_plaintext() {
    for length in [1, CHUNK_BYTES - 1, CHUNK_BYTES, 2 * CHUNK_BYTES + 17] {
        let fixture = Fixture::new(length);
        let memory = fixture
            .root
            .child(fixture.quote(FrameReadScopePolicy::TwoFrames, 0));
        let scope = fixture.scope(FrameReadScopePolicy::TwoFrames, 0, &memory);
        assert_eq!(scope.len(), length as u64);
        assert!(!scope.is_empty());
        let mut whole = vec![0; length];
        scope.read_exact_at(0, &mut whole).unwrap();
        assert_eq!(whole, fixture.plain);
        for offset in [
            0,
            17.min(length - 1),
            (CHUNK_BYTES - 3).min(length - 1),
            length - 1,
        ] {
            let count = (length - offset).min(31);
            let mut output = vec![0; count];
            scope.read_exact_at(offset as u64, &mut output).unwrap();
            assert_eq!(output, fixture.plain[offset..offset + count]);
        }
        let before = fixture.source.calls();
        scope.read_exact_at(length as u64, &mut []).unwrap();
        assert_eq!(fixture.source.calls(), before);
        for offset in [length as u64, u64::MAX] {
            let mut output = [0xa5; 7];
            assert!(scope.read_exact_at(offset, &mut output).is_err());
            assert_eq!(output, [0; 7]);
        }
        assert_eq!(fixture.source.calls(), before);
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn frame_scope_exact_short_competition_and_underquoted_token_precede_io() {
    let fixture = Fixture::new(2 * CHUNK_BYTES + 17);
    let policy = FrameReadScopePolicy::TwoFrames;
    let quote = fixture.quote(policy, 128);
    let short = fixture.root.child(quote - 1);
    assert!(short.reserve(quote).is_err());
    assert_eq!(fixture.source.calls(), 0);
    let memory = fixture.root.child(quote);
    let competing = memory.reserve(1).unwrap();
    assert!(memory.reserve(quote).is_err());
    assert_eq!(fixture.source.calls(), 0);
    drop(competing);
    let underquoted = memory.reserve(quote - 1).unwrap();
    assert_eq!(
        fixture
            .reader
            .frame_read_scope(policy, 128, underquoted)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(fixture.source.calls(), 0);
    let scope = fixture.scope(policy, 128, &memory);
    assert_eq!(memory.usage().used, quote);
    assert_eq!(fixture.source.calls(), 0);
    let mut output = [0; 7];
    scope.read_exact_at(17, &mut output).unwrap();
    assert_eq!(fixture.source.calls(), 1);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn frame_scope_source_failure_zeroes_output_invalidates_plaintext_and_can_retry() {
    let fixture = Fixture::new(3 * CHUNK_BYTES + 17);
    let memory = fixture
        .root
        .child(fixture.quote(FrameReadScopePolicy::TwoFrames, 0));
    let scope = fixture.scope(FrameReadScopePolicy::TwoFrames, 0, &memory);
    fixture.source.fail_call.store(2, Ordering::Relaxed);
    let mut output = vec![0xa5; CHUNK_BYTES + 17];
    let error = scope.read_exact_at(0, &mut output).unwrap_err();
    assert_eq!(
        error
            .get_ref()
            .unwrap()
            .downcast_ref::<StableError>()
            .unwrap()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert!(output.iter().all(|b| *b == 0));
    assert!(
        scope
            .state
            .lock()
            .unwrap()
            .slots
            .iter()
            .all(|slot| slot.base.is_none() && slot.bytes.iter().all(|b| *b == 0))
    );
    fixture.source.fail_call.store(0, Ordering::Relaxed);
    let saved = fixture.change_prefix_byte();
    let mut first = [0xa5; 7];
    assert_eq!(
        scope.read_exact_at(11, &mut first).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(first, [0; 7]);
    fixture.restore_prefix_byte(saved);
    scope.read_exact_at(0, &mut output).unwrap();
    assert_eq!(output, fixture.plain[..output.len()]);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn frame_scope_drop_and_unwind_refund_the_original_parent_without_affecting_reader() {
    let fixture = Fixture::new(2 * CHUNK_BYTES + 17);
    let baseline = fixture.root.usage().used;
    let quote = fixture.quote(FrameReadScopePolicy::SingleFrame, 0);
    let memory = fixture.root.child(quote);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let scope = fixture.scope(FrameReadScopePolicy::SingleFrame, 0, &memory);
        scope.read_exact_at(17, &mut [0; 7]).unwrap();
        assert_eq!(fixture.root.usage().used, baseline + quote);
        panic!("cancel operation-local scope");
    }));
    assert!(result.is_err());
    assert_eq!(memory.usage().used, 0);
    assert_eq!(fixture.root.usage().used, baseline);
    let mut output = [0; 7];
    fixture.reader.read_exact_at(17, &mut output).unwrap();
    assert_eq!(output, fixture.plain[17..24]);
}

#[test]
fn frame_scope_original_reader_and_new_scope_reauthenticate_after_drop() {
    let fixture = Fixture::new(2 * CHUNK_BYTES + 17);
    let policy = FrameReadScopePolicy::SingleFrame;
    let memory = fixture.root.child(fixture.quote(policy, 0));
    let scope = fixture.scope(policy, 0, &memory);
    scope.read_exact_at(17, &mut [0; 7]).unwrap();
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    let saved = fixture.change_prefix_byte();
    let mut output = [0xa5; 7];
    assert_eq!(
        fixture
            .reader
            .read_exact_at(17, &mut output)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(output, [0; 7]);
    let scope = fixture.scope(policy, 0, &memory);
    assert_eq!(
        scope.read_exact_at(17, &mut output).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(output, [0; 7]);
    drop(scope);
    fixture.restore_prefix_byte(saved);
    let scope = fixture.scope(policy, 0, &memory);
    scope.read_exact_at(17, &mut output).unwrap();
    assert_eq!(output, fixture.plain[17..24]);
}

#[test]
fn frame_scope_parallel_reads_share_one_bounded_scope_until_last_owner() {
    let fixture = Fixture::new(3 * CHUNK_BYTES + 17);
    let owner = size_of::<EncryptedFrameReadScope<'_, Arc<Probe>>>() + 2 * size_of::<usize>();
    let quote = fixture.quote(FrameReadScopePolicy::SingleFrame, owner);
    let memory = fixture.root.child(quote);
    let scope = Arc::new(fixture.scope(FrameReadScopePolicy::SingleFrame, owner, &memory));
    std::thread::scope(|threads| {
        for worker in 0..4 {
            let shared = scope.clone();
            let expected = &fixture.plain;
            threads.spawn(move || {
                for round in 0..16 {
                    let offset = worker * 127 + round * 31;
                    let mut output = [0; 17];
                    shared.read_exact_at(offset as u64, &mut output).unwrap();
                    assert_eq!(output, expected[offset..offset + output.len()]);
                }
            });
        }
    });
    assert_eq!(fixture.source.calls(), 1);
    assert_eq!(memory.usage().used, quote);
    let last = scope.clone();
    drop(scope);
    assert_eq!(memory.usage().used, quote);
    drop(last);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn frame_scope_quote_overflow_empty_plan_and_debug_hide_plaintext() {
    for policy in [
        FrameReadScopePolicy::SingleFrame,
        FrameReadScopePolicy::TwoFrames,
    ] {
        assert_eq!(maximum_frame_scope_memory_bytes(0, policy, 0).unwrap(), 0);
        assert_eq!(maximum_frame_scope_memory_bytes(1, policy, 17).unwrap(), 18);
        assert_eq!(
            maximum_frame_scope_memory_bytes(u64::MAX, policy, usize::MAX)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    let fixture = Fixture::new(0);
    let memory = fixture.root.child(0);
    let scope = fixture.scope(FrameReadScopePolicy::TwoFrames, 0, &memory);
    assert!(scope.is_empty());
    scope.read_exact_at(0, &mut []).unwrap();
    let mut output = [0xa5; 1];
    assert!(scope.read_exact_at(0, &mut output).is_err());
    assert_eq!(output, [0]);
    assert_eq!(fixture.source.calls(), 0);
    drop(scope);
    let fixture = Fixture::new(CHUNK_BYTES + 17);
    let memory = fixture
        .root
        .child(fixture.quote(FrameReadScopePolicy::SingleFrame, 0));
    let scope = fixture.scope(FrameReadScopePolicy::SingleFrame, 0, &memory);
    scope.read_exact_at(0, &mut [0; 7]).unwrap();
    assert!(!format!("{scope:?}").contains(std::str::from_utf8(MARKER).unwrap()));
    assert!(!format!("{scope:?}").contains(&format!("{:?}", &MARKER[..7])));
}

#[test]
fn frame_scope_poisoned_scope_zeroes_output_and_keeps_parent_until_cleanup() {
    let fixture = Fixture::new(CHUNK_BYTES + 17);
    let quote = fixture.quote(FrameReadScopePolicy::SingleFrame, 0);
    let memory = fixture.root.child(quote);
    let scope = fixture.scope(FrameReadScopePolicy::SingleFrame, 0, &memory);
    scope.read_exact_at(17, &mut [0; 7]).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _held = scope.state.lock().unwrap();
        panic!("cancel while holding the scope state");
    }));
    assert!(result.is_err());
    let mut output = [0xa5; 7];
    assert!(scope.read_exact_at(17, &mut output).is_err());
    assert_eq!(output, [0; 7]);
    let state = scope.state.lock().err().unwrap().into_inner();
    assert!(
        state
            .slots
            .iter()
            .all(|slot| slot.base.is_none() && slot.bytes.iter().all(|b| *b == 0))
    );
    drop(state);
    assert_eq!(fixture.source.calls(), 1);
    assert_eq!(memory.usage().used, quote);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    fixture.reader.read_exact_at(17, &mut output).unwrap();
    assert_eq!(output, fixture.plain[17..24]);
}
