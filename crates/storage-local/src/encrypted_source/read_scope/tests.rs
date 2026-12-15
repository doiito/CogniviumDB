use super::*;
use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_envelope_immutable::CHUNK_BYTES;
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, IoClass, IoContext, WorkloadId,
};
use cognivium_storage_columnar::RowGroupCachePool;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
mod support;
use support::*;

#[test]
fn scope_factory_quote_and_shared_parent_refuse_before_io_without_fallback() {
    let f = Fixture::raw();
    let reads = f.source.usage();
    let steady = f.root.usage().used;
    for policy in [
        FrameReadScopePolicy::SingleFrame,
        FrameReadScopePolicy::TwoFrames,
    ] {
        let bytes = quote(&f.source, policy);
        for available in [bytes - 1, bytes] {
            let memory = f.root.child(available);
            let watch = memory.clone();
            let error = probe(
                f.source.clone(),
                memory.clone(),
                move |source, admission| {
                    let strong = Arc::strong_count(&source.physical);
                    let view = create(source, admission, policy)?;
                    assert_eq!(watch.usage().used, bytes);
                    assert_eq!(Arc::strong_count(&source.physical), strong);
                    assert_eq!(view.backend_name(), source.backend_name());
                    drop(view);
                    assert_eq!(watch.usage().used, 0);
                    Ok(())
                },
            );
            assert_eq!(
                error.code,
                if available == bytes {
                    "SCOPE_PROBE_COMPLETE"
                } else {
                    "COLUMNAR_READ_MEMORY"
                }
            );
            assert_eq!(memory.usage().used, 0);
        }
        let competitor = f
            .root
            .reserve(f.root.usage().limit - f.root.usage().used - bytes + 1)
            .unwrap();
        let error = probe(
            f.source.clone(),
            f.root.child(bytes),
            move |source, admission| {
                let _view = create(source, admission, policy)?;
                panic!("must reject original shared parent")
            },
        );
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        drop(competitor);
    }
    assert_eq!(f.source.usage(), reads);
    assert_eq!(f.root.usage().used, steady);
    assert_eq!(f.provider.decrypts.load(Ordering::Relaxed), 1);
}

#[test]
fn scope_factory_unwind_refunds_original_source_admission_and_borrowed_owner() {
    let f = Fixture::raw();
    let bytes = quote(&f.source, FrameReadScopePolicy::SingleFrame);
    let memory = f.root.child(bytes);
    let strong = Arc::strong_count(&f.source.physical);
    let before = f.source.usage();
    let parent = f.root.usage().used;
    let watch = memory.clone();
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        probe(
            f.source.clone(),
            memory.clone(),
            move |source, admission| {
                let _view = source
                    .read_scope(admission)?
                    .expect("real production factory");
                assert_eq!(watch.usage().used, bytes);
                panic!("cancel actual storage scope")
            },
        );
    }));
    assert!(caught.is_err());
    assert_eq!(memory.usage().used, 0);
    assert_eq!(f.root.usage().used, parent);
    assert_eq!(Arc::strong_count(&f.source.physical), strong);
    assert_eq!(f.source.usage(), before);
}

#[test]
fn scope_one_two_slots_keep_original_io_context_counts_and_physical_backup() {
    for policy in [
        FrameReadScopePolicy::SingleFrame,
        FrameReadScopePolicy::TwoFrames,
    ] {
        let f = Fixture::raw();
        let plain = f.plain.clone();
        let governor = f.governor.clone();
        let before = f.source.usage();
        let classes = governor.snapshot().unwrap().classes;
        let error = probe(
            f.source.clone(),
            f.root.clone(),
            move |source, admission| {
                let view = create(source, admission, policy)?;
                assert!(std::ptr::addr_eq(
                    view.physical_backup_input().unwrap().input,
                    source.physical_backup_input().unwrap().input
                ));
                assert_eq!(
                    view.physical_backup_input().unwrap().bytes,
                    source.physical_backup_input().unwrap().bytes
                );
                let mut output = [0; 19];
                {
                    let _context = IoContext::maintenance().enter()?;
                    view.read_exact_at(0, &mut output)
                        .map_err(super::super::encrypted_error)?;
                }
                assert_eq!(&output, &plain[..19]);
                {
                    let _context = IoContext::interactive(WorkloadId(42)).enter()?;
                    view.read_exact_at(1, &mut output)
                        .map_err(super::super::encrypted_error)?;
                }
                assert_eq!(&output, &plain[1..20]);
                {
                    let _context = IoContext::bulk().enter()?;
                    view.read_exact_at(CHUNK_BYTES as u64 + 3, &mut output)
                        .map_err(super::super::encrypted_error)?;
                }
                assert_eq!(&output, &plain[CHUNK_BYTES + 3..CHUNK_BYTES + 22]);
                {
                    let _context = IoContext::maintenance().enter()?;
                    view.read_exact_at(2, &mut output)
                        .map_err(super::super::encrypted_error)?;
                }
                assert_eq!(&output, &plain[2..21]);
                let now = governor.snapshot().unwrap().classes;
                assert_eq!(
                    now[&IoClass::Interactive].data_admitted_total,
                    classes[&IoClass::Interactive].data_admitted_total
                );
                assert_eq!(
                    now[&IoClass::Bulk].data_admitted_total
                        - classes[&IoClass::Bulk].data_admitted_total,
                    1
                );
                assert_eq!(
                    now[&IoClass::Maintenance].data_admitted_total
                        - classes[&IoClass::Maintenance].data_admitted_total,
                    if policy == FrameReadScopePolicy::SingleFrame {
                        2
                    } else {
                        1
                    }
                );
                assert_eq!(view.usage(), source.usage());
                assert!(!format!("{view:?}").contains(crate::encrypted_source::tests::KEY_ID));
                Ok(())
            },
        );
        assert_eq!(error.code, "SCOPE_PROBE_COMPLETE");
        assert_eq!(
            f.source.usage().read_calls - before.read_calls,
            if policy == FrameReadScopePolicy::SingleFrame {
                3
            } else {
                2
            }
        );
        assert_eq!(f.provider.decrypts.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn scope_cached_hits_refuse_foreign_sealed_and_expired_accounts_and_zero_output() {
    let f = Fixture::raw();
    let governor = f.governor.clone();
    let error = probe(
        f.source.clone(),
        f.root.clone(),
        move |source, admission| {
            let view = source.read_scope(admission)?.unwrap();
            let mut output = [0; 3];
            view.read_exact_at(0, &mut output)
                .map_err(super::super::encrypted_error)?;
            let before = source.usage();
            let other = DeviceIoGovernor::new(Default::default())?;
            let memory = SharedMemoryBudget::new(1024);
            let operation = other.observe_scoped_read_operation(
                &memory,
                limits(),
                Deadline::after(Duration::from_secs(600)),
            )?;
            output.fill(7);
            let error = operation
                .run(|| {
                    view.read_exact_at(0, &mut output)
                        .map_err(super::super::encrypted_error)
                })
                .unwrap_err();
            assert_eq!(error.code, "IO_OPERATION_DOMAIN");
            assert_eq!(output, [0; 3]);
            assert_eq!(source.usage(), before);
            let called = AtomicBool::new(false);
            let operation = governor.observe_scoped_read_operation(
                &memory,
                limits(),
                Deadline::after(Duration::from_secs(2)),
            )?;
            output.fill(7);
            let error = operation
                .run(|| {
                    called.store(true, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(2100));
                    view.read_exact_at(0, &mut output)
                        .map_err(super::super::encrypted_error)
                })
                .unwrap_err();
            assert!(called.load(Ordering::Relaxed));
            assert_eq!(error.code, "IO_OPERATION_DEADLINE");
            assert_eq!(output, [0; 3]);
            assert_eq!(source.usage(), before);
            Ok(())
        },
    );
    assert_eq!(error.code, "SCOPE_PROBE_COMPLETE");
    let mut f = Fixture::raw();
    let (bound, observer) = f
        .governor
        .observe_read_operation(&f.root, limits(), Deadline::after(Duration::from_secs(600)))
        .unwrap();
    f.reopen(bound);
    let error = probe(
        f.source.clone(),
        f.root.clone(),
        move |source, admission| {
            let view = source.read_scope(admission)?.unwrap();
            let mut output = [0; 3];
            view.read_exact_at(0, &mut output)
                .map_err(super::super::encrypted_error)?;
            let before = source.usage();
            observer.seal()?;
            output.fill(7);
            let error = view.read_exact_at(0, &mut output).unwrap_err();
            assert_eq!(
                super::super::encrypted_error(error).code,
                "IO_OPERATION_SEALED"
            );
            assert_eq!(output, [0; 3]);
            assert_eq!(source.usage(), before);
            Ok(())
        },
    );
    assert_eq!(error.code, "SCOPE_PROBE_COMPLETE");
}

#[test]
fn scope_real_v3_full_bound_queries_and_fresh_verify_release_temporary_memory() {
    for bound in [false, true] {
        let (f, limits, rows, proof) = Fixture::columnar();
        let cache = RowGroupCachePool::from_limits_with_memory(&limits, f.root.clone()).unwrap();
        let reader = open_reader(&f, limits, proof, bound, cache.clone());
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
        assert!(
            cache.usage().unwrap().source_buffer_memory.peak
                >= quote(&f.source, FrameReadScopePolicy::SingleFrame)
        );
        let before = f.source.usage();
        assert_eq!(reader.all_rows().unwrap(), rows);
        assert!(f.source.usage().backend_calls > before.backend_calls);
        let retained = f.root.usage().used;
        let before = f.source.usage();
        reader.verify().unwrap();
        assert!(f.source.usage().backend_calls > before.backend_calls);
        assert_eq!(f.root.usage().used, retained);
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
        assert_eq!(f.provider.decrypts.load(Ordering::Relaxed), 1);
        drop(reader);
        drop(cache);
        drop(f.source);
        assert_eq!(f.root.usage().used, 0);
    }
}

#[test]
fn scope_queries_and_fresh_verify_authenticate_again_after_physical_tamper() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let (f, limits, rows, proof) = Fixture::columnar();
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, f.root.clone()).unwrap();
    let baseline_cache =
        RowGroupCachePool::from_limits_with_memory(&limits, f.root.clone()).unwrap();
    let baseline = cognivium_storage_columnar::SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        Arc::new(OriginalRequests(f.source.clone())),
        0..f.source.len(),
        limits.clone(),
        baseline_cache.clone(),
        Arc::new(cognivium_storage_columnar::ColumnCodecRegistry::with_builtins()),
        proof.clone(),
    ).unwrap();
    let reader = open_reader(&f, limits, proof, true, cache.clone());
    let retained = f.root.usage().used;
    assert!(f.binding.logical_bytes > CHUNK_BYTES as u64);
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&f.path)
        .unwrap();
    file.seek(SeekFrom::Start(4096)).unwrap();
    let mut original = [0; 1];
    file.read_exact(&mut original).unwrap();
    file.seek(SeekFrom::Start(4096)).unwrap();
    file.write_all(&[original[0] ^ 1]).unwrap();
    file.sync_data().unwrap();
    let original_query = baseline.all_rows().unwrap_err();
    assert_eq!(original_query.code, "BYTE_SOURCE_IO");
    assert_eq!(reader.all_rows().unwrap_err().code, original_query.code);
    let original_verify = baseline.verify().unwrap_err();
    assert_eq!(reader.verify().unwrap_err().code, original_verify.code);
    assert_eq!(f.root.usage().used, retained);
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    assert_eq!(baseline_cache.usage().unwrap().source_buffer_memory.used, 0);
    file.seek(SeekFrom::Start(4096)).unwrap();
    file.write_all(&original).unwrap();
    file.sync_data().unwrap();
    reader.verify().unwrap();
    assert_eq!(reader.all_rows().unwrap(), rows);
    assert_eq!(reader.integrity_usage().full_verification_failures, 1);
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    assert_eq!(f.provider.decrypts.load(Ordering::Relaxed), 1);
}
