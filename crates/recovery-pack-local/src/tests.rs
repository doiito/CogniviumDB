use super::*;
use cognivium_common::{Digest, StableError, checksum};
use cognivium_page_codec::{
    CompressionProbe, CompressionProbeKey, FIRST_EXTENSION_PROBE_ID, PageCodecRuntime,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use std::{
    fs,
    panic::{AssertUnwindSafe, catch_unwind},
};

fn input() -> Vec<Vec<u8>> {
    let mut seed = 0x1234_5678_9abc_def0_u64;
    let random = (0..70_001)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    vec![
        Vec::new(),
        b"one".to_vec(),
        vec![b'x'; 4095],
        vec![b'y'; 65_535],
        (0..100_003).map(|n| (n % 251) as u8).collect(),
        random,
        "边界与转义\"\\λ".repeat(3072).into_bytes(),
    ]
}

fn publish_values(
    directory: &std::path::Path,
    config: &RecoveryPackConfig,
    values: &[Vec<u8>],
) -> cognivium_common::Result<PublishedPack> {
    publish(directory, config, values.len() as u64, |visitor| {
        for (index, value) in values.iter().enumerate() {
            visitor(index as u64 + 1, value)?;
        }
        Ok(())
    })
}

fn codec_runtime(limit: usize) -> PageCodecRuntime {
    PageCodecRuntime::with_builtins(cognivium_common::SharedMemoryBudget::new(limit)).unwrap()
}

#[test]
fn legacy_config_without_probe_uses_the_stable_builtin() {
    let expected = RecoveryPackConfig::default();
    let mut value = serde_json::to_value(&expected).unwrap();
    value.as_object_mut().unwrap().remove("compression_probe");
    let decoded: RecoveryPackConfig = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, expected);
}

#[test]
fn legacy_config_without_capacity_reserve_uses_the_safe_default() {
    let expected = RecoveryPackConfig::default();
    let mut value = serde_json::to_value(&expected).unwrap();
    value
        .as_object_mut()
        .unwrap()
        .remove("capacity_emergency_reserve_bytes");
    let decoded: RecoveryPackConfig = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, expected);
}

#[test]
fn capacity_rejection_precedes_namespace_and_growth_retries_after_release() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let directory = root.path().join("recovery");
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let codecs = codec_runtime(16 * 1024 * 1024);
    let counters = RecoveryPackCapacityCounters::default();
    let namespace_counters = RecoveryPackNamespaceCounters::default();
    let held = governor
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    let mut consumed = false;
    let error = publish_with_resources(
        &directory,
        &RecoveryPackConfig::default(),
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
            .with_capacity_counters(&counters)
            .with_namespace_counters(&namespace_counters),
        |_| {
            consumed = true;
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert!(!consumed);
    assert!(!directory.exists());
    assert_eq!(counters.snapshot().namespace_admissions, 0);
    assert_eq!(counters.snapshot().rejections, 1);
    drop(held);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);

    let config = RecoveryPackConfig {
        page_decoded_bytes: 128 * 1024,
        max_record_bytes: 128 * 1024,
        capacity_emergency_reserve_bytes: 1,
        ..Default::default()
    };
    let mut growth_owner = None;
    let payload = vec![b'x'; 128 * 1024];
    let error = publish_with_resources(
        &directory,
        &config,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
            .with_capacity_counters(&counters)
            .with_namespace_counters(&namespace_counters),
        |sink| {
            growth_owner = Some(
                governor
                    .reserve_capacity(u64::MAX, u64::MAX - 2 * 1024 * 1024 * 1024, 0)
                    .unwrap(),
            );
            sink(1, &payload)
        },
    )
    .unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert!(directory.exists());
    assert!(fs::read_dir(&directory).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with('.')
    }));
    let failed = counters.snapshot();
    assert_eq!(failed.namespace_admissions, 1);
    assert_eq!(failed.growth_admissions, 0);
    assert!(failed.rejections >= 2);
    drop(growth_owner.take());
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    reconcile_with_governor(
        &directory,
        None,
        &config,
        &governor,
        IoContext::maintenance(),
    )
    .unwrap();

    let published = publish_with_resources(
        &directory,
        &config,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
            .with_capacity_counters(&counters)
            .with_namespace_counters(&namespace_counters),
        |sink| sink(1, &payload),
    )
    .unwrap();
    assert_eq!(
        verify(&directory, &published.descriptor, &config)
            .unwrap()
            .descriptor
            .record_count,
        1
    );
    assert!(counters.snapshot().growth_admissions > 0);
    assert_eq!(namespace_counters.snapshot().inventory_scan_passes, 2);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[derive(Debug)]
struct RejectingCompressionProbe;

impl CompressionProbe for RejectingCompressionProbe {
    fn key(&self) -> CompressionProbeKey {
        CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1)
    }

    fn name(&self) -> &'static str {
        "recovery_reject_probe"
    }

    fn should_attempt(&self, _: &[u8]) -> bool {
        false
    }
}

#[test]
fn raw_and_adaptive_roundtrip_empty_boundaries_and_dedicated_pages() {
    for compression in [
        PackCompression::Raw,
        PackCompression::AdaptiveZstdLevel1,
        PackCompression::AdaptiveLz4Fast,
    ] {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("recovery");
        let mut config = RecoveryPackConfig {
            compression,
            ..Default::default()
        };
        config.max_record_bytes = 128 * 1024;
        let values = input();
        let published = publish_values(&directory, &config, &values).unwrap();
        assert_eq!(published.descriptor.record_count, values.len() as u64);
        assert_eq!(published.descriptor.first_commit_seq, 1);
        assert!(published.descriptor.page_count >= 4);
        if compression == PackCompression::Raw {
            assert_eq!(published.descriptor.compressed_pages, 0);
        } else {
            assert!(published.descriptor.compressed_pages > 0);
            assert!(published.descriptor.raw_pages > 0);
        }
        let written = published.codec_usage;
        assert_eq!(written.raw_pages, published.descriptor.raw_pages);
        assert_eq!(
            written.compressed_pages,
            published.descriptor.compressed_pages
        );
        assert_eq!(written.encoded_crc_calls, published.descriptor.page_count);
        assert_eq!(written.decoded_crc_calls, written.compressed_pages);
        assert_eq!(written.record_crc_calls, values.len() as u64);
        assert_eq!(
            written.record_crc_bytes,
            values.iter().map(|value| value.len() as u64).sum::<u64>()
        );
        if compression == PackCompression::Raw {
            assert_eq!(written.compression_attempts, 0);
            assert_eq!(written.compression_probe_calls, 0);
            assert_eq!(written.codec.calls, 0);
            assert_eq!(written.decoded_crc_bytes, 0);
        } else {
            assert_eq!(
                written.compression_probe_calls,
                written.raw_pages + written.compressed_pages
            );
            assert_eq!(
                written.compression_attempts,
                written.compression_accepted_pages + written.compression_fallback_pages
            );
            assert_eq!(
                written.compression_prescreen_rejected_pages + written.compression_fallback_pages,
                written.raw_pages
            );
            assert_eq!(written.compression_accepted_pages, written.compressed_pages);
            assert_eq!(written.codec.calls, written.compression_attempts);
        }
        assert!(written.invariants_hold());
        let mut actual = Vec::new();
        let report = visit(
            &directory,
            &published.descriptor,
            &config,
            |seq, payload| {
                actual.push((seq, payload.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(report.codec_usage.raw_pages, published.descriptor.raw_pages);
        assert_eq!(
            report.codec_usage.compressed_pages,
            published.descriptor.compressed_pages
        );
        assert_eq!(
            report.codec_usage.codec.calls,
            report.codec_usage.compressed_pages
        );
        assert_eq!(report.codec_usage.record_crc_calls, values.len() as u64);
        assert!(report.codec_usage.invariants_hold());
        assert_eq!(
            actual,
            values
                .iter()
                .enumerate()
                .map(|(i, v)| (i as u64 + 1, v.clone()))
                .collect::<Vec<_>>()
        );
        assert!(report.maximum_decoded_page_bytes > config.page_decoded_bytes);
        assert_eq!(
            verify(&directory, &published.descriptor, &config).unwrap(),
            report
        );

        let empty = publish_values(&directory, &config, &[]).unwrap();
        assert_eq!(
            (
                empty.descriptor.first_commit_seq,
                empty.descriptor.last_commit_seq,
                empty.descriptor.page_count
            ),
            (0, 0, 0)
        );
        assert_eq!(
            verify(&directory, &empty.descriptor, &config)
                .unwrap()
                .decoded_bytes,
            0
        );
    }
}

#[test]
fn lz4_pack_has_stable_bytes_and_rejects_descriptor_codec_mismatch() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("recovery");
    let config = RecoveryPackConfig {
        page_decoded_bytes: 4096,
        compression: PackCompression::AdaptiveLz4Fast,
        ..Default::default()
    };
    let values = vec![
        vec![b'a'; 3000],
        (0..3000).map(|index| (index % 17) as u8).collect(),
        vec![b'z'; 3000],
    ];
    let published = publish_values(&directory, &config, &values).unwrap();
    assert_eq!(published.descriptor.raw_pages, 0);
    assert_eq!(published.descriptor.compressed_pages, 3);
    assert_eq!(
        published.descriptor.digest.value,
        "7f9b812426bc8b282e39dcd760a60eed9e237f66ed792383a3674c52b9f4e196"
    );

    let mut mismatched = published.descriptor.clone();
    mismatched.compression = PackCompression::AdaptiveZstdLevel1;
    assert_eq!(
        verify(&directory, &mismatched, &config).unwrap_err().code,
        "RECOVERY_PACK_CORRUPT"
    );
}

#[test]
fn existing_raw_and_zstd_pack_bytes_remain_stable() {
    let values = vec![
        vec![b'a'; 3000],
        (0..3000).map(|index| (index % 17) as u8).collect(),
        vec![b'z'; 3000],
    ];
    for (compression, expected) in [
        (
            PackCompression::Raw,
            "72a8007f02c8d6b53f59d4a54a20df484b526fa760e23434f42603898dc23d8e",
        ),
        (
            PackCompression::AdaptiveZstdLevel1,
            "39f34990208c0f6670c3dc0936f7238ac7bdec912a6f7a4f6658cfea44fea1e4",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig {
            page_decoded_bytes: 4096,
            compression,
            ..Default::default()
        };
        let published = publish_values(&root.path().join("recovery"), &config, &values).unwrap();
        assert_eq!(published.descriptor.digest.value, expected);
    }
}

#[test]
fn publisher_rejects_sequence_size_count_and_directory_limits_without_receipt() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("recovery");
    let config = RecoveryPackConfig {
        max_record_bytes: 3,
        ..Default::default()
    };
    assert!(publish(&directory, &config, 1, |v| v(1, b"four")).is_err());
    assert!(publish(&directory, &config, 2, |v| v(1, b"one")).is_err());
    assert!(publish(&directory, &config, 1, |v| v(2, b"one")).is_err());
    assert!(
        publish(&directory, &config, 1, |v| {
            v(1, b"one")?;
            v(2, b"two")
        })
        .is_err()
    );
    assert!(
        fs::read_dir(&directory).unwrap().all(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with('.'))
    );
    let bad = [
        RecoveryPackConfig {
            page_decoded_bytes: 4095,
            ..Default::default()
        },
        RecoveryPackConfig {
            max_record_bytes: 0,
            ..Default::default()
        },
        RecoveryPackConfig {
            max_records: 0,
            ..Default::default()
        },
        RecoveryPackConfig {
            max_directory_entries: 3,
            ..Default::default()
        },
        RecoveryPackConfig {
            max_expansion_ratio: 0,
            ..Default::default()
        },
    ];
    for config in bad {
        assert!(config.validate().is_err());
    }
}

#[test]
fn every_header_bit_and_payload_corruption_rejects_even_with_reforged_file_digest() {
    let values = vec![b"payload-check".repeat(7000)];
    let config = RecoveryPackConfig {
        max_record_bytes: 128 * 1024,
        compression: PackCompression::AdaptiveZstdLevel1,
        ..Default::default()
    };
    let source = tempfile::tempdir().unwrap();
    let published = publish_values(&source.path().join("recovery"), &config, &values).unwrap();
    let original = fs::read(&published.path).unwrap();
    for byte in 0..format::FILE_HEADER_BYTES + format::PAGE_HEADER_BYTES {
        for bit in 0..8 {
            let target = tempfile::tempdir().unwrap();
            let directory = target.path().join("recovery");
            fs::create_dir(&directory).unwrap();
            let mut changed = original.clone();
            changed[byte] ^= 1 << bit;
            let path = directory.join(&published.descriptor.file_name);
            fs::write(&path, &changed).unwrap();
            let mut descriptor = published.descriptor.clone();
            descriptor.digest = Digest::blake3(&changed);
            assert!(
                verify(&directory, &descriptor, &config).is_err(),
                "byte {byte} bit {bit}"
            );
        }
    }
    let target = tempfile::tempdir().unwrap();
    let directory = target.path().join("recovery");
    fs::create_dir(&directory).unwrap();
    let mut changed = original;
    *changed.last_mut().unwrap() ^= 1;
    fs::write(directory.join(&published.descriptor.file_name), &changed).unwrap();
    let mut descriptor = published.descriptor;
    descriptor.digest = Digest::blake3(&changed);
    assert!(verify(&directory, &descriptor, &config).is_err());
}

#[test]
fn forged_outer_layers_still_cannot_hide_decoded_record_corruption_or_trailing_bytes() {
    let config = RecoveryPackConfig::default();
    let source = tempfile::tempdir().unwrap();
    let published = publish_values(
        &source.path().join("recovery"),
        &config,
        &[b"record".to_vec()],
    )
    .unwrap();
    let mut bytes = fs::read(&published.path).unwrap();
    let payload =
        format::FILE_HEADER_BYTES + format::PAGE_HEADER_BYTES + format::RECORD_HEADER_BYTES;
    bytes[payload] ^= 1;
    let page_start = format::FILE_HEADER_BYTES;
    let body_start = page_start + format::PAGE_HEADER_BYTES;
    let body_crc = checksum::hash(&bytes[body_start..]);
    bytes[page_start + 40..page_start + 44].copy_from_slice(&body_crc.to_le_bytes());
    bytes[page_start + 44..page_start + 48].copy_from_slice(&body_crc.to_le_bytes());
    let header_crc = checksum::hash(&bytes[page_start..page_start + 60]);
    bytes[page_start + 60..page_start + 64].copy_from_slice(&header_crc.to_le_bytes());
    let target = tempfile::tempdir().unwrap();
    let directory = target.path().join("recovery");
    fs::create_dir(&directory).unwrap();
    fs::write(directory.join(&published.descriptor.file_name), &bytes).unwrap();
    let mut descriptor = published.descriptor.clone();
    descriptor.digest = Digest::blake3(&bytes);
    assert!(
        verify(&directory, &descriptor, &config).is_err(),
        "payload CRC remains independent"
    );

    bytes.push(0);
    fs::write(directory.join(&published.descriptor.file_name), &bytes).unwrap();
    descriptor.bytes += 1;
    descriptor.digest = Digest::blake3(&bytes);
    assert!(verify(&directory, &descriptor, &config).is_err());
}

#[test]
fn visitor_failure_is_propagated_and_descriptor_path_is_strict() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("recovery");
    let config = RecoveryPackConfig::default();
    let published =
        publish_values(&directory, &config, &[b"one".to_vec(), b"two".to_vec()]).unwrap();
    let mut calls = 0;
    let error = visit(&directory, &published.descriptor, &config, |_, _| {
        calls += 1;
        Err(StableError::new("CALLER_STOP", "stop"))
    })
    .unwrap_err();
    assert_eq!((calls, error.code.as_str()), (1, "CALLER_STOP"));
    for name in [
        "../escape",
        "PACK-1.cvpack",
        "PACK-00000000000000000000.cvpack",
    ] {
        let mut descriptor = published.descriptor.clone();
        descriptor.file_name = name.into();
        assert!(verify(&directory, &descriptor, &config).is_err());
    }
    #[cfg(unix)]
    {
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&directory, &link).unwrap();
        assert!(verify(&link, &published.descriptor, &config).is_err());
    }
}

#[test]
fn all_publication_errors_and_unwinds_return_no_receipt_and_later_pack_is_valid() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in FaultPoint::ALL {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let directory = root.path().join("recovery");
            let controller = FaultController::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let codecs = codec_runtime(16 * 1024 * 1024);
            let counters = RecoveryPackCapacityCounters::default();
            controller.arm(point, 1, action).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                publish_with_faults_and_resources(
                    &directory,
                    &RecoveryPackConfig::default(),
                    1,
                    |v| v(1, b"record"),
                    controller.clone(),
                    RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
                        .with_capacity_counters(&counters),
                )
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            assert_eq!(
                governor.snapshot().unwrap().capacity.reserved_bytes,
                0,
                "{point:?}"
            );
            let published = publish_with_resources(
                &directory,
                &RecoveryPackConfig::default(),
                1,
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
                    .with_capacity_counters(&counters),
                |sink| sink(1, b"retry"),
            )
            .unwrap();
            verify(
                &directory,
                &published.descriptor,
                &RecoveryPackConfig::default(),
            )
            .unwrap();
            assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        }
    }
}

#[test]
fn governed_pack_is_byte_identical_bounded_classified_and_leak_free() {
    use cognivium_resource_governor::IoClass;

    let authority = tempfile::tempdir().unwrap();
    let governed_root = tempfile::tempdir().unwrap();
    let config = RecoveryPackConfig {
        page_decoded_bytes: 4096,
        ..Default::default()
    };
    let records = [(1, vec![0x11; 100]), (2, vec![0x22; 5000])];
    let expected = publish(authority.path(), &config, 2, |sink| {
        for (seq, payload) in &records {
            sink(*seq, payload)?;
        }
        Ok(())
    })
    .unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 16,
        max_request_bytes: 16,
        ..Default::default()
    })
    .unwrap();
    let published = publish_with_governor(
        governed_root.path(),
        &config,
        2,
        &governor,
        IoContext::maintenance(),
        |sink| {
            for (seq, payload) in &records {
                sink(*seq, payload)?;
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        fs::read(expected.path).unwrap(),
        fs::read(&published.path).unwrap()
    );
    let after_publish = governor.snapshot().unwrap();
    let maintenance = &after_publish.classes[&IoClass::Maintenance];
    assert_eq!(
        maintenance.completed_bytes_total,
        published.descriptor.bytes
    );
    assert!(maintenance.data_admitted_total > 1);
    assert!(maintenance.metadata_admitted_total >= 4);

    let mut observed = Vec::new();
    visit_with_governor(
        governed_root.path(),
        &published.descriptor,
        &config,
        &governor,
        IoContext::bulk(),
        |seq, payload| {
            observed.push((seq, payload.to_vec()));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(observed, records);
    let after_visit = governor.snapshot().unwrap();
    assert_eq!(
        after_visit.classes[&IoClass::Bulk].completed_bytes_total,
        published.descriptor.bytes
    );
    assert_eq!(after_visit.inflight_operations, 0);
    assert_eq!(after_visit.inflight_bytes, 0);
}

#[test]
fn codec_memory_rejection_precedes_every_filesystem_mutation() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("must-not-exist");
    let config = RecoveryPackConfig {
        max_record_bytes: 128 * 1024,
        compression: PackCompression::AdaptiveZstdLevel1,
        ..Default::default()
    };
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let codecs = codec_runtime(1024 * 1024);

    let error = publish_with_resources(
        &directory,
        &config,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        |sink| sink(1, b"record"),
    )
    .unwrap_err();

    assert_eq!(error.code, "RECOVERY_PACK_CODEC_MEMORY");
    assert!(error.retryable);
    assert!(!directory.exists());
    let memory = codecs.memory_snapshot();
    assert_eq!(memory.sessions.used, 0);
    assert_eq!(memory.reservations, 0);
    assert_eq!(memory.rejections, 1);
}

#[test]
fn probe_is_extensible_and_unknown_identity_precedes_filesystem_mutation() {
    let root = tempfile::tempdir().unwrap();
    let missing_directory = root.path().join("missing-probe-must-not-exist");
    let mut config = RecoveryPackConfig {
        compression: PackCompression::AdaptiveLz4Fast,
        compression_probe: CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID + 1, 1),
        ..Default::default()
    };
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let mut codecs = codec_runtime(16 * 1024 * 1024);
    let error = publish_with_resources(
        &missing_directory,
        &config,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        |sink| sink(1, &[b'x'; 4096]),
    )
    .unwrap_err();
    assert_eq!(error.code, "RECOVERY_PACK_COMPRESSION_PROBE");
    assert!(!missing_directory.exists());
    assert_eq!(codecs.memory_snapshot().reservations, 0);

    codecs
        .register_compression_probe(std::sync::Arc::new(RejectingCompressionProbe))
        .unwrap();
    config.compression_probe = CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1);
    let directory = root.path().join("extension-probe");
    let published = publish_with_resources(
        &directory,
        &config,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        |sink| sink(1, &[b'x'; 4096]),
    )
    .unwrap();
    assert_eq!(published.descriptor.raw_pages, 1);
    assert_eq!(published.codec_usage.compression_probe_calls, 1);
    assert_eq!(
        published.codec_usage.compression_prescreen_rejected_pages,
        1
    );
    assert_eq!(published.codec_usage.compression_attempts, 0);
    assert_eq!(published.codec_usage.codec.calls, 0);
    assert!(published.codec_usage.invariants_hold());
}

#[test]
fn adaptive_roundtrip_shares_bounded_codec_memory_and_releases_every_session() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("recovery");
    let config = RecoveryPackConfig {
        page_decoded_bytes: 16 * 1024,
        max_record_bytes: 128 * 1024,
        compression: PackCompression::AdaptiveZstdLevel1,
        ..Default::default()
    };
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let codecs = codec_runtime(16 * 1024 * 1024);
    let values = input();

    let published = publish_with_resources(
        &directory,
        &config,
        values.len() as u64,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        |sink| {
            for (index, value) in values.iter().enumerate() {
                sink(index as u64 + 1, value)?;
            }
            Ok(())
        },
    )
    .unwrap();
    assert!(published.descriptor.compressed_pages > 0);
    let after_publish = codecs.memory_snapshot();
    assert_eq!(after_publish.sessions.used, 0);
    assert!(after_publish.sessions.peak > 0);
    assert!(after_publish.sessions.peak <= after_publish.sessions.limit);
    assert_eq!(after_publish.reservations, 1);

    let mut observed = Vec::new();
    visit_with_resources(
        &directory,
        &published.descriptor,
        &config,
        RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
        |seq, payload| {
            observed.push((seq, payload.to_vec()));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        observed,
        values
            .iter()
            .enumerate()
            .map(|(index, value)| (index as u64 + 1, value.clone()))
            .collect::<Vec<_>>()
    );
    let after_visit = codecs.memory_snapshot();
    assert_eq!(after_visit.sessions.used, 0);
    assert_eq!(after_visit.reservations, 2);
    assert_eq!(after_visit.rejections, 0);
    assert_eq!(after_visit.contract_failures, 0);
}
