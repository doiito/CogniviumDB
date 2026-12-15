//! Opt-in component A/B plus full Engine open; no cold-HDD or global RSS claim.
use super::proof_memory::CANONICAL_BUFFER_BYTES;
use super::*;
use cognivium_recovery_pack_local::PackCompression;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_testkit::process::copy_tree;
use serde_json::{Value, json};

fn sample(config: &DatabaseConfig, storage: &LocalStorage) -> (State, u64, Value) {
    let before = process_io_counters();
    let start = Instant::now();
    let mut proof = RecoveryProof::new(&config.recovery).unwrap();
    let wal = Wal::open_with_visitor(
        &config.data_dir,
        config.wal.clone(),
        cognivium_wal::OpenMode::Existing,
        |record| proof.append(record),
    )
    .unwrap();
    let snapshot = wal.snapshot();
    proof
        .attach_anchor(
            &config.data_dir,
            &config.recovery,
            snapshot.retention_anchor.as_ref(),
            wal.device_io(),
            cognivium_resource_governor::IoContext::commit_recovery(),
        )
        .unwrap();
    let parent =
        cognivium_common::SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory =
        memory_consolidation_memory::MemoryConsolidationMemory::new_replay(parent.clone());
    let (state, stats) = proof
        .restore(config, &wal, storage, None, &replay_memory, &parent)
        .unwrap();
    let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
    let io = before.zip(process_io_counters()).map(|(a,b)| json!({
        "storage_bytes":[b.storage_bytes[0].saturating_sub(a.storage_bytes[0]),b.storage_bytes[1].saturating_sub(a.storage_bytes[1])],
        "read_write_calls":[b.read_write_calls[0].saturating_sub(a.read_write_calls[0]),b.read_write_calls[1].saturating_sub(a.read_write_calls[1])]
    }));
    (
        state,
        ns,
        json!({"proof_capacity_bytes":stats.proof_capacity_bytes,"canonical_buffer_bytes":CANONICAL_BUFFER_BYTES,
            "canonical_bytes_hashed":stats.canonical_bytes_hashed,"pack_records":stats.recovery_pack_records,
            "retained_wal_records":stats.retained_wal_records,"process_io":io}),
    )
}

fn assert_state(state: &State, count: u64) {
    assert_eq!(state.commit_seq, count);
    assert_eq!(state.resource.resources.len(), count as usize);
    assert_eq!(state.resource.integration_idempotency.len(), count as usize);
    for seq in 1..=count {
        let resource = state
            .resource
            .resources
            .values()
            .find(|r| r.system_from == seq)
            .unwrap();
        assert_eq!(resource.version, 1);
        assert_eq!(resource.attributes["data"], "x".repeat(4096));
    }
}

#[test]
#[ignore = "requires COGNIVIUM_RECOVERY_REPORT on persistent media; 30 paired recovery and full Engine samples"]
fn bounded_recovery_cost_and_complete_engine_open() {
    let (report, mut environment) = report_from_env("COGNIVIUM_RECOVERY_REPORT").unwrap();
    environment["cache_state"] = json!("warm OS cache; no eviction or exclusive device");
    let commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    let report_path = PathBuf::from(std::env::var("COGNIVIUM_RECOVERY_REPORT").unwrap());
    let root = tempfile::tempdir_in(report_path.parent().unwrap()).unwrap();
    let mut cases = Vec::new();
    for storage_adaptive in [false, true] {
        for pack_compression in [PackCompression::Raw, PackCompression::AdaptiveZstdLevel1] {
            for tail_records in [0_u64, 1, 64] {
                let label = format!(
                    "storage-{storage_adaptive}-pack-{pack_compression:?}-tail-{tail_records}"
                );
                let seed_path = root.path().join(format!("seed-{label}"));
                let full_path = root.path().join(format!("full-wal-{label}"));
                let pack_path = root.path().join(format!("pack-{label}"));
                let mut seed_config = DatabaseConfig::new(&seed_path);
                seed_config.wal.segment_bytes = 64 * 1024;
                seed_config.storage.columnar.max_cached_row_group_bytes = 1;
                if storage_adaptive {
                    seed_config.storage.columnar.payload_compression =
                        cognivium_storage_columnar::PayloadCompression::AdaptiveZstdLevel1;
                }
                let count = 256;
                let db = Database::open(seed_config.clone()).unwrap();
                for seq in 1..=count {
                    db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
                        .unwrap();
                }
                // Build the same complete storage snapshot while deliberately retaining
                // the full WAL baseline. Engine checkpoint is measured as the conversion.
                db.storage.checkpoint(CommitSeq(count)).unwrap();
                drop(db);
                copy_tree(&seed_path, &full_path).unwrap();
                copy_tree(&seed_path, &pack_path).unwrap();

                let mut full_config = seed_config.clone();
                full_config.data_dir = full_path;
                let mut pack_config = seed_config.clone();
                pack_config.data_dir = pack_path;
                pack_config.recovery.pack.compression = pack_compression;
                let pack_db = Database::open(pack_config.clone()).unwrap();
                let checkpoint_start = Instant::now();
                let checkpoint = pack_db.checkpoint().unwrap();
                let checkpoint_ns = u64::try_from(checkpoint_start.elapsed().as_nanos()).unwrap();
                let full_db = Database::open(full_config.clone()).unwrap();
                for seq in count + 1..=count + tail_records {
                    let item = request(seq);
                    pack_db
                        .upsert_resource("t", &format!("k-{seq}"), &item)
                        .unwrap();
                    full_db
                        .upsert_resource("t", &format!("k-{seq}"), &item)
                        .unwrap();
                }
                drop(pack_db);
                drop(full_db);
                let full_storage = LocalStorage::open_with_config(
                    &full_config.data_dir,
                    full_config.storage.clone(),
                )
                .unwrap();
                let pack_storage = LocalStorage::open_with_config(
                    &pack_config.data_dir,
                    pack_config.storage.clone(),
                )
                .unwrap();
                let mut full_wal = Vec::new();
                let mut recovery_pack = Vec::new();
                let mut counters = Vec::new();
                for round in 0..30 {
                    let mut pair = serde_json::Map::new();
                    for candidate in if round % 2 == 0 {
                        [false, true]
                    } else {
                        [true, false]
                    } {
                        let (state, ns, costs) = if candidate {
                            sample(&pack_config, &pack_storage)
                        } else {
                            sample(&full_config, &full_storage)
                        };
                        assert_state(&state, count + tail_records);
                        if candidate {
                            recovery_pack.push(ns);
                        } else {
                            full_wal.push(ns);
                        }
                        pair.insert(
                            if candidate {
                                "recovery_pack"
                            } else {
                                "full_wal"
                            }
                            .into(),
                            costs,
                        );
                    }
                    counters.push(pair);
                }
                drop(full_storage);
                drop(pack_storage);
                let mut opens = Vec::new();
                let mut verifies = Vec::new();
                let mut stats = Vec::new();
                for _ in 0..30 {
                    let start = Instant::now();
                    let db = Database::open(pack_config.clone()).unwrap();
                    opens.push(u64::try_from(start.elapsed().as_nanos()).unwrap());
                    stats.push(serde_json::to_value(&db.recovery_stats).unwrap());
                    assert_state(&db.state.read().unwrap(), count + tail_records);
                    assert_eq!(db.recovery_stats.checkpoint_records, count);
                    let start = Instant::now();
                    assert_eq!(db.verify().unwrap().commit_seq, count + tail_records);
                    verifies.push(u64::try_from(start.elapsed().as_nanos()).unwrap());
                }
                cases.push(json!({"storage_adaptive":storage_adaptive,"pack_compression":pack_compression,
            "component_records":count + tail_records,"pack_records":count,"tail_records":tail_records,
            "resource_payload_bytes":4096,"checkpoint_conversion_ns":checkpoint_ns,
            "recovery_pack_bytes":checkpoint.recovery_pack_bytes,
            "full_wal_component":distribution(&full_wal),"recovery_pack_component":distribution(&recovery_pack),
            "pack_relative_to_full_wal_ci95":paired_change_ci95(&full_wal,&recovery_pack),
            "component_counters":counters,"complete_engine_open":distribution(&opens),"complete_engine_verify":distribution(&verifies),"recovery_stats":stats}));
            }
        }
    }
    write_report(report, &json!({"format_version":1,"source_commit":commit,"source_dirty":dirty,"environment":environment,
        "checksum":cognivium_common::checksum::process_kernel().info(),
        "scope":"Paired component paths use the same bounded two-pass proof and State rebuild over identical logical data: one retains full WAL, one uses recovery pack plus tail. Preopened storage excludes startup deep validation and index construction. Full Engine pack open is measured separately. Proof capacity is not global peak RSS. Software process I/O is not device requests.","cases":cases})).unwrap();
}

fn request(seq: u64) -> ResourceWriteRequest {
    serde_json::from_value(json!({"id":format!("r-{seq}"),
        "payload":{"kind":"resource","iri":format!("urn:{seq}"),"scope":"recovery-bench"},
        "attributes":{"data":"x".repeat(4096)}}))
    .unwrap()
}
