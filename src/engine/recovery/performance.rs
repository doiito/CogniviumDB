//! Opt-in component A/B plus full Engine open; no cold-HDD or global RSS claim.
use super::*;
use cognivium_recovery_pack_local::PackCompression;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_testkit::process::copy_tree;
use serde_json::{Value, json};

fn old_recovery(config: &DatabaseConfig, storage: &LocalStorage) -> (State, usize) {
    let (_wal, records) = Wal::open_with_config(
        &config.data_dir,
        config.wal.clone(),
        cognivium_wal::OpenMode::Existing,
    )
    .unwrap();
    let head = storage.head().unwrap().0;
    assert!(!authority::needs_migration(storage, head).unwrap());
    let checkpoint = load_checkpoint_records(storage, head).unwrap();
    let payloads: BTreeMap<_, _> = checkpoint
        .iter()
        .map(|r| (r.commit_seq(), serde_json::to_vec(r).unwrap()))
        .collect();
    let retained_bytes = payloads.values().map(Vec::capacity).sum();
    let mut state = State::default();
    for record in checkpoint {
        apply_durable_record(&mut state, record).unwrap();
    }
    assert_eq!(state.commit_seq, head);
    for record in records {
        if record.commit_seq() <= head {
            assert_eq!(
                payloads[&record.commit_seq()],
                serde_json::to_vec(&record).unwrap()
            );
        } else {
            apply_durable_record(&mut state, record).unwrap();
        }
    }
    (state, retained_bytes)
}

fn sample(config: &DatabaseConfig, storage: &LocalStorage, new: bool) -> (State, u64, Value) {
    let before = process_io_counters();
    let start = Instant::now();
    let (state, capacity, canonical_bytes) = if new {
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
            )
            .unwrap();
        let (state, stats) = proof.restore(config, &wal, storage).unwrap();
        (
            state,
            stats.proof_capacity_bytes,
            Some(stats.canonical_bytes_hashed),
        )
    } else {
        let (state, bytes) = old_recovery(config, storage);
        (state, bytes, None)
    };
    let ns = u64::try_from(start.elapsed().as_nanos()).unwrap();
    let io = before.zip(process_io_counters()).map(|(a,b)| json!({
        "storage_bytes":[b.storage_bytes[0].saturating_sub(a.storage_bytes[0]),b.storage_bytes[1].saturating_sub(a.storage_bytes[1])],
        "read_write_calls":[b.read_write_calls[0].saturating_sub(a.read_write_calls[0]),b.read_write_calls[1].saturating_sub(a.read_write_calls[1])]
    }));
    (
        state,
        ns,
        json!({"capacity_bytes":capacity,"canonical_buffer_bytes":if new { CANONICAL_BUFFER_BYTES } else { 0 },"canonical_bytes_hashed":canonical_bytes,"process_io":io}),
    )
}

fn assert_state(state: &State, count: u64) {
    assert_eq!(state.commit_seq, count);
    assert_eq!(state.resources.len(), count as usize);
    assert_eq!(state.integration_idempotency.len(), count as usize);
    for seq in 1..=count {
        let resource = state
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
                let mut old = Vec::new();
                let mut new = Vec::new();
                let mut counters = Vec::new();
                for round in 0..30 {
                    let mut pair = serde_json::Map::new();
                    for candidate in if round % 2 == 0 {
                        [false, true]
                    } else {
                        [true, false]
                    } {
                        let (state, ns, costs) = if candidate {
                            sample(&pack_config, &pack_storage, true)
                        } else {
                            sample(&full_config, &full_storage, false)
                        };
                        assert_state(&state, count + tail_records);
                        if candidate {
                            new.push(ns);
                        } else {
                            old.push(ns);
                        }
                        pair.insert(if candidate { "new" } else { "old" }.into(), costs);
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
            "old_component":distribution(&old),"new_component":distribution(&new),"paired_change_ci95":paired_change_ci95(&old,&new),
            "component_counters":counters,"complete_engine_open":distribution(&opens),"complete_engine_verify":distribution(&verifies),"recovery_stats":stats}));
            }
        }
    }
    write_report(report, &json!({"format_version":1,"source_commit":commit,"source_dirty":dirty,"environment":environment,
        "scope":"Component includes WAL open/sync, checkpoint proof and State rebuild; preopened storage excludes startup deep validation and index construction. Full Engine open measured separately without old full-Engine baseline. capacity old=canonical checkpoint Vec capacities only, new=proof pages+directory; neither is global peak RSS. Software process I/O is not device requests.","cases":cases})).unwrap();
}

fn request(seq: u64) -> ResourceWriteRequest {
    serde_json::from_value(json!({"id":format!("r-{seq}"),
        "payload":{"kind":"resource","iri":format!("urn:{seq}"),"scope":"recovery-bench"},
        "attributes":{"data":"x".repeat(4096)}}))
    .unwrap()
}
