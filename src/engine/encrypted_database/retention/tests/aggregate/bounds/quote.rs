use super::*;
use std::sync::Mutex;

#[test]
fn actual_physical_quote_exact_and_one_byte_short_precede_output() {
    let _physical = physical();
    for participants in [None, Some(4)] {
        let f = Fixture::new(false, participants, false);
        let head = begin(&f);
        let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
        let captured = Arc::new(Mutex::new(None));
        let quote = captured.clone();
        let held = Arc::new(Mutex::new(None));
        let block = held.clone();
        let original = parent.clone();
        let outputs = f.provider.outputs.load(Ordering::SeqCst);
        let wal = f.provider.wal.load(Ordering::SeqCst);
        let refusal =
            f.db.runtime
                .test_at_retention_admission(
                    move |m, w, c| {
                        assert!(quote.lock().unwrap().replace([m, w, c]).is_none());
                        *block.lock().unwrap() =
                            Some(original.reserve(original.available_bytes()).unwrap());
                    },
                    || execute(&f.db, &build()),
                )
                .unwrap_err();
        assert!(
            matches!(refusal.error(), Error::Backpressure { .. }),
            "actual original account refusal: {refusal:?}"
        );
        assert_no_outputs(&f, head, outputs, wal);
        drop(refusal);
        drop(held.lock().unwrap().take());
        let [m, w, c] = captured.lock().unwrap().unwrap();
        assert!(m > 1 && w > 1 && c >= w);
        eprintln!(
            "ENCRYPTED_RETENTION_ACTUAL_QUOTE {}",
            serde_json::json!({"participants":participants,"memory":m,"workspace":w,"combined":c})
        );
        let exact = RetentionBuildRequest {
            maximum_operation_memory_bytes: m,
            maximum_workspace_bytes: w,
            maximum_combined_device_bytes: c,
            ..build()
        };
        for field in ["memory", "workspace", "combined"] {
            let mut short = exact;
            match field {
                "memory" => short.maximum_operation_memory_bytes -= 1,
                "workspace" => short.maximum_workspace_bytes -= 1,
                _ => short.maximum_combined_device_bytes -= 1,
            }
            let failure = execute(&f.db, &short).unwrap_err();
            assert!(
                matches!(failure.error(), Error::Backpressure { .. }),
                "original {field} cap refusal: {failure:?}"
            );
            assert_no_outputs(&f, head, outputs, wal);
            drop(failure);
        }
        let built = execute(&f.db, &exact).unwrap();
        assert_eq!(built.view().commit_seq, head + 1);
        assert!(built.progress().io.is_some());
        let trace = built.view().trace_id.clone();
        drop(built);
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        f.provider.deny_outputs.store(true, Ordering::SeqCst);
        drop(f.db);
        let db = EncryptedDatabase::open(config, runtime).unwrap();
        let replay = execute(&db, &exact).unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().trace_id, trace);
        eprintln!(
            "ENCRYPTED_RETENTION_EXACT_QUOTE {}",
            serde_json::json!({"participants":participants,"memory":m,"workspace":w,"combined":c,"head":head+1,"three_one_byte_refusals":true,"authenticated_replay":true})
        );
    }
}
