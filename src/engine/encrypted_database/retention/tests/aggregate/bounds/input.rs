use super::*;

fn maximum_options(extra: usize) -> RetentionRegisterRequest {
    let mut options = String::from("{\"version\":1");
    options.extend(std::iter::repeat_n(
        ' ',
        64 * 1024 + extra - options.len() - 1,
    ));
    options.push('}');
    assert_eq!(options.len(), 64 * 1024 + extra);
    RetentionRegisterRequest {
        options: serde_json::value::RawValue::from_string(options).unwrap(),
        ..register()
    }
}

fn key(end: char) -> String {
    let mut key = "键".repeat(168);
    key.push_str("\"\\\"\\\"\\\"");
    key.push(end);
    assert_eq!(key.len(), 512);
    key
}

#[test]
fn maximum_native_identity_and_options_replay_exact_receipts() {
    let _physical = physical();
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        let f = Fixture::new(empty, participants, false);
        let mut subject = "审".repeat(40);
        subject.push_str("\"\\\"\\\"\\\"\\");
        assert_eq!(subject.len(), 128);
        let manage = RetentionManageScope::new(&subject, 7, [5; 32]).unwrap();
        assert!(RetentionManageScope::new(&(subject.clone() + "x"), 7, [5; 32]).is_err());
        let registered_key = key('r');
        let built_key = key('b');
        let outputs = f.provider.outputs.load(Ordering::SeqCst);
        let wal = f.provider.wal.load(Ordering::SeqCst);
        assert!(
            f.db.register_retention_generation(
                "system",
                &(registered_key.clone() + "x"),
                &register(),
                &manage,
                Deadline::unbounded()
            )
            .is_err()
        );
        assert!(
            f.db.register_retention_generation(
                "system",
                &registered_key,
                &maximum_options(1),
                &manage,
                Deadline::unbounded()
            )
            .is_err()
        );
        assert_no_outputs(&f, f.head, outputs, wal);
        let request = maximum_options(0);
        let registered =
            f.db.register_retention_generation(
                "system",
                &registered_key,
                &request,
                &manage,
                Deadline::unbounded(),
            )
            .unwrap();
        assert_eq!(registered.view().commit_seq, f.head + 1);
        assert_eq!(actual_subject(&f.db, f.head + 1), subject);
        let built =
            f.db.build_retention_generation(
                "system",
                1,
                &built_key,
                &build(),
                &manage,
                Deadline::unbounded(),
            )
            .unwrap();
        assert_eq!(built.view().commit_seq, f.head + 2);
        assert_eq!(actual_subject(&f.db, f.head + 2), subject);
        let registration = registered.view().clone();
        let logical = built.view().clone();
        drop((registered, built));
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        f.provider.deny_outputs.store(true, Ordering::SeqCst);
        drop(f.db);
        let db = EncryptedDatabase::open(config, runtime).unwrap();
        let replay = db
            .build_retention_generation(
                "system",
                1,
                &built_key,
                &build(),
                &manage,
                Deadline::unbounded(),
            )
            .unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().trace_id, logical.trace_id);
        let registered = db
            .register_retention_generation(
                "system",
                &registered_key,
                &request,
                &manage,
                Deadline::unbounded(),
            )
            .unwrap();
        assert!(registered.view().idempotent_replay);
        assert_eq!(registered.view().trace_id, registration.trace_id);
        assert_eq!(db.commit_seq().unwrap(), logical.commit_seq);
        eprintln!(
            "ENCRYPTED_RETENTION_MAX_INPUT {}",
            serde_json::json!({"empty":empty,"participants":participants,"subject_bytes":128,"key_bytes":512,"options_bytes":65536,"head":logical.commit_seq,"authenticated_replay":true})
        );
    }
}
