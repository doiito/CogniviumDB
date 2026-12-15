use super::*;
use crate::model::{DeleteRequest, ResourcePayload, ResourceWriteRequest};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Barrier};

fn wal_bytes(directory: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut result = BTreeMap::new();
    let mut pending = vec![directory.join("wal")];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                result.insert(path.clone(), std::fs::read(path).unwrap());
            }
        }
    }
    result
}

pub(super) fn resource(id: &str, expected_version: Option<u64>) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Resource {
            iri: format!("urn:native-fence:{id}"),
            types: vec!["native-fence".into()],
            scope: "test".into(),
        },
        attributes: BTreeMap::new(),
        expected_version,
    }
}

fn bind(db: &Database, tenant: &str, subject: &str) {
    let admin = principal(tenant, subject, true);
    db.publish_object_policy(
        &admin,
        &format!("policy-{tenant}"),
        &request(tenant, 1, None, subject),
    )
    .unwrap();
    db.bind_object_security_anchor(
        &admin,
        &ObjectSecurityAnchorAuthority::trusted_host(&format!("control-{tenant}")).unwrap(),
        &format!("anchor-{tenant}"),
        30_000,
    )
    .unwrap();
}

#[test]
fn governed_tenant_rejects_native_create_update_delete_and_replay_before_mutation() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let original = resource("legacy", None);
    let first = db
        .upsert_resource("tenant-a", "legacy-create", &original)
        .unwrap();
    assert_eq!((first.version, first.commit_seq), (1, 1));

    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(
        &admin,
        "first-policy",
        &request("tenant-a", 1, None, "admin-a"),
    )
    .unwrap();
    db.bind_object_security_anchor(
        &admin,
        &ObjectSecurityAnchorAuthority::trusted_host("native-fence-control").unwrap(),
        "bind-anchor",
        30_000,
    )
    .unwrap();
    db.checkpoint().unwrap();
    let head = db.metrics().unwrap().commit_seq;
    let manifest = root.path().join("base/MANIFEST.json");
    let manifest_before = std::fs::read(&manifest).unwrap();
    let wal_before = wal_bytes(root.path());
    let audit_before = db.audit("tenant-a", 0, 100).unwrap().len();
    let outbox_before = db.outbox("tenant-a", 0, 100).unwrap().len();

    let attempts = [
        db.upsert_resource("tenant-a", "governed-create", &resource("new", None)),
        db.upsert_resource("tenant-a", "governed-update", &resource("legacy", Some(1))),
        db.delete_resource(
            "tenant-a",
            "legacy",
            "governed-delete",
            &DeleteRequest {
                expected_version: 1,
                reason: "governed".into(),
            },
        ),
        db.upsert_resource("tenant-a", "legacy-create", &original),
    ];
    for result in attempts {
        assert!(matches!(result, Err(Error::Forbidden)));
    }

    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(std::fs::read(manifest).unwrap(), manifest_before);
    assert_eq!(wal_bytes(root.path()), wal_before);
    assert_eq!(db.audit("tenant-a", 0, 100).unwrap().len(), audit_before);
    assert_eq!(db.outbox("tenant-a", 0, 100).unwrap().len(), outbox_before);
    assert!(matches!(
        db.resource("tenant-a", "new", None),
        Err(Error::NotFound)
    ));
    let stored = db.resource("tenant-a", "legacy", None).unwrap();
    assert_eq!((stored.version, stored.deleted), (1, false));
}

#[test]
fn durable_fence_covers_every_resource_kind_without_cross_tenant_spill() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("db");
    let backup = root.path().join("backup");
    let db = Database::open(test_config::bounded_database_fixture(&data)).unwrap();
    bind(&db, "tenant-a", "admin-a");
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    drop(db);

    for path in [&data, &backup] {
        let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
        let head = db.metrics().unwrap().commit_seq;
        for (id, payload) in [
            (
                "resource",
                serde_json::json!({"kind":"resource","iri":"urn:fenced","scope":"test"}),
            ),
            (
                "entity",
                serde_json::json!({"kind":"entity","canonical_id":"urn:fenced:entity","entity_type":"test","state":"active"}),
            ),
            (
                "artifact",
                serde_json::json!({"kind":"artifact","uri":"urn:fenced:artifact","content_digest":format!("sha256:{}", "ab".repeat(32)),"mime_type":"text/plain"}),
            ),
            (
                "chunk",
                serde_json::json!({"kind":"chunk","artifact_id":"missing","locator":"line:1","text":"fenced"}),
            ),
        ] {
            let request: ResourceWriteRequest =
                serde_json::from_value(serde_json::json!({"id":id,"payload":payload})).unwrap();
            assert!(matches!(
                db.upsert_resource("tenant-a", &format!("fenced-{id}"), &request),
                Err(Error::Forbidden)
            ));
        }
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        db.verify().unwrap();
    }

    let mut replica_config = test_config::bounded_database_fixture(&backup);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica_wal_before = wal_bytes(&backup);
    let replica = Database::open(replica_config).unwrap();
    let replica_head = replica.metrics().unwrap().commit_seq;
    assert!(matches!(
        replica.upsert_resource("tenant-a", "replica-write", &resource("replica", None)),
        Err(Error::CodedConflict { ref code, .. }) if code == "READ_ONLY_REPLICA"
    ));
    assert_eq!(replica.metrics().unwrap().commit_seq, replica_head);
    assert_eq!(wal_bytes(&backup), replica_wal_before);
    replica.verify().unwrap();
    drop(replica);

    let db = Database::open(test_config::bounded_database_fixture(&data)).unwrap();
    db.upsert_resource("tenant-b", "other-tenant", &resource("other", None))
        .unwrap();
    let policy_only = principal("tenant-c", "admin-c", true);
    db.publish_object_policy(
        &policy_only,
        "policy-only",
        &request("tenant-c", 1, None, "admin-c"),
    )
    .unwrap();
    db.upsert_resource(
        "tenant-c",
        "policy-only-resource",
        &resource("policy-only", None),
    )
    .unwrap();
    assert_eq!(db.resource("tenant-b", "other", None).unwrap().version, 1);
    assert_eq!(
        db.resource("tenant-c", "policy-only", None)
            .unwrap()
            .version,
        1
    );
}

#[test]
fn anchor_binding_and_native_write_are_linearized_by_the_commit_gate() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(test_config::bounded_database_fixture(root.path())).unwrap());
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "policy", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let binder = {
        let db = db.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let admin = principal("tenant-a", "admin-a", true);
            barrier.wait();
            db.bind_object_security_anchor(
                &admin,
                &ObjectSecurityAnchorAuthority::trusted_host("race-control").unwrap(),
                "race-anchor",
                30_000,
            )
        })
    };
    let writer = {
        let db = db.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            barrier.wait();
            db.upsert_resource("tenant-a", "race-write", &resource("race", None))
        })
    };
    barrier.wait();
    let binding = binder.join().unwrap();
    let write = writer.join().unwrap();
    match binding {
        Ok(_) => {}
        Err(Error::Backpressure { .. }) => {
            db.bind_object_security_anchor(
                &admin,
                &ObjectSecurityAnchorAuthority::trusted_host("race-control").unwrap(),
                "race-anchor",
                30_000,
            )
            .unwrap();
        }
        Err(error) => panic!("unexpected anchor race result: {error}"),
    }
    assert!(write.is_ok() || matches!(&write, Err(Error::Forbidden | Error::Backpressure { .. })));
    assert!(matches!(
        db.upsert_resource("tenant-a", "after-anchor", &resource("after", None)),
        Err(Error::Forbidden)
    ));
    match write {
        Ok(_) => assert_eq!(db.resource("tenant-a", "race", None).unwrap().version, 1),
        Err(Error::Forbidden | Error::Backpressure { .. }) => assert!(matches!(
            db.resource("tenant-a", "race", None),
            Err(Error::NotFound)
        )),
        Err(error) => panic!("unexpected native race result: {error}"),
    }
    db.verify().unwrap();
}
