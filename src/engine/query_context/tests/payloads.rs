use super::*;

#[test]
fn actual_entity_artifact_and_chunk_points_apply_their_own_kind_and_whole_object_policy() {
    let payloads = [
        (
            "entity",
            ObjectKind::Entity,
            serde_json::json!({"kind":"entity","canonical_id":"urn:entity","entity_type":"test","state":"active"}),
        ),
        (
            "artifact",
            ObjectKind::Artifact,
            serde_json::json!({"kind":"artifact","uri":"urn:artifact","content_digest":format!("sha256:{}","ab".repeat(32)),"mime_type":"text/plain"}),
        ),
        (
            "chunk",
            ObjectKind::Chunk,
            serde_json::json!({"kind":"chunk","artifact_id":"artifact","locator":"line:1","text":"protected text"}),
        ),
    ];
    let f = fixture_with_pre_anchor(|db| {
        for (id, _, payload) in &payloads {
            let request: ResourceWriteRequest =
                serde_json::from_value(serde_json::json!({"id":id,"payload":payload})).unwrap();
            db.upsert_resource("tenant-a", id, &request).unwrap();
        }
    });
    for (id, kind, _) in &payloads {
        let created = f.db.resource("tenant-a", id, None).unwrap();
        let principal = ObjectLabelPrincipal::bootstrap(
            "tenant-a",
            "admin",
            7,
            [0x51; 32],
            ObjectLabelRequestScope {
                context: ObjectPolicyRequestScope {
                    agent: None,
                    purpose: None,
                    workspace: None,
                },
                constraints: ObjectLabelConstraints::default(),
                expires_at: Deadline::after(Duration::from_secs(30)),
            },
        )
        .unwrap();
        f.db.update_object_labels(
            &principal,
            &format!("label-{id}"),
            &ObjectLabelUpdateRequest {
                target: ObjectLabelTarget {
                    kind: *kind,
                    id: (*id).into(),
                },
                expected_object_version: 1,
                expected_object_commit: created.system_from,
                expected_revision: None,
                metadata: ObjectLabelMetadata {
                    workspace: Some("space-a".into()),
                    owner: Some("owner-a".into()),
                    classification: Some("private".into()),
                    source: Some("ingest".into()),
                    labels: BTreeMap::new(),
                    denied: false,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    }
    let activate = || {
        f.db.activate_object_security_anchor(
            &manager(),
            &authority(),
            f.source.clone(),
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
            30_000,
        )
        .unwrap()
    };
    activate();
    let mut ctx = context(&f, grant(), options()).unwrap();
    for (id, kind, _) in &payloads {
        let value =
            f.db.resource_with_security_context(
                &mut ctx,
                &ObjectLabelTarget {
                    kind: *kind,
                    id: (*id).into(),
                },
            )
            .unwrap();
        assert_eq!(value.value(&f.db).unwrap().payload.type_name(), *id);
    }
    let lease = f.db.current_object_policy(&manager(), 30_000).unwrap();
    let mut document: serde_json::Value = serde_json::from_str(lease.document()).unwrap();
    document["generation"] = serde_json::json!(2);
    document["rules"].as_array_mut().unwrap().push(serde_json::json!({"id":"deny-artifact","effect":"deny","actions":["resource.read"],"selector":{"subjects":["reader"],"kinds":["artifact"]},"fields":{"all":true,"names":[]}}));
    f.db.publish_object_policy(
        &manager(),
        "deny-artifact",
        &ObjectPolicyPublishRequest {
            document: document.to_string(),
            expected_generation: Some(1),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    activate();
    let mut fresh = context(&f, grant(), options()).unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(
            &mut fresh,
            &ObjectLabelTarget {
                kind: ObjectKind::Artifact,
                id: "artifact".into()
            }
        ),
        Err(Error::Forbidden)
    ));
    f.db.resource_with_security_context(
        &mut fresh,
        &ObjectLabelTarget {
            kind: ObjectKind::Entity,
            id: "entity".into(),
        },
    )
    .unwrap();
}
