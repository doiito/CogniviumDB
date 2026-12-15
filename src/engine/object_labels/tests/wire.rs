use super::*;

pub(in crate::engine) fn atomic_fixture() -> IntegrationRecord {
    let (_, prefix, label) = recovery::fixture();
    let mut object = prefix
        .iter()
        .find_map(|record| match record {
            DurableRecord::Integration(record) => match &record.operation {
                IntegrationOperation::UpsertResource { object } => Some(object.clone()),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    let DurableRecord::Integration(mut record) = label else {
        panic!("label fixture")
    };
    let IntegrationOperation::UpdateObjectLabels { application } = &record.operation else {
        panic!("label fixture")
    };
    let mut value = application.value.clone();
    value.object_commit = record.commit_seq;
    value.metadata.owner = Some("writer-a".into());
    value.metadata.workspace = Some("space-a".into());
    value.metadata.classification = Some("internal".into());
    value.metadata.source = Some("tenant-config".into());
    value.metadata.labels.clear();
    value
        .metadata
        .labels
        .insert("review".into(), "pending".into());
    object.system_from = record.commit_seq;
    let atomic = AtomicCreateApplication {
        decode_owner: None,
        value,
        predecessor: application.predecessor,
        proof: application.proof.clone(),
        policy_generation: application.policy_generation,
        policy_digest: application.policy_digest,
        identity_generation: application.identity_generation,
        context_digest: application.context_digest,
        request_subject: "writer-a".into(),
        request_purpose: Some("research".into()),
        request_workspace: Some("space-a".into()),
        request_id_implicit: false,
        resource_list_transformation: None,
        deadline_ms: application.deadline_ms,
    };
    let mut security_outbox = record.outbox.clone().unwrap();
    security_outbox.id.push_str("-security");
    let label_id = identity(&record.tenant_id, &atomic.value.target).unwrap();
    record.audit.object_ids = vec![object.id.clone(), label_id];
    record.audit.subject = "writer-a".into();
    record.audit.action = "resource.create_labeled".into();
    let outbox = record.outbox.as_mut().unwrap();
    outbox.id.push_str("-business");
    outbox.event_type = "resource.changed".into();
    outbox.aggregate_id = object.id.clone();
    record.request_digest = Some(
        resources::authenticated_resource_request_digest(
            AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
            &record.tenant_id,
            "writer-a",
            atomic.identity_generation,
            &atomic.context_digest,
            &ResourceWriteRequest {
                id: Some(object.id.clone()),
                payload: object.payload.clone(),
                attributes: object.attributes.clone(),
                expected_version: None,
            },
        )
        .unwrap(),
    );
    record.format_version = 2;
    record.operation = IntegrationOperation::CreateLabeledResource {
        object,
        application: Box::new(atomic),
        security_outbox,
    };
    *record
}

#[test]
fn atomic_create_format_pair_uses_an_owned_bounded_decoder() {
    let record = DurableRecord::Integration(Box::new(atomic_fixture()));
    let payload = serde_json::to_vec(&record).unwrap();
    let plan = crate::security_wire::preflight(&payload).unwrap();
    let required = plan.owned_bytes.unwrap();
    let parent = SharedMemoryBudget::new(required);
    let decoded =
        crate::security_wire::decode_with(&payload, |bytes| parent.reserve(bytes)).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), payload);
    assert_eq!(parent.usage().used, required);
    drop(decoded);
    assert_eq!(parent.usage().used, 0);
    let mut wrong_pair: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    wrong_pair["format_version"] = json!(1);
    assert!(crate::security_wire::preflight(&serde_json::to_vec(&wrong_pair).unwrap()).is_err());
    wrong_pair["format_version"] = json!(2);
    wrong_pair["operation"]["type"] = json!("upsert_resource");
    assert!(crate::security_wire::preflight(&serde_json::to_vec(&wrong_pair).unwrap()).is_err());
    wrong_pair["operation"]["type"] = json!("create_labeled_resource");
    wrong_pair["operation"]["application"]["proof"] = json!(vec![""; 258]);
    let wrong = serde_json::to_vec(&wrong_pair).unwrap();
    let needed = crate::security_wire::preflight(&wrong)
        .unwrap()
        .owned_bytes
        .unwrap();
    let memory = SharedMemoryBudget::new(needed);
    assert!(crate::security_wire::decode_with(&wrong, |bytes| memory.reserve(bytes)).is_err());
    assert_eq!(memory.usage().used, 0);
    for fault in 0..5 {
        let mut bad: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        match fault {
            0 => bad["operation"]["object"]["system_from"] = json!(2),
            1 => bad["operation"]["application"]["value"]["object_commit"] = json!(2),
            2 => bad["operation"]["application"]["value"]["metadata"]["owner"] = json!("attacker"),
            3 => bad["operation"]["security_outbox"]["commit_seq"] = json!(4),
            4 => bad["request_digest"] = json!("A".repeat(64)),
            _ => unreachable!(),
        }
        let bytes = serde_json::to_vec(&bad).unwrap();
        let needed = crate::security_wire::preflight(&bytes)
            .unwrap()
            .owned_bytes
            .unwrap();
        let memory = SharedMemoryBudget::new(needed);
        assert!(
            crate::security_wire::decode_with(&bytes, |size| memory.reserve(size)).is_err(),
            "fault {fault}"
        );
        assert_eq!(memory.usage().used, 0);
    }
    let mut oversized = payload;
    oversized.resize(4 * 1024 * 1024 + 1, b' ');
    assert!(crate::security_wire::preflight(&oversized).is_err());
}

#[test]
fn format_six_atomic_create_binds_raw_and_effective_resource_lists() {
    let mut record = atomic_fixture();
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        ..
    } = &mut record.operation
    else {
        unreachable!()
    };
    let ResourcePayload::Resource { types, .. } = &mut object.payload else {
        panic!("fixture must contain a Resource payload")
    };
    let original_values = vec!["z".into(), " A".into(), "z".into(), "a".into()];
    *types = vec![" A".into(), "a".into(), "z".into()];
    application.resource_list_transformation = Some(ResourceListTransformation {
        field: cognivium_hook_ir::ResourceListField::Types,
        original_values: original_values.clone(),
    });
    record.format_version = 6;
    let mut raw_payload = object.payload.clone();
    let ResourcePayload::Resource { types, .. } = &mut raw_payload else {
        unreachable!()
    };
    *types = original_values;
    record.request_digest = Some(
        resources::authenticated_resource_request_digest(
            AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
            &record.tenant_id,
            &application.request_subject,
            application.identity_generation,
            &application.context_digest,
            &ResourceWriteRequest {
                id: Some(object.id.clone()),
                payload: raw_payload,
                attributes: object.attributes.clone(),
                expected_version: None,
            },
        )
        .unwrap(),
    );
    assert!(record.supported_format_pair());
    super::super::atomic_create::validate_envelope(&record).unwrap();

    let durable = DurableRecord::Integration(Box::new(record.clone()));
    let bytes = serde_json::to_vec(&durable).unwrap();
    let required = crate::security_wire::preflight(&bytes)
        .unwrap()
        .owned_bytes
        .unwrap();
    let memory = SharedMemoryBudget::new(required);
    let decoded = crate::security_wire::decode_with(&bytes, |size| memory.reserve(size)).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    drop(decoded);
    assert_eq!(memory.usage().used, 0);

    for fault in 0..4 {
        let mut bad = record.clone();
        let IntegrationOperation::CreateLabeledResource {
            object,
            application,
            ..
        } = &mut bad.operation
        else {
            unreachable!()
        };
        match fault {
            0 => {
                let ResourcePayload::Resource { types, .. } = &mut object.payload else {
                    unreachable!()
                };
                types.push("tampered".into());
            }
            1 => application
                .resource_list_transformation
                .as_mut()
                .unwrap()
                .original_values
                .push("tampered".into()),
            2 => bad.request_digest = Some("0".repeat(64)),
            3 => bad.format_version = 2,
            _ => unreachable!(),
        }
        assert!(
            super::super::atomic_create::validate_envelope(&bad).is_err(),
            "fault {fault}"
        );
        assert!(!bad.supported_format_pair() || fault != 3);
    }

    let mut excessive: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    excessive["operation"]["application"]["resource_list_transformation"]["original_values"] = json!(
        (0..=MAX_HOOK_RESOURCE_LIST_VALUES)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
    );
    let excessive = serde_json::to_vec(&excessive).unwrap();
    let required = crate::security_wire::preflight(&excessive)
        .unwrap()
        .owned_bytes
        .unwrap();
    let memory = SharedMemoryBudget::new(required);
    assert!(crate::security_wire::decode_with(&excessive, |size| memory.reserve(size)).is_err());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn security_wire_decoder_owns_actual_parent_until_last_record_clone_and_is_canonical() {
    let (_, _, record) = recovery::fixture();
    let payload = serde_json::to_vec(&record).unwrap();
    let required = crate::security_wire::decoder_shape(payload.len()).unwrap();
    let parent = SharedMemoryBudget::new(required);
    let child = parent.child(required);
    let decoded =
        crate::security_wire::decode_with(&payload, |bytes| child.reserve(bytes)).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), payload);
    assert_eq!(parent.usage().used, required);
    let cloned = decoded.clone();
    drop(decoded);
    assert_eq!(parent.usage().used, required);
    drop(cloned);
    assert_eq!(parent.usage().used, 0);
    let escaped = String::from_utf8(payload)
        .unwrap()
        .replace("update_object_labels", "update_object_\\u006cabels");
    let plan = crate::security_wire::preflight(escaped.as_bytes()).unwrap();
    assert!(plan.owned_bytes.is_some());
    let parent = SharedMemoryBudget::new(plan.owned_bytes.unwrap());
    crate::security_wire::decode_with(escaped.as_bytes(), |bytes| parent.reserve(bytes)).unwrap();
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn policy_decoder_owns_parent_until_last_clone_and_rejects_one_byte_short() {
    let (_, prefix, _) = recovery::fixture();
    let record = &prefix[0];
    assert!(matches!(
        record,
        DurableRecord::Integration(record)
            if matches!(record.operation, IntegrationOperation::PublishObjectPolicy { .. })
    ));
    let payload = serde_json::to_vec(record).unwrap();
    let plan = crate::security_wire::preflight(&payload).unwrap();
    let required = plan.owned_bytes.unwrap();
    assert_eq!(
        crate::security_wire::record_decoder_shape(record, payload.len()).unwrap(),
        Some(required)
    );

    let parent = SharedMemoryBudget::new(required);
    let child = parent.child(required);
    let decoded =
        crate::security_wire::decode_with(&payload, |bytes| child.reserve(bytes)).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), payload);
    assert_eq!(parent.usage().used, required);
    let cloned = decoded.clone();
    drop(decoded);
    assert_eq!(parent.usage().used, required);
    drop(cloned);
    assert_eq!(parent.usage().used, 0);

    let short = SharedMemoryBudget::new(required - 1);
    assert!(crate::security_wire::decode_with(&payload, |bytes| short.reserve(bytes)).is_err());
    assert_eq!(short.usage().used, 0);
}

#[test]
fn malformed_label_collections_and_oversized_wire_fail_under_preallocated_shared_budget() {
    let (_, _, record) = recovery::fixture();
    let original = serde_json::to_value(record).unwrap();
    for fault in 0..6 {
        let mut value = original.clone();
        let app = &mut value["operation"]["application"];
        match fault {
            0 => app["proof"] = json!(vec![""; 258]),
            1 => app["proof"] = json!(["x".repeat(22_001)]),
            2 => {
                app["constraints"]["targets"] = json!(
                    (0..257)
                        .map(|i| json!({"kind":"resource","id":i.to_string()}))
                        .collect::<Vec<_>>()
                )
            }
            3 => {
                app["value"]["metadata"]["labels"] = json!(
                    (0..33)
                        .map(|i| (i.to_string(), json!("v")))
                        .collect::<serde_json::Map<_, _>>()
                )
            }
            4 => {
                app["constraints"]["sources"] =
                    json!((0..33).map(|i| i.to_string()).collect::<Vec<_>>())
            }
            5 => app["value"]["target"]["id"] = json!("x".repeat(257)),
            _ => unreachable!(),
        }
        let payload = serde_json::to_vec(&value).unwrap();
        let required = crate::security_wire::decoder_shape(payload.len()).unwrap();
        let memory = SharedMemoryBudget::new(required);
        assert!(
            crate::security_wire::decode_with(&payload, |bytes| memory.reserve(bytes)).is_err(),
            "fault {fault}"
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(memory.usage().peak, required);
        let error =
            crate::security_wire::decode_with(&payload, |_| SharedMemoryBudget::new(0).reserve(1))
                .unwrap_err();
        assert!(
            !matches!(error, Error::Corruption { .. }),
            "must admit before constructing typed collections"
        );
    }
    let duplicated = serde_json::to_string(&original).unwrap().replace(
        "\"project\":\"alpha\"",
        "\"project\":\"alpha\",\"project\":\"replacement\"",
    );
    let memory =
        SharedMemoryBudget::new(crate::security_wire::decoder_shape(duplicated.len()).unwrap());
    assert!(
        crate::security_wire::decode_with(duplicated.as_bytes(), |bytes| memory.reserve(bytes))
            .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    let mut huge = serde_json::to_vec(&original).unwrap();
    huge.resize(crate::security_wire::MAXIMUM_BYTES + 1, b' ');
    assert!(crate::security_wire::preflight(&huge).is_err());
}

#[test]
fn wal_recovery_limit_rejects_live_label_before_wal_without_changing_configured_cap() {
    let (root, prefix, label) = recovery::fixture();
    let mut config = test_config::bounded_database_fixture(root.path());
    let required = |record: &DurableRecord| {
        let encoded = wal::validate_record_size(record).unwrap();
        let decoder = crate::security_wire::record_decoder_shape(record, encoded)
            .unwrap()
            .unwrap_or(crate::security_wire::HEADER_OWNER_BYTES);
        cognivium_wal::WalRecoveryMemory::adapter_recovery_bytes(encoded, decoder).unwrap()
    };
    let label_required = required(&label);
    config.wal.recovery_memory_hard_bytes = label_required - 1;
    let db = Database::open(config.clone()).unwrap();
    let object_commit = prefix
        .iter()
        .find_map(|record| match record {
            DurableRecord::Integration(record) => match &record.operation {
                IntegrationOperation::UpsertResource { object } => Some(object.system_from),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    let error = db
        .update_object_labels(&admin(), "label", &request(1, object_commit, None, false))
        .unwrap_err();
    assert!(matches!(error, Error::Backpressure{code,..} if code=="OBJECT_LABEL_RECOVERY_LIMIT"));
    assert_eq!(db.state.read().unwrap().commit_seq, 2);
    assert!(db.is_ready());
    drop(db);
    let db = Database::open(config).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 2);
}

#[test]
fn label_preparation_cannot_cross_catalog_accounts_and_install_needs_no_new_capacity() {
    let (_, prefix, label) = recovery::fixture();
    let DurableRecord::Integration(label) = label else {
        panic!("label fixture")
    };
    let DurableRecord::Integration(policy) = &prefix[0] else {
        panic!("policy fixture")
    };
    for shared_parent in [true, false] {
        let first = SharedMemoryBudget::new(128 * 1024 * 1024);
        let second = if shared_parent {
            first.clone()
        } else {
            SharedMemoryBudget::new(128 * 1024 * 1024)
        };
        let mut source = object_policy::PolicyCatalog::with_parent(&first);
        let mut target = object_policy::PolicyCatalog::with_parent(&second);
        for catalog in [&mut source, &mut target] {
            let ready = catalog.prepare_security(policy).unwrap();
            catalog.apply_security(ready, policy).unwrap();
        }
        let before = first.usage().used;
        let prepared = source.prepare_security(&label).unwrap();
        assert!(target.apply_security(prepared, &label).is_err());
        assert_eq!(first.usage().used, before);
        let ready = source.prepare_security(&label).unwrap();
        let held = first
            .reserve(first.usage().limit - first.usage().used)
            .unwrap();
        source.apply_security(ready, &label).unwrap();
        drop(held);
        assert_eq!(
            source
                .security_state("tenant-a")
                .unwrap()
                .unwrap()
                .generation(),
            2
        );
        drop(source);
        drop(target);
        assert_eq!(first.usage().used, 0);
        assert_eq!(second.usage().used, 0);
    }
}

#[test]
fn durable_authority_iterator_keeps_label_decoder_governed_and_retention_delta_empty() {
    let (baseline, _, label) = recovery::fixture();
    let payload = serde_json::to_vec(&label).unwrap();
    let required = crate::security_wire::decoder_shape(payload.len()).unwrap();
    let (mut wal, _) = Wal::open(baseline.path()).unwrap();
    wal.append(&label).unwrap();
    drop(wal);
    let db = Database::open(test_config::bounded_database_fixture(baseline.path())).unwrap();
    let fixed = authority::AuthorityRepository::capture_authority(&db.storage, 3, 3).unwrap();
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let child = parent.child(required);
    let mut count = 0;
    let deadline = Deadline::after(Duration::from_secs(30));
    fixed
        .visit_durable_records(
            CommitSeq(2),
            CommitSeq(3),
            1,
            &child,
            deadline,
            &mut |record| {
                assert_eq!(child.usage().used, required);
                let before = authority::AuthorityRepository::capture_authority(&db.storage, 3, 2)?;
                let after = authority::AuthorityRepository::capture_authority(&db.storage, 3, 3)?;
                let delta = crate::engine::retention_projection::delta::project_delta_batch(
                    record,
                    before.as_ref(),
                    after.as_ref(),
                    256,
                    &mut authority::EvidencePointRead {
                        memory: db.resource_governor.retained_memory(),
                        maximum_payload_bytes: db
                            .resource_governor
                            .retained_memory()
                            .available_bytes(),
                        deadline: Some(deadline),
                        work: &mut cognivium_common::ResourceBudget::new(1, 1024 * 1024, deadline),
                    },
                )?;
                assert!(delta.mutations.is_empty());
                count += 1;
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, before);
    let small = parent.child(required - 1);
    assert!(
        fixed
            .visit_durable_records(
                CommitSeq(2),
                CommitSeq(3),
                1,
                &small,
                Deadline::after(Duration::from_secs(30)),
                &mut |_| panic!("unadmitted decoder callback")
            )
            .is_err()
    );
    assert_eq!(parent.usage().used, before);
}
