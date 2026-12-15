use super::*;
use cognivium_policy_floor::SecurityStateFloor;

struct History {
    bytes: BTreeMap<u64, Vec<u8>>,
    states: Vec<SecurityChainState>,
    policies: Vec<(u64, [u8; 32])>,
}
impl History {
    fn new(steps: usize, fork: bool, legacy: bool) -> Self {
        let mut history = Self {
            bytes: BTreeMap::new(),
            states: vec![],
            policies: vec![],
        };
        for i in 0..=steps {
            let generation = i as u64 + 5; // Policy and security counters differ.
            let seq = i as u64 * 3 + 1;
            let mut record = super::super::tests::record(
                "tenant-a",
                generation,
                (i != 0).then_some(generation - 1),
                seq,
            );
            if fork && i == 0 {
                record.idempotency_key = "different-first-request".into();
            }
            let previous = history.states.last().copied();
            if i != 0 && !legacy {
                let IntegrationOperation::PublishObjectPolicy { publication } = record.operation
                else {
                    panic!()
                };
                let p = previous.unwrap();
                record.operation = IntegrationOperation::PublishLinkedObjectPolicy {
                    publication: Box::new(LinkedObjectPolicyPublication {
                        decode_owner: None,
                        policy: *publication,
                        predecessor: ObjectSecurityPredecessor {
                            generation: p.generation,
                            digest: p.digest,
                            labels_root: p.labels_root,
                            commit_seq: p.commit_seq,
                        },
                    }),
                };
            }
            let digest = point_policy_digest(record.operation.policy_publication().unwrap());
            let raw = serde_json::to_vec(&record).unwrap();
            let state = advance_security_chain(
                previous,
                "tenant-a",
                SecurityChainStep {
                    commit_seq: seq,
                    policy_digest: digest,
                    labels_root: cognivium_authenticated_map::empty_root(),
                    record_fingerprint: *blake3::hash(&raw).as_bytes(),
                },
            )
            .unwrap();
            history.states.push(state);
            history.policies.push((generation, digest));
            history.bytes.insert(seq, raw);
        }
        history
    }
    fn floor(&self, index: usize) -> PolicyFloor {
        PolicyFloor {
            catalog_generation: 1,
            catalog_digest: [1; 32],
            policy_generation: self.policies[index].0,
            policy_digest: self.policies[index].1,
            security: Some(SecurityStateFloor {
                generation: self.states[index].generation,
                digest: self.states[index].digest,
            }),
            invalidation_epoch: 0,
            valid_until: Instant::now() + Duration::from_secs(1),
        }
    }
    fn target(&self) -> SecurityChainState {
        *self.states.last().unwrap()
    }
    fn target_policy(&self) -> (u64, [u8; 32]) {
        *self.policies.last().unwrap()
    }
    fn proof(
        &self,
        floor: &PolicyFloor,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<VerifiedSecuritySuccession> {
        read_proof(
            &mut |seq, _, _, visitor| visitor(&self.bytes[&seq.0]),
            "tenant-a",
            self.target(),
            floor,
            self.target_policy(),
            memory,
            work,
        )
    }
}
fn point_policy_digest(p: &ObjectPolicyPublication) -> [u8; 32] {
    *blake3::Hash::from_hex(&p.digest.value).unwrap().as_bytes()
}

fn synthetic_neutral_history(steps: usize) -> History {
    // These bytes exercise canonical point decoding and chain traversal. Real
    // first-create admission is covered by the database-backed atomic test.
    let mut history = History::new(0, false, false);
    let policy = history.policies[0];
    let template = crate::engine::object_labels::tests::wire::atomic_fixture();
    for index in 0..steps {
        let seq = index as u64 + 2;
        let previous = *history.states.last().unwrap();
        let mut record = template.clone();
        record.idempotency_key = format!("neutral-history-{index}");
        record.commit_seq = seq;
        record.audit.commit_seq = seq;
        record.outbox.as_mut().unwrap().commit_seq = seq;
        let IntegrationOperation::CreateLabeledResource {
            object,
            application,
            security_outbox,
        } = &mut record.operation
        else {
            panic!("atomic fixture")
        };
        object.system_from = seq;
        application.value.object_commit = seq;
        application.value.commit_seq = seq;
        application.predecessor = ObjectSecurityPredecessor {
            generation: previous.generation,
            digest: previous.digest,
            labels_root: previous.labels_root,
            commit_seq: previous.commit_seq,
        };
        application.policy_generation = policy.0;
        application.policy_digest = policy.1;
        security_outbox.commit_seq = seq;
        let bytes = serde_json::to_vec(&record).unwrap();
        let labels_root = *blake3::hash(format!("neutral-root-{index}").as_bytes()).as_bytes();
        let state = advance_security_chain(
            Some(previous),
            "tenant-a",
            SecurityChainStep {
                commit_seq: seq,
                policy_digest: policy.1,
                labels_root,
                record_fingerprint: *blake3::hash(&bytes).as_bytes(),
            },
        )
        .unwrap();
        history.states.push(state);
        history.policies.push(policy);
        history.bytes.insert(seq, bytes);
    }
    history
}

#[test]
fn canonical_neutral_point_walk_crosses_256_and_513_without_retaining_a_step_array() {
    for steps in [256, 513] {
        let history = synthetic_neutral_history(steps);
        let memory = memory();
        let mut work = work();
        let base = neutral::walk_neutral_history(
            &mut HistoryReaders {
                records: &mut |seq, _, _, visitor| visitor(&history.bytes[&seq.0]),
                links: None,
            },
            "tenant-a",
            history.target(),
            &history.floor(0),
            history.target_policy(),
            &memory,
            &mut work,
        )
        .unwrap();
        assert_eq!(base, history.states[0]);
        assert_eq!(work.remaining_candidates(), 4096 - steps - 1);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn canonical_policy_successors_do_not_count_as_neutral_history() {
    let history = History::new(2, false, false);
    let memory = memory();
    let base = history.floor(0);
    let result = neutral::walk_neutral_history(
        &mut HistoryReaders {
            records: &mut |seq, _, _, visitor| visitor(&history.bytes[&seq.0]),
            links: None,
        },
        "tenant-a",
        history.target(),
        &base,
        history.target_policy(),
        &memory,
        &mut work(),
    );
    assert!(
        result.is_err(),
        "a valid policy chain is not a neutral chain"
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn legacy_index_is_only_a_hint_and_every_actual_predecessor_record_remains_authenticated() {
    let history = History::new(3, false, true);
    let memory = memory();
    for base_index in [0, 1] {
        let proof = read_proof_indexed(
            &mut HistoryReaders {
                records: &mut |seq, _, _, visitor| visitor(&history.bytes[&seq.0]),
                links: Some(&mut |tenant, generation, _| {
                    let i = generation as usize - 1;
                    Ok(Some(authority::SecurityHistoryLink::new(
                        tenant,
                        Some(history.states[i - 1]),
                        history.states[i],
                        history.policies[i].1,
                        *blake3::hash(&history.bytes[&history.states[i].commit_seq]).as_bytes(),
                    )?))
                }),
            },
            "tenant-a",
            history.target(),
            &history.floor(base_index),
            history.target_policy(),
            &memory,
            &mut work(),
        )
        .unwrap();
        assert_eq!(proof.steps().len(), 3 - base_index);
    }
    for mode in 0..5 {
        let result = read_proof_indexed(
            &mut HistoryReaders {
                records: &mut |seq, _, _, visitor| visitor(&history.bytes[&seq.0]),
                links: Some(&mut |tenant, generation, _| {
                    if mode == 0 {
                        return Ok(None);
                    }
                    let i = generation as usize - 1;
                    let mut link = authority::SecurityHistoryLink::new(
                        tenant,
                        Some(history.states[i - 1]),
                        history.states[i],
                        history.policies[i].1,
                        *blake3::hash(&history.bytes[&history.states[i].commit_seq]).as_bytes(),
                    )?;
                    match mode {
                        1 => link.previous.as_mut().unwrap().commit_seq = 1,
                        2 => link.record_fingerprint[0] ^= 1,
                        3 => link.policy_digest[0] ^= 1,
                        _ => link.current.digest[0] ^= 1,
                    }
                    Ok(Some(link))
                }),
            },
            "tenant-a",
            history.target(),
            &history.floor(0),
            history.target_policy(),
            &memory,
            &mut work(),
        );
        assert!(result.is_err(), "mode {mode}");
        assert_eq!(memory.usage().used, 0);
    }
}
fn work() -> ResourceBudget {
    ResourceBudget::new(
        4096,
        32 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    )
}
fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(16 * 1024 * 1024)
}

#[test]
fn fixed_snapshot_points_skip_business_commits_and_preserve_cumulative_accounts() {
    let history = History::new(3, false, false);
    let memory = memory();
    let mut work = work();
    let original = work.deadline();
    let mut points = vec![];
    let proof = read_proof(
        &mut |seq, maximum, deadline, visitor| {
            assert_eq!(maximum, MAXIMUM_DURABLE_POINT_BYTES);
            assert!(deadline.expires_within(original, Duration::ZERO));
            assert!(original.expires_within(deadline, Duration::ZERO));
            points.push(seq.0);
            visitor(&history.bytes[&seq.0])
        },
        "tenant-a",
        history.target(),
        &history.floor(0),
        history.target_policy(),
        &memory,
        &mut work,
    )
    .unwrap();
    assert_eq!(points, [10, 7, 4, 1]);
    assert_eq!(
        proof
            .steps()
            .iter()
            .map(|s| s.commit_seq)
            .collect::<Vec<_>>(),
        [4, 7, 10]
    );
    assert_eq!(proof.base(), Some(history.states[0]));
    assert!(proof.matches_tenant("tenant-a"));
    assert!(proof.shares_memory_account(&memory));
    assert_eq!(memory.usage().used, SUCCESSION_OWNER_BYTES);
    assert_eq!(work.remaining_candidates(), 4096 - 7);
    let input: u64 = history.bytes.values().map(|v| v.len() as u64).sum();
    assert_eq!(
        work.remaining_io_bytes(),
        32 * 1024 * 1024 - input - 3 * 104
    );
    drop(proof);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn base_policy_metadata_fingerprints_missing_duplicate_and_foreign_points_fail_closed() {
    let history = History::new(2, false, false);
    let memory = memory();
    for field in 0..3 {
        let mut floor = history.floor(0);
        match field {
            0 => floor.policy_generation += 1,
            1 => floor.policy_digest[0] ^= 1,
            _ => floor.security.as_mut().unwrap().digest[0] ^= 1,
        }
        assert!(history.proof(&floor, &memory, &mut work()).is_err());
        assert_eq!(memory.usage().used, 0);
    }
    for mode in 0..7 {
        let result = read_proof(
            &mut |seq, _, _, visitor| {
                let mut bytes = history.bytes[&seq.0].clone();
                match mode {
                    0 => return Ok(()),
                    1 => {
                        visitor(&bytes)?;
                        return visitor(&bytes);
                    }
                    2 => bytes.push(b' '), // Equivalent JSON cannot substitute canonical bytes.
                    3 => bytes = bytes.iter().copied().filter(|b| *b != b'{').collect(),
                    4 => {
                        bytes = serde_json::to_vec(&super::super::tests::record(
                            "tenant-b", 5, None, seq.0,
                        ))
                        .unwrap()
                    }
                    5 => {
                        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                        value["operation"]["publication"]["predecessor"]["commit_seq"] =
                            serde_json::json!(2);
                        bytes = serde_json::to_vec(&value).unwrap();
                    }
                    _ => return Err(Error::NotFound),
                }
                visitor(&bytes)
            },
            "tenant-a",
            history.target(),
            &history.floor(0),
            history.target_policy(),
            &memory,
            &mut work(),
        );
        assert!(result.is_err(), "mode {mode}");
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn higher_generation_fork_exact_256_and_legacy_boundary_are_explicit() {
    let short = History::new(2, false, false);
    let fork = History::new(3, true, false);
    let memory = memory();
    assert!(fork.proof(&short.floor(0), &memory, &mut work()).is_err());
    let long = History::new(256, false, false);
    assert_eq!(
        long.proof(&long.floor(0), &memory, &mut work())
            .unwrap()
            .steps()
            .len(),
        256
    );
    let too_long = History::new(257, false, false);
    let mut calls = 0;
    assert!(
        matches!(read_proof(&mut |_, _, _, _| { calls += 1; Ok(()) }, "tenant-a",
        too_long.target(), &too_long.floor(0), too_long.target_policy(), &memory, &mut work()),
        Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED")
    );
    assert_eq!(calls, 0);
    let legacy = History::new(1, false, true);
    assert!(
        matches!(legacy.proof(&legacy.floor(0), &memory, &mut work()),
        Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED")
    );
    let first = History::new(0, false, false);
    assert!(
        first
            .proof(&first.floor(0), &memory, &mut work())
            .unwrap()
            .steps()
            .is_empty()
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn preadmission_and_decoder_failure_return_all_parent_ownership_without_io_overrun() {
    let history = History::new(1, false, false);
    for (memory_limit, candidates, io, timeout) in [
        (0, 4096, 32 * 1024 * 1024, 30),
        (16 * 1024 * 1024, 0, 32 * 1024 * 1024, 30),
        (
            16 * 1024 * 1024,
            4096,
            MAXIMUM_DURABLE_POINT_BYTES as u64 - 1,
            30,
        ),
        (16 * 1024 * 1024, 4096, 32 * 1024 * 1024, 0),
    ] {
        let memory = SharedMemoryBudget::new(memory_limit);
        let mut work = ResourceBudget::new(
            candidates,
            io,
            Deadline::after(Duration::from_secs(timeout)),
        );
        let mut calls = 0;
        assert!(
            read_proof(
                &mut |_, _, _, _| {
                    calls += 1;
                    Ok(())
                },
                "tenant-a",
                history.target(),
                &history.floor(0),
                history.target_policy(),
                &memory,
                &mut work
            )
            .is_err()
        );
        assert_eq!(calls, 0);
        assert_eq!(memory.usage().used, 0);
    }
    let limited_memory =
        SharedMemoryBudget::new(SUCCESSION_OWNER_BYTES + crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        history
            .proof(&history.floor(0), &limited_memory, &mut work())
            .is_err()
    );
    assert_eq!(limited_memory.usage().used, 0);
    let memory = memory();
    let mut budget = ResourceBudget::new(
        4096,
        32 * 1024 * 1024,
        Deadline::after(Duration::from_millis(10)),
    );
    assert!(matches!(
        read_proof(
            &mut |seq, _, _, visitor| {
                std::thread::sleep(Duration::from_millis(30));
                visitor(&history.bytes[&seq.0])
            },
            "tenant-a",
            history.target(),
            &history.floor(0),
            history.target_policy(),
            &memory,
            &mut budget
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn concrete_legacy_history_decoder_keeps_owner_through_visitor_and_rejects_nonsecurity() {
    let history = History::new(0, false, false);
    let raw = &history.bytes[&1];
    let memory = memory();
    let mut visited = false;
    crate::security_wire::visit_security_history(
        raw,
        memory
            .reserve(crate::security_wire::HEADER_OWNER_BYTES)
            .unwrap(),
        |record| {
            visited = true;
            assert_eq!(record.commit_seq, 1);
            assert!(memory.usage().used >= raw.len() * 16 + 64 * 1024);
            Ok(())
        },
    )
    .unwrap();
    assert!(visited);
    assert_eq!(memory.usage().used, 0);
    let held = crate::security_wire::visit_security_history(
        raw,
        memory
            .reserve(crate::security_wire::HEADER_OWNER_BYTES)
            .unwrap(),
        |record| Ok(record.clone()),
    )
    .unwrap();
    assert_eq!(serde_json::to_vec(&held).unwrap(), *raw);
    assert!(memory.usage().used >= raw.len() * 16 + 64 * 1024);
    drop(held);
    assert_eq!(memory.usage().used, 0);
    let mut value: serde_json::Value = serde_json::from_slice(raw).unwrap();
    value["operation"]["type"] = serde_json::json!("upsert_resource");
    let raw = serde_json::to_vec(&value).unwrap();
    assert!(
        crate::security_wire::visit_security_history(
            &raw,
            memory
                .reserve(crate::security_wire::HEADER_OWNER_BYTES)
                .unwrap(),
            |_| -> Result<()> { panic!("nonsecurity visitor") }
        )
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
}
