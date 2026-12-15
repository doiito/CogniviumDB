use super::*;
use cognivium_common::Deadline;
use std::time::Duration;
fn step(seq: u64) -> SecurityChainStep {
    SecurityChainStep {
        commit_seq: seq,
        policy_digest: [1; 32],
        labels_root: [2; 32],
        record_fingerprint: [3; 32],
    }
}
fn work() -> ResourceBudget {
    ResourceBudget::new(
        256,
        256 * ENCODED_STEP_BYTES,
        Deadline::after(Duration::from_secs(30)),
    )
}
fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(SUCCESSION_OWNER_BYTES)
}

#[test]
fn independent_v1_golden_and_every_chain_field_are_bound() {
    let mut empty = b"cognivium.object-security.empty.v1\0".to_vec();
    empty.extend_from_slice(&8_u64.to_le_bytes());
    empty.extend_from_slice(b"tenant-a");
    let mut raw = b"cognivium.object-security.chain.v1\0".to_vec();
    raw.extend_from_slice(&8_u64.to_le_bytes());
    raw.extend_from_slice(b"tenant-a");
    raw.extend_from_slice(blake3::hash(&empty).as_bytes());
    raw.extend_from_slice(&1_u64.to_le_bytes());
    raw.extend_from_slice(&3_u64.to_le_bytes());
    raw.extend_from_slice(&[1; 32]);
    raw.extend_from_slice(&[2; 32]);
    raw.extend_from_slice(&[3; 32]);
    let head = advance_security_chain(None, "tenant-a", step(3)).unwrap();
    assert_eq!(head.digest, *blake3::hash(&raw).as_bytes());
    for field in 0..4 {
        let mut changed = step(3);
        match field {
            0 => changed.commit_seq = 4,
            1 => changed.policy_digest[0] ^= 1,
            2 => changed.labels_root[0] ^= 1,
            3 => changed.record_fingerprint[0] ^= 1,
            _ => unreachable!(),
        }
        assert_ne!(
            advance_security_chain(None, "tenant-a", changed).unwrap(),
            head
        );
    }
    assert_ne!(
        advance_security_chain(None, "tenant-b", step(3)).unwrap(),
        head
    );
    let mut bad = head;
    bad.generation = u64::MAX;
    assert_eq!(
        advance_security_chain(Some(bad), "tenant-a", step(4)),
        Err(SuccessionError::GenerationExhausted)
    );
    for seq in [0, 1, 3] {
        assert_eq!(
            advance_security_chain(Some(head), "tenant-a", step(seq)),
            Err(SuccessionError::InvalidStep)
        );
    }
    for field in 0..3 {
        let mut bad = step(4);
        match field {
            0 => bad.policy_digest = [0; 32],
            1 => bad.labels_root = [0; 32],
            2 => bad.record_fingerprint = [0; 32],
            _ => unreachable!(),
        }
        assert_eq!(
            advance_security_chain(Some(head), "tenant-a", bad),
            Err(SuccessionError::InvalidStep)
        );
    }
    for field in 0..4 {
        let mut bad = head;
        match field {
            0 => bad.generation = 0,
            1 => bad.digest = [0; 32],
            2 => bad.labels_root = [0; 32],
            3 => bad.commit_seq = 0,
            _ => unreachable!(),
        }
        assert_eq!(
            advance_security_chain(Some(bad), "tenant-a", step(4)),
            Err(SuccessionError::InvalidStep)
        );
    }
    for tenant in ["", " tenant-a", "tenant\na"] {
        assert_eq!(
            advance_security_chain(None, tenant, step(1)),
            Err(SuccessionError::InvalidIdentity)
        );
    }
}

#[test]
fn equal_or_higher_generation_fork_is_not_forward_ancestry() {
    let base = advance_security_chain(None, "tenant-a", step(1)).unwrap();
    let steps: Vec<_> = (2..=65).map(step).collect();
    let genuine = steps.iter().fold(base, |state, step| {
        advance_security_chain(Some(state), "tenant-a", *step).unwrap()
    });
    let parent = memory();
    let proof = verify_security_succession(
        "tenant-a",
        Some(base),
        genuine,
        &steps,
        &parent,
        &mut work(),
    )
    .unwrap();
    assert_eq!(proof.base(), Some(base));
    assert_eq!(proof.target(), genuine);
    assert_eq!(proof.steps(), steps);
    assert!(proof.matches_tenant("tenant-a"));
    assert!(!proof.matches_tenant("tenant-b"));
    assert!(proof.shares_memory_account(&parent));
    assert!(!proof.shares_memory_account(&memory()));
    drop(proof);
    for extra in [0, 1] {
        let mut fork = steps.clone();
        fork[0].record_fingerprint[0] ^= 1;
        if extra != 0 {
            fork.push(step(66));
        }
        let forged = fork.iter().fold(base, |state, step| {
            advance_security_chain(Some(state), "tenant-a", *step).unwrap()
        });
        assert!(forged.generation >= genuine.generation);
        // A fork's larger counter is insufficient: exact target digest matters.
        assert!(
            verify_security_succession(
                "tenant-a",
                Some(base),
                genuine,
                &fork,
                &parent,
                &mut work()
            )
            .is_err()
        );
        // Even more fork history cannot descend from the genuine independent head.
        let next = advance_security_chain(Some(forged), "tenant-a", step(67)).unwrap();
        assert!(
            verify_security_succession(
                "tenant-a",
                Some(genuine),
                next,
                &[step(67)],
                &parent,
                &mut work()
            )
            .is_err()
        );
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn admission_work_io_deadline_and_step_cap_fail_before_owned_copy() {
    let target = advance_security_chain(None, "tenant-a", step(1)).unwrap();
    for (cpu, io, deadline, error) in [
        (
            0,
            ENCODED_STEP_BYTES,
            Deadline::after(Duration::from_secs(30)),
            SuccessionError::WorkBudgetExceeded,
        ),
        (
            1,
            ENCODED_STEP_BYTES - 1,
            Deadline::after(Duration::from_secs(30)),
            SuccessionError::WorkBudgetExceeded,
        ),
        (
            1,
            ENCODED_STEP_BYTES,
            Deadline::after(Duration::ZERO),
            SuccessionError::DeadlineExceeded,
        ),
    ] {
        let parent = memory();
        let mut work = ResourceBudget::new(cpu, io, deadline);
        assert_eq!(
            verify_security_succession("tenant-a", None, target, &[step(1)], &parent, &mut work)
                .unwrap_err(),
            error
        );
        assert_eq!(parent.usage().peak, 0);
        assert_eq!(work.remaining_candidates(), cpu);
        assert_eq!(work.remaining_io_bytes(), io);
    }
    let parent = SharedMemoryBudget::new(SUCCESSION_OWNER_BYTES - 1);
    assert_eq!(
        verify_security_succession("tenant-a", None, target, &[step(1)], &parent, &mut work())
            .unwrap_err(),
        SuccessionError::MemoryBudgetExceeded
    );
    assert_eq!(parent.usage().used, 0);
    let parent = memory();
    let oversized = vec![step(1); 257];
    assert_eq!(
        verify_security_succession("tenant-a", None, target, &oversized, &parent, &mut work())
            .unwrap_err(),
        SuccessionError::InvalidProof
    );
    assert_eq!(parent.usage().peak, 0);
}

#[test]
fn actual_parent_pressure_and_receipt_drop_preserve_account_lineage() {
    let parent = memory();
    let child = parent.child(SUCCESSION_OWNER_BYTES);
    let held = parent.reserve(1).unwrap();
    let target = advance_security_chain(None, "tenant-a", step(1)).unwrap();
    assert_eq!(
        verify_security_succession("tenant-a", None, target, &[step(1)], &child, &mut work())
            .unwrap_err(),
        SuccessionError::MemoryBudgetExceeded
    );
    assert_eq!(parent.usage().used, 1);
    drop(held);
    let proof =
        verify_security_succession("tenant-a", None, target, &[step(1)], &child, &mut work())
            .unwrap();
    assert_eq!(parent.usage().used, SUCCESSION_OWNER_BYTES);
    drop(proof);
    assert_eq!(parent.usage().used, 0);
    let proof =
        verify_security_succession("tenant-a", Some(target), target, &[], &child, &mut work())
            .unwrap();
    assert!(proof.steps().is_empty());
    drop(proof);
    assert_eq!(parent.usage().used, 0);
    assert!(
        verify_security_succession("tenant-a", None, target, &[], &child, &mut work()).is_err()
    );
    assert_eq!(parent.usage().used, 0);
}
