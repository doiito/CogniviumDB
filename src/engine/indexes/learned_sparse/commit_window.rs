use super::super::claim_vector_presence_at;
use super::tests::claim;
use super::*;

fn vector(id: &str, tenant: &str, from: u64) -> Claim {
    let mut row = claim(id, tenant, ClaimStatus::Verified, from);
    row.embedding = vec![0.1, 0.5];
    row
}

fn add(state: &mut State, row: Claim) {
    state.commit_seq = state.commit_seq.max(row.system_from);
    state.knowledge.install_claim(row).unwrap();
}

#[test]
fn prior_vector_is_scoped_to_tenant_valid_interval_status_and_payload() {
    let mut state = State::default();
    let a = vector("shared", "a", 2);
    let b = vector("shared", "b", 4);
    add(&mut state, a.clone());
    assert!(!claim_vector_presence_at(&state, &b, 3).unwrap());
    assert!(!claim_vector_presence_at(&state, &a, 1).unwrap());
    assert!(claim_vector_presence_at(&state, &a, 2).unwrap());
    state.knowledge.claim_versions[0].system_to = Some(4);
    let mut newer = vector("shared", "a", 5);
    newer.status = ClaimStatus::Contested;
    add(&mut state, newer.clone());
    assert!(!claim_vector_presence_at(&state, &a, 4).unwrap());
    assert!(claim_vector_presence_at(&state, &a, 5).unwrap());
    state.knowledge.claim_versions[1].status = ClaimStatus::Proposed;
    assert!(!claim_vector_presence_at(&state, &a, 5).unwrap());
    state.knowledge.claim_versions[1].status = ClaimStatus::Verified;
    state.knowledge.claim_versions[1].embedding.clear();
    assert!(!claim_vector_presence_at(&state, &a, 5).unwrap());
    state.knowledge.claim_versions[1].tenant_id = "wrong".into();
    assert!(matches!(
        claim_vector_presence_at(&state, &a, 5),
        Err(Error::Corruption { .. })
    ));
}

fn compare(state: &State, from: u64) {
    let view = &state.knowledge;
    let select = |row: &Claim| {
        (row.system_from >= from).then_some((
            row.tenant_id.clone(),
            row.id.clone(),
            row.system_from,
        ))
    };
    let mut expected = view.claims.values().filter_map(select).collect::<Vec<_>>();
    let mut actual = view
        .claim_head_candidates_from(from)
        .filter_map(select)
        .collect::<Vec<_>>();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    assert_eq!(
        view.claim_history_from(from)
            .iter()
            .filter_map(select)
            .collect::<Vec<_>>(),
        view.claim_versions
            .iter()
            .filter_map(select)
            .collect::<Vec<_>>()
    );
}

#[test]
fn version_tail_preserves_every_sparse_change_and_only_the_latest_heads() {
    let mut state = State::default();
    for i in 0..128 {
        add(&mut state, vector(&format!("old-{i}"), "a", 1));
    }
    for seq in [2, 3, 7] {
        let at = state
            .knowledge
            .open_claim_ordinal("a", "old-1", state.knowledge.claims["old-1"].system_from)
            .unwrap();
        state.knowledge.claim_versions[at].system_to = Some(seq);
        add(&mut state, vector("old-1", "a", seq));
        add(&mut state, vector(&format!("new-{seq}"), "b", seq));
    }
    assert_eq!(state.knowledge.claim_history_from(2).len(), 6);
    assert_eq!(state.knowledge.claim_head_candidates_from(2).count(), 4);
    for from in [0, 1, 2, 3, 4, 7, 8, u64::MAX] {
        compare(&state, from);
    }
    add(&mut state, vector("earlier", "b", 4));
    add(&mut state, vector("latest", "a", u64::MAX));
    assert_eq!(state.knowledge.claim_history_from(7).len(), 136);
    for from in [0, 1, 2, 3, 4, 7, 8, u64::MAX] {
        compare(&state, from);
    }
}

#[test]
fn history_without_a_paired_head_keeps_the_scan_path() {
    let mut state = State::default();
    state
        .knowledge
        .claims
        .insert("current".into(), vector("current", "a", 6));
    state
        .knowledge
        .append_claim_version(vector("history", "a", 6))
        .unwrap();
    add(&mut state, vector("both", "b", 7));
    compare(&state, 6);
    compare(&state, 7);
}

#[test]
#[ignore = "manual index synchronization and lease initialization cost"]
fn index_window_cost() {
    use std::{hint::black_box, time::Instant};
    let mut state = State::default();
    for i in 0..16384 {
        add(&mut state, vector(&format!("record-{i}"), "a", 1 + i / 64));
    }
    let mut timings = [Vec::new(), Vec::new()];
    for r in 0..13 {
        for variant in [r % 2, 1 - r % 2] {
            let mut output = Vec::new();
            let start = Instant::now();
            let mut visit = |row: &Claim| {
                let hit = if variant == 0 {
                    state.knowledge.claim_versions.iter().rev().any(|v| {
                        v.id == row.id
                            && v.tenant_id == row.tenant_id
                            && v.system_from <= 255
                            && v.system_to.is_none_or(|t| 255 < t)
                            && matches!(v.status, ClaimStatus::Verified | ClaimStatus::Contested)
                            && !v.embedding.is_empty()
                    })
                } else {
                    claim_vector_presence_at(&state, row, 255).unwrap()
                };
                output.push(black_box(row.id.len() + usize::from(hit)));
            };
            if variant == 0 {
                state
                    .knowledge
                    .claims
                    .values()
                    .filter(|r| r.system_from == 256)
                    .for_each(&mut visit);
            } else {
                state
                    .knowledge
                    .claim_head_candidates_from(256)
                    .filter(|r| r.system_from == 256)
                    .for_each(&mut visit);
            }
            let elapsed = start.elapsed().as_nanos();
            assert_eq!(output, vec!["record-16383".len(); 64]);
            if r != 0 {
                timings[variant].push(elapsed);
            }
        }
    }
    eprintln!(
        "index_window rows=16384 last=64 scan_ns={:?} indexed_ns={:?}",
        timings[0], timings[1]
    );
}
