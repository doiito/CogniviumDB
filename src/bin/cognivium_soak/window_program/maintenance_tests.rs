use std::collections::BTreeSet;

use super::tests::{configured, configured_with_options, request};
use super::*;

fn program_at(sequence: u64, head: u64) -> WindowProgram {
    let (plan, workload) = configured_with_options("production-complete", &["--max-events", "128"]);
    let request = request(&plan, &workload, sequence, head);
    WindowProgram::build(
        ProgramKind::ProductionComplete,
        &plan,
        &workload,
        &request,
        head,
    )
    .unwrap()
}

#[test]
fn action_ledger_matches_independent_countdown_and_generation_model() {
    for (index_period, graph_period) in [(4, 4), (4, 1), (4, 3), (3, 12), (2, 6), (1, 5), (7, 29)] {
        let (plan, workload) = configured_with_options(
            "production-complete",
            &[
                "--max-events",
                "128",
                "--index-every-windows",
                &index_period.to_string(),
                "--graph-maintenance-every-windows",
                &graph_period.to_string(),
            ],
        );
        let mut index_countdown = index_period;
        let mut graph_countdown = graph_period;
        let mut ttl_countdown = 2_u32;
        let mut next_slot = 0_u8;
        let mut head = 0;
        let mut source_ready = false;
        let mut generations = [1_u64; 8];
        let mut sparse_base = 0;
        for sequence in 0..65 {
            let window_request = request(&plan, &workload, sequence, head);
            let program = WindowProgram::build(
                ProgramKind::ProductionComplete,
                &plan,
                &workload,
                &window_request,
                head,
            )
            .unwrap();
            // Fixed business/TTL acceptance counts, independent of the product
            // builder and the pure maintenance scheduler's division arithmetic.
            let mut expected_head = head + 20;
            ttl_countdown -= 1;
            if ttl_countdown == 0 {
                expected_head += 4;
                ttl_countdown = 2;
            }
            let mut expected = Vec::new();
            let mut ordinary = None;
            index_countdown -= 1;
            if index_countdown == 0 {
                ordinary = Some(next_slot);
                expected.push((LifecyclePurpose::Rotation, next_slot));
                source_ready |= next_slot == 2;
                next_slot = if next_slot == 7 { 0 } else { next_slot + 1 };
                index_countdown = index_period;
            }
            graph_countdown -= 1;
            let graph_due = graph_countdown == 0;
            if graph_due {
                graph_countdown = graph_period;
                if !source_ready {
                    expected.push((LifecyclePurpose::GraphSourceBootstrap, 2));
                    source_ready = true;
                }
                if ordinary != Some(3) {
                    expected.push((LifecyclePurpose::PeriodicGraphAnalytics, 3));
                }
            }
            let actual = program
                .maintenance_plan()
                .unwrap()
                .actions()
                .map(|action| (action.purpose(), action.slot()))
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected,
                "periods={index_period}/{graph_period}, window={}",
                sequence + 1
            );
            let mut identities = BTreeSet::new();
            let mut keys = BTreeSet::new();
            for (action, (purpose, slot)) in
                program.maintenance_plan().unwrap().actions().zip(&expected)
            {
                if *slot == 7 {
                    sparse_base = expected_head;
                }
                generations[usize::from(*slot)] += 1;
                let tags = match purpose {
                    LifecyclePurpose::Rotation => [8, 9, 10],
                    LifecyclePurpose::GraphSourceBootstrap => [11, 12, 13],
                    LifecyclePurpose::PeriodicGraphAnalytics => [14, 15, 16],
                };
                for (mutation, tag) in action.mutations(&program).unwrap().into_iter().zip(tags) {
                    expected_head += 1;
                    assert_eq!(mutation.expected_commit_seq, expected_head);
                    assert_eq!(mutation.kind.tag(), tag);
                    assert_eq!(mutation.tenant, TenantScope::System);
                    assert!(identities.insert(mutation.identity_digest));
                    assert!(keys.insert(mutation.idempotency_key.clone()));
                }
            }
            assert_eq!(program.database_head_after(), expected_head);
            assert_eq!(
                program.operations().index_operation,
                u64::from(ordinary.is_some())
            );
            assert_eq!(program.operations().graph_query, 1 + u64::from(graph_due));
            assert_eq!(program.mutations.len() as u64, expected_head - head);
            assert!(actual.len() <= 3);
            head = expected_head;
            if (index_period, graph_period) == (4, 4) {
                match sequence + 1 {
                    32 => {
                        assert_eq!(head, 752);
                        assert_eq!(sparse_base, 746);
                        assert_eq!(generations, [2, 2, 3, 9, 2, 2, 2, 2]);
                    }
                    33 => assert_eq!(head, 772),
                    64 => {
                        assert_eq!(head, 1501);
                        assert_eq!(sparse_base, 1495);
                        assert_eq!(generations, [3, 3, 4, 17, 3, 3, 3, 3]);
                    }
                    65 => assert_eq!(head, 1521),
                    _ => {}
                }
            }
        }
    }
}

#[test]
fn shared_refresh_has_one_triple_and_no_duplicate_namespace() {
    let shared = program_at(15, 300);
    let actions = shared
        .maintenance_plan()
        .unwrap()
        .actions()
        .collect::<Vec<_>>();
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].slot(), 3);
    assert_eq!(actions[0].purpose(), LifecyclePurpose::Rotation);
    assert_eq!(shared.mutations.len(), 27);
    assert!(
        shared
            .mutation(MutationKind::GraphAnalyticsBuild, 15, 0)
            .is_err()
    );
    let first = program_at(3, 200);
    assert_eq!(first.maintenance_plan().unwrap().actions().count(), 3);
    assert_eq!(first.mutations.len(), 33);
    let tags = [
        MutationKind::Knowledge,
        MutationKind::Resource,
        MutationKind::Provenance,
        MutationKind::ExecutionReceipt,
        MutationKind::MemoryDurable,
        MutationKind::MemoryExpiring,
        MutationKind::MemoryExpiryBatch,
        MutationKind::IndexBuild,
        MutationKind::IndexActivate,
        MutationKind::IndexReclaim,
        MutationKind::GraphSourceBuild,
        MutationKind::GraphSourceActivate,
        MutationKind::GraphSourceReclaim,
        MutationKind::GraphAnalyticsBuild,
        MutationKind::GraphAnalyticsActivate,
        MutationKind::GraphAnalyticsReclaim,
    ];
    let tag_set = tags
        .map(MutationKind::tag)
        .into_iter()
        .collect::<BTreeSet<_>>();
    assert_eq!(tag_set, (1..=16).collect());
    let names = tags
        .map(MutationKind::name)
        .into_iter()
        .collect::<BTreeSet<_>>();
    assert_eq!(names.len(), 16);
}

#[test]
fn malformed_suffix_and_foreign_actions_are_rejected() {
    let original = program_at(3, 200);
    let action = *original
        .maintenance_plan()
        .unwrap()
        .actions()
        .next()
        .unwrap();
    for corruption in 0..6 {
        let mut program = original.clone();
        let start = program.mutations.len() - 9;
        match corruption {
            0 => program.mutations[start].expected_commit_seq += 1,
            1 => program.mutations[start].kind = MutationKind::GraphSourceBuild,
            2 => program.mutations[start].source_sequence += 1,
            3 => program.mutations[start].tenant = TenantScope::Business(0),
            4 => program.mutations[start].ordinal = 1,
            5 => {
                program.mutations.pop();
            }
            _ => unreachable!(),
        }
        assert!(action.mutations(&program).is_err());
    }
    assert!(action.mutations(&program_at(15, 300)).is_err());
}

#[test]
fn extra_lifecycles_are_admitted_before_mutation_allocation_and_head_overflow() {
    let (_, mut workload) = configured("production-complete");
    workload.ingests_per_window = (MAX_WINDOW_MUTATIONS / 4 - 4) as u32;
    workload.graph_maintenance_every_windows = 32;
    let ordinary = WindowMaintenance::build(&workload, 3).unwrap();
    assert_eq!(
        builder::mutation_capacity(
            ProgramKind::ProductionComplete,
            &workload,
            3,
            Some(&ordinary)
        )
        .unwrap(),
        MAX_WINDOW_MUTATIONS - 5
    );
    workload.graph_maintenance_every_windows = 4;
    let all = WindowMaintenance::build(&workload, 3).unwrap();
    assert!(
        builder::mutation_capacity(ProgramKind::ProductionComplete, &workload, 3, Some(&all))
            .is_err()
    );
    assert!(WindowMaintenance::build(&workload, u64::MAX).is_err());

    let (plan, workload) = configured("production-complete");
    let window_request = request(&plan, &workload, 3, u64::MAX - 5);
    assert!(
        WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &window_request,
            u64::MAX - 5
        )
        .is_err()
    );
    let (plan, workload) = configured("core-durable");
    let window_request = request(&plan, &workload, 0, 0);
    let core = WindowProgram::build(
        ProgramKind::CoreDurable,
        &plan,
        &workload,
        &window_request,
        0,
    )
    .unwrap();
    assert!(core.maintenance_plan().is_err());
    assert_eq!(core.mutations.len(), 2);
    assert_eq!(core.mutations[0].kind.tag(), 1);
}
