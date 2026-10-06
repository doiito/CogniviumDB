use clap::Parser;
use cognivium_soak_certification::WindowRequest;

use super::*;
use crate::cli::{Cli, Command};
use crate::profile;

pub(super) fn configured(profile_name: &str) -> (SoakPlan, WorkloadPlan) {
    configured_with_options(profile_name, &[])
}

pub(super) fn configured_with_options(
    profile_name: &str,
    options: &[&str],
) -> (SoakPlan, WorkloadPlan) {
    let mut arguments = vec![
        "cognivium-soak",
        "init",
        "--control-root",
        "/control",
        "--database-root",
        "/database",
        "--backup-root",
        "/backup",
        "--restore-root",
        "/restore",
        "--revision",
        "0123456789012345678901234567890123456789",
        "--profile",
        profile_name,
    ];
    arguments.extend_from_slice(options);
    let cli = Cli::try_parse_from(arguments).unwrap();
    let Command::Init(args) = cli.command else {
        panic!("expected init command");
    };
    let workload = profile::build_workload(&args).unwrap();
    let plan = profile::build_plan(&args, &workload, [7; 32], [9; 16]).unwrap();
    (plan, workload)
}

pub(super) fn request(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    sequence: u64,
    head: u64,
) -> WindowRequest {
    WindowRequest::new(
        plan,
        workload,
        sequence,
        1,
        if sequence == 0 { [0; 32] } else { [3; 32] },
        (sequence != 0).then_some(head),
        (sequence != 0).then_some([4; 32]),
        1_800_000_000_000,
    )
    .unwrap()
}

#[test]
fn core_program_preserves_existing_exact_head_contract() {
    let (plan, workload) = configured("core-durable");
    let request = request(&plan, &workload, 0, 0);
    let program =
        WindowProgram::build(ProgramKind::CoreDurable, &plan, &workload, &request, 0).unwrap();
    assert_eq!(program.database_head_after(), 2);
    assert_eq!(program.mutations.len(), 2);
    assert_eq!(
        program.knowledge_mutation(1).unwrap().expected_commit_seq,
        2
    );
    assert!(program.contains_open_head(0));
    assert!(program.contains_open_head(2));
    assert!(!program.contains_open_head(3));
}

#[test]
fn production_program_accounts_for_ttl_backlog_and_index_lifecycle() {
    let (plan, workload) = configured("production-complete");
    let second = request(&plan, &workload, 1, 100);
    let ttl = WindowProgram::build(
        ProgramKind::ProductionComplete,
        &plan,
        &workload,
        &second,
        100,
    )
    .unwrap();
    assert_eq!(ttl.mutations.len(), 24);
    assert_eq!(ttl.database_head_after(), 124);
    assert_eq!(
        ttl.mutations
            .iter()
            .filter(|item| item.kind == MutationKind::MemoryExpiryBatch)
            .count(),
        4
    );
    assert!(
        ttl.mutations
            .iter()
            .filter(|item| { item.kind == MutationKind::MemoryExpiryBatch })
            .all(|item| item.source_sequence == 1)
    );

    let fourth = request(&plan, &workload, 3, 200);
    let indexed = WindowProgram::build(
        ProgramKind::ProductionComplete,
        &plan,
        &workload,
        &fourth,
        200,
    )
    .unwrap();
    assert_eq!(indexed.mutations.len(), 33);
    assert_eq!(indexed.database_head_after(), 233);
}

#[test]
fn identity_is_profile_and_domain_separated() {
    let (core_plan, core_workload) = configured("core-durable");
    let core_request = request(&core_plan, &core_workload, 0, 0);
    let core = WindowProgram::build(
        ProgramKind::CoreDurable,
        &core_plan,
        &core_workload,
        &core_request,
        0,
    )
    .unwrap();
    let (production_plan, production_workload) = configured("production-complete");
    let production_request = request(&production_plan, &production_workload, 0, 0);
    let production = WindowProgram::build(
        ProgramKind::ProductionComplete,
        &production_plan,
        &production_workload,
        &production_request,
        0,
    )
    .unwrap();
    assert_ne!(
        core.mutations[0].identity_digest,
        production.mutations[0].identity_digest
    );
    assert_ne!(
        production.mutations[0].identity_digest,
        production.mutations[1].identity_digest
    );
}
