use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;

use cognivium_common::Result;

use crate::error::{conflict, corrupt, io};
use crate::report_namespace::{self, ReportInventory};
use crate::report_schema::{
    FinalReportBody, FinalReportEnvironment, Hex16, Hex32, IntegrityEvidence, LifecycleEvidence,
    OperationEvidence, ReportBlocker, ReportStatus, ReportVerdict, RunEvidence, TimingEvidence,
    VerifiedFinalReport,
};
use crate::store::{
    LOCK_FILE, REPORT_DIRECTORY, ScanResult, inventory_diagnostics, inventory_events,
    load_control_identity, require_real_directory, require_real_file, scan_authority,
    validate_root_namespace,
};
use crate::{CertificationDecision, CertificationTier, SoakPlan, SoakStore, WorkloadPlan};

impl SoakStore {
    pub fn publish_final_report(
        root: impl AsRef<Path>,
        environment: FinalReportEnvironment,
    ) -> Result<VerifiedFinalReport> {
        Self::publish_final_report_checked(root, environment, |_, _| Ok(()))
    }

    /// Validate the lock-held immutable identity before report recovery or
    /// publication. The callback must be bounded, read-only and perform no I/O.
    /// Errors and unwinds release the writer lock without modifying authority.
    pub fn publish_final_report_checked(
        root: impl AsRef<Path>,
        environment: FinalReportEnvironment,
        validate: impl FnOnce(&SoakPlan, &WorkloadPlan) -> Result<()>,
    ) -> Result<VerifiedFinalReport> {
        publish(root.as_ref(), environment, validate)
    }
}

pub(crate) fn require_unsealed_for_writer(root: &Path) -> Result<()> {
    let report_directory = root.join(REPORT_DIRECTORY);
    let inventory = report_namespace::inventory(&report_directory)?;
    if inventory.final_path.is_none() && inventory.pending.is_none() {
        return Ok(());
    }
    if let Some(path) = &inventory.final_path {
        let final_report = report_namespace::read_report(path, "soak final report")?;
        if let Some(pending) = &inventory.pending {
            let pending_report =
                match report_namespace::read_report(&pending.path, "soak pending final report") {
                    Ok(report) => report,
                    Err(error) if error.code == "SOAK_CORRUPT" => {
                        return Err(conflict(
                            "soak report publication is incomplete and fences writers",
                        ));
                    }
                    Err(error) => return Err(error),
                };
            report_namespace::ensure_digest(&pending_report, pending.expected_digest)?;
            if pending_report.bytes() != final_report.bytes() {
                return Err(corrupt("soak final and pending reports differ"));
            }
        }
        return Err(conflict("soak control authority is sealed by FINAL.json"));
    }
    if let Some(pending) = inventory.pending {
        match report_namespace::read_report(&pending.path, "soak pending final report") {
            Ok(report) => report_namespace::ensure_digest(&report, pending.expected_digest)?,
            Err(error) if error.code == "SOAK_CORRUPT" => {}
            Err(error) => return Err(error),
        }
        return Err(conflict(
            "soak report publication is pending and fences writers",
        ));
    }
    unreachable!("nonempty report inventory")
}

pub(crate) fn inspect_status(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    scan: &ScanResult,
) -> Result<ReportStatus> {
    let inventory = report_namespace::inventory(&root.join(REPORT_DIRECTORY))?;
    match (inventory.final_path, inventory.pending) {
        (None, None) => Ok(ReportStatus::Unsealed),
        (None, Some(pending)) => {
            match report_namespace::read_report(&pending.path, "soak pending final report") {
                Ok(report) => {
                    report_namespace::ensure_digest(&report, pending.expected_digest)?;
                    validate_binding(&report, plan, workload, scan)?;
                    Ok(ReportStatus::Pending {
                        digest: report.digest(),
                        complete: true,
                    })
                }
                Err(error) if error.code == "SOAK_CORRUPT" => Ok(ReportStatus::Pending {
                    digest: pending.expected_digest,
                    complete: false,
                }),
                Err(error) => Err(error),
            }
        }
        (Some(final_path), pending) => {
            let cleanup_pending = pending.is_some();
            let report = report_namespace::read_report(&final_path, "soak final report")?;
            validate_binding(&report, plan, workload, scan)?;
            if let Some(pending) = pending {
                let pending_report =
                    report_namespace::read_report(&pending.path, "soak pending final report")?;
                report_namespace::ensure_digest(&pending_report, pending.expected_digest)?;
                validate_binding(&pending_report, plan, workload, scan)?;
                if pending_report.bytes() != report.bytes() {
                    return Err(corrupt("soak final and pending reports differ"));
                }
            }
            Ok(ReportStatus::Sealed {
                digest: report.digest(),
                cleanup_pending,
                certified: report.body().verdict.certified,
            })
        }
    }
}

fn publish(
    root: &Path,
    environment: FinalReportEnvironment,
    validate: impl FnOnce(&SoakPlan, &WorkloadPlan) -> Result<()>,
) -> Result<VerifiedFinalReport> {
    require_real_directory(root, "soak root")?;
    validate_root_namespace(root)?;
    let lock = exclusive_lock(root)?;
    validate_root_namespace(root)?;
    let (plan, workload, _) = load_control_identity(root)?;
    validate(&plan, &workload)?;
    let events = inventory_events(&root.join("events"), &plan)?;
    let diagnostics = inventory_diagnostics(&root.join("diagnostics"), &plan)?;
    if events.pending.is_some() || diagnostics.pending.is_some() {
        return Err(conflict(
            "soak final report requires no event or diagnostic pending publication",
        ));
    }
    let scan = scan_authority(
        root,
        &plan,
        &workload,
        events.final_count,
        diagnostics.final_count,
    )?;
    require_complete(&plan, &scan)?;
    let report_directory = root.join(REPORT_DIRECTORY);
    let inventory = report_namespace::inventory(&report_directory)?;
    let report = recover_or_build(
        &report_directory,
        inventory,
        &plan,
        &workload,
        &scan,
        environment,
    )?;
    drop(lock);
    Ok(report)
}

fn recover_or_build(
    directory: &Path,
    inventory: ReportInventory,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    scan: &ScanResult,
    environment: FinalReportEnvironment,
) -> Result<VerifiedFinalReport> {
    if let Some(final_path) = inventory.final_path {
        let report = report_namespace::read_report(&final_path, "soak final report")?;
        validate_binding(&report, plan, workload, scan)?;
        if let Some(pending) = inventory.pending {
            let pending_report =
                report_namespace::read_report(&pending.path, "soak pending final report")?;
            report_namespace::ensure_digest(&pending_report, pending.expected_digest)?;
            validate_binding(&pending_report, plan, workload, scan)?;
            if pending_report.bytes() != report.bytes() {
                return Err(corrupt("soak final and pending reports differ"));
            }
            report_namespace::remove_pending(directory, &pending)?;
        }
        return Ok(report);
    }
    if let Some(pending) = inventory.pending {
        match report_namespace::read_report(&pending.path, "soak pending final report") {
            Ok(report) => {
                report_namespace::ensure_digest(&report, pending.expected_digest)?;
                validate_binding(&report, plan, workload, scan)?;
                report_namespace::install_pending(directory, &pending)?;
                return Ok(report);
            }
            Err(error) if error.code == "SOAK_CORRUPT" => {
                report_namespace::remove_pending(directory, &pending)?;
            }
            Err(error) => return Err(error),
        }
    }
    environment.validate()?;
    let body = build_body(plan, workload, scan, environment)?;
    let report = VerifiedFinalReport::encode(body)?;
    let pending = report_namespace::write_pending(directory, &report)?;
    report_namespace::install_pending(directory, &pending)?;
    Ok(report)
}

fn validate_binding(
    report: &VerifiedFinalReport,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    scan: &ScanResult,
) -> Result<()> {
    let expected = build_body(plan, workload, scan, report.body().environment.clone())?;
    if report.body() != &expected {
        return Err(corrupt(
            "soak final report does not bind the current authority",
        ));
    }
    Ok(())
}

fn build_body(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    scan: &ScanResult,
    environment: FinalReportEnvironment,
) -> Result<FinalReportBody> {
    environment.validate()?;
    let facts = scan
        .report_facts
        .as_ref()
        .ok_or_else(|| conflict("soak final report requires at least one event"))?;
    let database_identity = scan
        .last_database_identity_digest
        .ok_or_else(|| corrupt("soak final report has no database identity"))?;
    let revision = revision_hex(plan);
    let blockers = blockers(plan, &revision, &environment);
    let certified = blockers.is_empty();
    Ok(FinalReportBody {
        run: RunEvidence {
            run_id: Hex16::new(plan.run_id),
            plan_digest: Hex32::new(plan.digest()?),
            workload_digest: Hex32::new(plan.workload_digest),
            database_config_digest: Hex32::new(plan.database_config_digest),
            expected_formats_digest: Hex32::new(plan.expected_formats_digest),
            source_revision: revision,
            dirty: plan.dirty,
            architecture: architecture_name(plan).to_owned(),
            tier: tier_name(plan.tier).to_owned(),
            profile: format!(
                "{}@{}.{}",
                workload.key.id, workload.key.major, workload.key.minor
            ),
            min_windows: plan.min_windows,
        },
        timing: TimingEvidence {
            started_unix_ms: facts.started_unix_ms,
            finished_unix_ms: facts.finished_unix_ms,
            active_ns: scan.aggregate.active_ns,
            maximum_gap_ns: scan.aggregate.maximum_gap_ns,
            window_active_ns: facts.window_active.clone(),
            operation_latency: facts.operation_latency.clone(),
        },
        operations: OperationEvidence::from_counts(scan.aggregate.operations),
        coverage_minimums: OperationEvidence::from_minimums(plan.coverage),
        coverage_bits: scan.aggregate.coverage.0,
        resources: facts.resources.clone(),
        failures: facts.failures.clone(),
        integrity: IntegrityEvidence {
            event_count: scan.aggregate.event_count,
            final_event_digest: Hex32::new(scan.aggregate.final_event_digest),
            diagnostic_count: scan.diagnostic_count,
            final_diagnostic_digest: Hex32::new(scan.last_diagnostic_digest),
            final_database_head: scan.aggregate.final_database_head,
            database_identity_digest: Hex32::new(database_identity),
            result_distribution_chain_digest: Hex32::new(facts.result_distribution_chain_digest),
            degradation_mask: facts.degradation_mask,
        },
        lifecycle: LifecycleEvidence {
            final_window_full_verify: facts.final_window_full_verify,
            backup_operations: scan.aggregate.operations.backup,
            restore_operations: scan.aggregate.operations.restore,
        },
        environment,
        verdict: ReportVerdict {
            aggregate_decision: decision_name(scan.aggregate.decision).to_owned(),
            scope: format!("{}:{}", tier_name(plan.tier), architecture_name(plan)),
            certified,
            blockers,
        },
    })
}

fn require_complete(plan: &SoakPlan, scan: &ScanResult) -> Result<()> {
    if scan.current_failed_attempts != 0 {
        return Err(conflict(
            "soak final report cannot seal unresolved failed attempts",
        ));
    }
    if scan.aggregate.event_count < plan.min_windows {
        return Err(conflict("soak final report minimum windows are incomplete"));
    }
    let facts = scan
        .report_facts
        .as_ref()
        .ok_or_else(|| conflict("soak final report requires at least one event"))?;
    if !facts.final_window_full_verify {
        return Err(conflict(
            "soak final report requires Full verify in the final window",
        ));
    }
    let expected = if plan.tier == CertificationTier::Smoke {
        CertificationDecision::SmokeOnly
    } else {
        CertificationDecision::Eligible
    };
    if scan.aggregate.decision != expected {
        return Err(conflict("soak final report aggregate is not complete"));
    }
    Ok(())
}

fn blockers(
    plan: &SoakPlan,
    revision: &str,
    environment: &FinalReportEnvironment,
) -> Vec<ReportBlocker> {
    let mut values = Vec::with_capacity(11);
    if plan.tier == CertificationTier::Smoke {
        values.push(ReportBlocker::SmokeTier);
    }
    if plan.dirty {
        values.push(ReportBlocker::DirtyRevision);
    }
    match (
        environment.build.source_revision.as_deref(),
        environment.build.source_dirty,
    ) {
        (Some(actual), Some(dirty)) if actual == revision && dirty == plan.dirty => {}
        (Some(_), Some(_)) => values.push(ReportBlocker::BuildRevisionMismatch),
        _ => values.push(ReportBlocker::BuildRevisionUnverified),
    }
    if !environment.runtime.native_execution
        || environment.runtime.compile_target_arch != architecture_name(plan)
    {
        values.push(ReportBlocker::NonNativeExecution);
    }
    if environment.roots.iter().any(|root| root.volatile) {
        values.push(ReportBlocker::VolatileRoot);
    }
    if environment.roots.iter().any(|root| {
        root.topology_status != crate::StorageTopologyStatus::Complete
            && root.topology_status != crate::StorageTopologyStatus::NotBlockDevice
    }) {
        values.push(ReportBlocker::StorageTopologyUnverified);
    }
    if environment
        .roots
        .iter()
        .any(|root| !root.physical_media_verified)
    {
        values.push(ReportBlocker::PhysicalMediaUnverified);
    }
    if environment
        .roots
        .iter()
        .any(|root| !root.physical_io_available)
    {
        values.push(ReportBlocker::PhysicalIoUnavailable);
    }
    if !environment.profile_production_ready {
        values.push(ReportBlocker::ProfileNotProduction);
    }
    values.sort_unstable();
    values.dedup();
    values
}

fn exclusive_lock(root: &Path) -> Result<File> {
    let path = root.join(LOCK_FILE);
    require_real_file(&path, "soak lock")?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| io("open soak report lock", error))?;
    if let Err(error) = lock.try_lock() {
        let error: std::io::Error = error.into();
        if error.kind() == ErrorKind::WouldBlock {
            return Err(conflict("soak store has an active writer"));
        }
        return Err(io("lock soak store for final report", error));
    }
    Ok(lock)
}

fn revision_hex(plan: &SoakPlan) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let bytes = &plan.revision[..usize::from(plan.revision_bytes)];
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[usize::from(byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    output
}

const fn architecture_name(plan: &SoakPlan) -> &'static str {
    match plan.architecture {
        crate::Architecture::X86_64 => "x86_64",
        crate::Architecture::Aarch64 => "aarch64",
    }
}

const fn tier_name(tier: CertificationTier) -> &'static str {
    match tier {
        CertificationTier::Smoke => "smoke",
        CertificationTier::Initial24h => "initial_24h",
        CertificationTier::Candidate7d => "candidate_7d",
        CertificationTier::Production30d => "production_30d",
    }
}

const fn decision_name(decision: CertificationDecision) -> &'static str {
    match decision {
        CertificationDecision::SmokeOnly => "smoke_only",
        CertificationDecision::Incomplete => "incomplete",
        CertificationDecision::Eligible => "eligible",
    }
}
