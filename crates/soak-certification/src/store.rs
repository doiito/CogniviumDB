use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use cognivium_common::Result;

use crate::authority_faults::AuthorityStateHooks;
use crate::authority_progress::{AuthorityProgress, expected_gap_ns};
use crate::authority_state::DirectoryStamp;
use crate::authority_state_store::AuthorityStateStore;
use crate::diagnostic_wire::DIAGNOSTIC_BYTES;
use crate::error::{conflict, corrupt, io, limit};
use crate::report_aggregate::{AuthorityReportAccumulator, AuthorityReportFacts};
use crate::wire::{EVENT_BYTES, PLAN_BYTES};
use crate::{
    AttemptDiagnostic, AuthorityRecoveryMode, PendingPublication, SoakAggregate, SoakEvent,
    SoakInspection, SoakPlan, VerifiedDiagnostic, VerifiedEvent, WorkloadPlan,
};

const OWNER_BYTES: usize = 64;
const OWNER_MAGIC: [u8; 8] = *b"CVSOAKO1";
const OWNER_VERSION: u16 = 1;
const OWNER_FILE: &str = "OWNER.bin";
const PLAN_FILE: &str = "PLAN.bin";
const WORKLOAD_FILE: &str = "WORKLOAD.bin";
pub(crate) const LOCK_FILE: &str = "LOCK";
pub(crate) const EVENTS_DIRECTORY: &str = "events";
pub(crate) const DIAGNOSTICS_DIRECTORY: &str = "diagnostics";
const STATE_DIRECTORY: &str = "state";
pub(crate) const REPORT_DIRECTORY: &str = "report";

#[derive(Debug)]
pub struct SoakStore {
    root: PathBuf,
    plan: SoakPlan,
    workload: WorkloadPlan,
    plan_digest: [u8; 32],
    progress: AuthorityProgress,
    authority_state: AuthorityStateStore,
    recovery_mode: AuthorityRecoveryMode,
    poisoned: bool,
    _lock: File,
}

impl SoakStore {
    pub fn initialize(
        root: impl AsRef<Path>,
        plan: SoakPlan,
        workload: WorkloadPlan,
    ) -> Result<Self> {
        workload.validate_for_plan(&plan)?;
        let root = root.as_ref();
        reject_existing_path(root)?;
        let parent = root
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .ok_or_else(|| corrupt("soak root has no usable parent"))?;
        require_real_directory(parent, "soak parent")?;
        fs::create_dir(root).map_err(|error| io("create soak root", error))?;
        sync_directory(parent)?;

        fs::create_dir(root.join(EVENTS_DIRECTORY))
            .map_err(|error| io("create soak events directory", error))?;
        fs::create_dir(root.join(DIAGNOSTICS_DIRECTORY))
            .map_err(|error| io("create soak diagnostics directory", error))?;
        fs::create_dir(root.join(STATE_DIRECTORY))
            .map_err(|error| io("create soak state directory", error))?;
        AuthorityStateStore::initialize(&root.join(STATE_DIRECTORY))?;
        fs::create_dir(root.join(REPORT_DIRECTORY))
            .map_err(|error| io("create soak report directory", error))?;

        write_new_synced(&root.join(PLAN_FILE), &plan.encode()?)?;
        write_new_synced(&root.join(WORKLOAD_FILE), &workload.encode()?)?;
        write_new_synced(&root.join(LOCK_FILE), &[])?;
        let owner = encode_owner(plan.run_id, plan.digest()?);
        write_new_synced(&root.join(OWNER_FILE), &owner)?;
        sync_directory(&root.join(EVENTS_DIRECTORY))?;
        sync_directory(&root.join(DIAGNOSTICS_DIRECTORY))?;
        sync_directory(&root.join(STATE_DIRECTORY))?;
        sync_directory(&root.join(REPORT_DIRECTORY))?;
        sync_directory(root)?;
        Self::open(root)
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(root, AuthorityStateHooks::default())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults(
        root: impl AsRef<Path>,
        controller: crate::AuthorityStateFaultController,
    ) -> Result<Self> {
        Self::open_inner(root, AuthorityStateHooks { controller })
    }

    fn open_inner(root: impl AsRef<Path>, hooks: AuthorityStateHooks) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        require_real_directory(&root, "soak root")?;
        validate_root_namespace(&root)?;
        crate::report_store::require_unsealed_for_writer(&root)?;
        let lock_path = root.join(LOCK_FILE);
        require_real_file(&lock_path, "soak lock")?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|error| io("open soak lock", error))?;
        if let Err(error) = lock.try_lock() {
            let error: std::io::Error = error.into();
            if error.kind() == ErrorKind::WouldBlock {
                return Err(conflict("soak store already has a writer"));
            }
            return Err(io("lock soak store", error));
        }
        validate_root_namespace(&root)?;
        crate::report_store::require_unsealed_for_writer(&root)?;

        let (plan, workload, plan_digest) = load_control_identity(&root)?;
        let mut authority_state =
            AuthorityStateStore::open(&root.join(STATE_DIRECTORY), &plan, &workload, hooks)?;

        let (progress, trusted_state_prefix, recovery_mode) = if let Some(progress) =
            crate::authority_replay::resume_unchanged(
                &root,
                &plan,
                &workload,
                authority_state.current(),
            )? {
            (progress, true, AuthorityRecoveryMode::UnchangedState)
        } else {
            let event_inventory = inventory_events(&root.join(EVENTS_DIRECTORY), &plan)?;
            let diagnostic_inventory =
                inventory_diagnostics(&root.join(DIAGNOSTICS_DIRECTORY), &plan)?;
            if event_inventory.pending.is_some() && diagnostic_inventory.pending.is_some() {
                return Err(corrupt(
                    "soak store contains simultaneous event and diagnostic pending files",
                ));
            }
            let accelerated = authority_state.current().map(|state| {
                crate::authority_replay::replay_suffix(
                    &root,
                    &plan,
                    &workload,
                    &state.state.progress,
                    event_inventory.final_count,
                    diagnostic_inventory.final_count,
                )
            });
            let (mut progress, trusted_state_prefix, mut recovery_mode) = match accelerated {
                Some(result) => match result? {
                    Some(progress) => (progress, true, AuthorityRecoveryMode::TailReplay),
                    None => (
                        scan_authority(
                            &root,
                            &plan,
                            &workload,
                            event_inventory.final_count,
                            diagnostic_inventory.final_count,
                        )?
                        .progress,
                        false,
                        AuthorityRecoveryMode::FullScan,
                    ),
                },
                None => (
                    scan_authority(
                        &root,
                        &plan,
                        &workload,
                        event_inventory.final_count,
                        diagnostic_inventory.final_count,
                    )?
                    .progress,
                    false,
                    AuthorityRecoveryMode::FullScan,
                ),
            };
            if let Some(pending) = diagnostic_inventory.pending {
                let scan = scan_result_from_progress(progress.clone(), None);
                let published = reconcile_pending_diagnostic(&root, &plan, &pending, &scan)?;
                let (replayed, used_full_scan) = replay_required_suffix(
                    &root,
                    &plan,
                    &workload,
                    &progress,
                    event_inventory.final_count,
                    diagnostic_inventory.final_count + published,
                )?;
                progress = replayed;
                if used_full_scan {
                    recovery_mode = AuthorityRecoveryMode::FullScan;
                }
            } else if let Some(pending) = event_inventory.pending {
                let scan = scan_result_from_progress(progress.clone(), None);
                reconcile_pending_event(&root, &plan, &workload, &pending, &scan)?;
                let (replayed, used_full_scan) = replay_required_suffix(
                    &root,
                    &plan,
                    &workload,
                    &progress,
                    event_inventory.final_count + pending.publishes_one,
                    diagnostic_inventory.final_count,
                )?;
                progress = replayed;
                if used_full_scan {
                    recovery_mode = AuthorityRecoveryMode::FullScan;
                }
            }
            (progress, trusted_state_prefix, recovery_mode)
        };
        let events_stamp = DirectoryStamp::capture(
            &root.join(EVENTS_DIRECTORY),
            "inspect soak events directory stamp",
        )?;
        let diagnostics_stamp = DirectoryStamp::capture(
            &root.join(DIAGNOSTICS_DIRECTORY),
            "inspect soak diagnostics directory stamp",
        )?;
        if authority_state.current().is_none_or(|current| {
            current.state.progress != progress
                || current.state.events_stamp != events_stamp
                || current.state.diagnostics_stamp != diagnostics_stamp
        }) {
            if !trusted_state_prefix {
                authority_state.require_rebuild();
            }
            authority_state.publish(
                &plan,
                &workload,
                progress.clone(),
                events_stamp,
                diagnostics_stamp,
            )?;
        }
        Ok(Self {
            root,
            plan,
            workload,
            plan_digest,
            progress,
            authority_state,
            recovery_mode,
            poisoned: false,
            _lock: lock,
        })
    }

    pub fn inspect(root: impl AsRef<Path>) -> Result<SoakInspection> {
        let root = root.as_ref().to_path_buf();
        require_real_directory(&root, "soak root")?;
        validate_root_namespace(&root)?;
        let lock_path = root.join(LOCK_FILE);
        require_real_file(&lock_path, "soak lock")?;
        let lock =
            File::open(&lock_path).map_err(|error| io("open soak inspection lock", error))?;
        if let Err(error) = lock.try_lock_shared() {
            let error: std::io::Error = error.into();
            if error.kind() == ErrorKind::WouldBlock {
                return Err(conflict("soak store has an active writer"));
            }
            return Err(io("lock soak store for inspection", error));
        }
        validate_root_namespace(&root)?;
        let (plan, workload, _) = load_control_identity(&root)?;
        let event_inventory = inventory_events(&root.join(EVENTS_DIRECTORY), &plan)?;
        let diagnostic_inventory = inventory_diagnostics(&root.join(DIAGNOSTICS_DIRECTORY), &plan)?;
        if event_inventory.pending.is_some() && diagnostic_inventory.pending.is_some() {
            return Err(corrupt(
                "soak store contains simultaneous event and diagnostic pending files",
            ));
        }
        let scan = scan_authority(
            &root,
            &plan,
            &workload,
            event_inventory.final_count,
            diagnostic_inventory.final_count,
        )?;
        let pending = if let Some(value) = event_inventory.pending {
            Some(inspect_pending_event(
                &root, &plan, &workload, &value, &scan,
            )?)
        } else if let Some(value) = diagnostic_inventory.pending {
            Some(inspect_pending_diagnostic(&root, &plan, &value, &scan)?)
        } else {
            None
        };
        let report = crate::report_store::inspect_status(&root, &plan, &workload, &scan)?;
        Ok(SoakInspection {
            plan,
            workload,
            aggregate: scan.aggregate,
            diagnostic_count: scan.diagnostic_count,
            current_failed_attempts: scan.current_failed_attempts,
            final_diagnostic_digest: scan.last_diagnostic_digest,
            last_database_head: scan.last_database_head,
            last_database_identity_digest: scan.last_database_identity_digest,
            last_finished_unix_ms: scan.last_finished_unix_ms,
            pending,
            report,
        })
    }

    pub const fn plan(&self) -> &SoakPlan {
        &self.plan
    }

    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }

    pub const fn workload(&self) -> &WorkloadPlan {
        &self.workload
    }

    pub const fn event_count(&self) -> u64 {
        self.progress.aggregate.event_count
    }

    pub const fn next_sequence(&self) -> u64 {
        self.progress.aggregate.event_count
    }

    pub const fn previous_event_digest(&self) -> [u8; 32] {
        self.progress.aggregate.final_event_digest
    }

    pub const fn last_database_head(&self) -> Option<u64> {
        if self.progress.aggregate.event_count == 0 {
            None
        } else {
            Some(self.progress.aggregate.final_database_head)
        }
    }

    pub const fn last_database_identity_digest(&self) -> Option<[u8; 32]> {
        self.progress.last_database_identity_digest
    }

    pub const fn last_finished_unix_ms(&self) -> Option<u64> {
        self.progress.last_finished_unix_ms
    }

    pub const fn diagnostic_count(&self) -> u64 {
        self.progress.diagnostic_count
    }

    pub const fn current_failed_attempts(&self) -> u32 {
        self.progress.current_failed_attempts
    }

    pub const fn previous_diagnostic_digest(&self) -> [u8; 32] {
        self.progress.last_diagnostic_digest
    }

    pub const fn recovery_mode(&self) -> AuthorityRecoveryMode {
        self.recovery_mode
    }

    pub fn append(&mut self, event: &SoakEvent) -> Result<VerifiedEvent> {
        self.require_healthy()?;
        event.validate_for_workload(&self.plan, &self.workload)?;
        let encoded = event.encode(&self.plan)?;
        if event.sequence < self.progress.aggregate.event_count {
            return self.verify_idempotent_retry(event, &encoded);
        }
        if event.sequence != self.progress.aggregate.event_count
            || event.previous_event_digest != self.progress.aggregate.final_event_digest
        {
            return Err(conflict("soak event is not the next chain member"));
        }
        let expected_attempt = self
            .progress
            .current_failed_attempts
            .checked_add(1)
            .ok_or_else(|| limit("soak event attempt count overflows"))?;
        if event.attempt != expected_attempt {
            return Err(conflict(
                "soak event attempt does not follow its diagnostic attempts",
            ));
        }
        if let Some(head) = self.last_database_head()
            && event.database_head_before != head
        {
            return Err(conflict("soak event database head is not contiguous"));
        }
        if let Some(identity) = self.progress.last_database_identity_digest
            && event.database_identity_digest != identity
        {
            return Err(conflict("soak event database identity changed"));
        }
        if event.preceding_gap_ns
            != expected_gap_ns(self.progress.last_finished_unix_ms, event.started_unix_ms)?
        {
            return Err(conflict("soak event preceding gap is not exact"));
        }
        let fixed_control_bytes = self
            .plan
            .limits
            .max_request_bytes()?
            .checked_add(PLAN_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(crate::workload_wire::WORKLOAD_BYTES as u64))
            .and_then(|bytes| {
                bytes.checked_add(crate::authority_state_wire::AUTHORITY_STATE_BYTES as u64 * 2)
            })
            .and_then(|bytes| bytes.checked_add(OWNER_BYTES as u64))
            .ok_or_else(|| limit("soak fixed control byte count overflows"))?;
        let projected = self
            .progress
            .aggregate
            .event_count
            .checked_add(1)
            .and_then(|count| count.checked_mul(EVENT_BYTES as u64))
            .and_then(|bytes| bytes.checked_add(self.plan.limits.max_diagnostic_bytes))
            .and_then(|bytes| bytes.checked_add(fixed_control_bytes))
            .ok_or_else(|| limit("soak control byte count overflows"))?;
        if projected > self.plan.limits.max_control_bytes {
            return Err(limit("soak control store reached its byte limit"));
        }

        let events = self.root.join(EVENTS_DIRECTORY);
        let pending = events.join(pending_name(event.sequence));
        let final_path = events.join(event_name(event.sequence));
        write_new_synced(&pending, &encoded)?;
        let readback = read_exact_file::<EVENT_BYTES>(&pending, "soak pending event")?;
        if readback.as_slice() != encoded {
            return Err(corrupt("soak pending event readback changed"));
        }
        let verified = decode_event_for_workload(&self.plan, &self.workload, &readback)?;
        let mut next = self.progress.clone();
        next.apply_event(&self.plan, &self.workload, &verified)?;
        fs::hard_link(&pending, &final_path).map_err(|error| io("publish soak event", error))?;
        self.poisoned = true;
        sync_directory(&events)?;
        fs::remove_file(&pending).map_err(|error| io("remove soak pending event", error))?;
        sync_directory(&events)?;
        self.publish_authority_progress(next)?;
        self.poisoned = false;
        Ok(verified)
    }

    pub fn append_diagnostic(
        &mut self,
        diagnostic: &AttemptDiagnostic,
    ) -> Result<VerifiedDiagnostic> {
        self.require_healthy()?;
        diagnostic.validate(&self.plan)?;
        let encoded = diagnostic.encode(&self.plan)?;
        if diagnostic.sequence < self.progress.aggregate.event_count
            || (diagnostic.sequence == self.progress.aggregate.event_count
                && diagnostic.attempt <= self.progress.current_failed_attempts)
        {
            return self.verify_idempotent_diagnostic_retry(diagnostic, &encoded);
        }
        let expected_attempt = self
            .progress
            .current_failed_attempts
            .checked_add(1)
            .ok_or_else(|| limit("soak diagnostic attempt count overflows"))?;
        if diagnostic.sequence != self.progress.aggregate.event_count
            || diagnostic.attempt != expected_attempt
            || diagnostic.previous_diagnostic_digest != self.progress.last_diagnostic_digest
        {
            return Err(conflict("soak diagnostic is not the next chain member"));
        }
        let projected_diagnostic_bytes = self
            .progress
            .diagnostic_count
            .checked_add(1)
            .and_then(|count| count.checked_mul(DIAGNOSTIC_BYTES as u64))
            .ok_or_else(|| limit("soak diagnostic byte count overflows"))?;
        if projected_diagnostic_bytes > self.plan.limits.max_diagnostic_bytes {
            return Err(limit("soak diagnostic store reached its byte limit"));
        }

        let directory = self.root.join(DIAGNOSTICS_DIRECTORY);
        let pending = directory.join(pending_diagnostic_name(
            diagnostic.sequence,
            diagnostic.attempt,
        ));
        let final_path = directory.join(diagnostic_name(diagnostic.sequence, diagnostic.attempt));
        write_new_synced(&pending, &encoded)?;
        let readback = read_exact_file::<DIAGNOSTIC_BYTES>(&pending, "soak pending diagnostic")?;
        if readback.as_slice() != encoded {
            return Err(corrupt("soak pending diagnostic readback changed"));
        }
        let verified = AttemptDiagnostic::decode(&self.plan, &readback)?;
        let mut next = self.progress.clone();
        next.apply_diagnostic(&self.plan, &verified)?;
        fs::hard_link(&pending, &final_path)
            .map_err(|error| io("publish soak diagnostic", error))?;
        self.poisoned = true;
        sync_directory(&directory)?;
        fs::remove_file(&pending).map_err(|error| io("remove soak pending diagnostic", error))?;
        sync_directory(&directory)?;
        self.publish_authority_progress(next)?;
        self.poisoned = false;
        Ok(verified)
    }

    pub fn aggregate(&mut self) -> Result<SoakAggregate> {
        self.require_healthy()?;
        let (events_stamp, diagnostics_stamp) = self.capture_authority_stamps()?;
        let state = self
            .authority_state
            .current()
            .ok_or_else(|| corrupt("soak authority accelerator has no current state"))?;
        if events_stamp != state.state.events_stamp
            || diagnostics_stamp != state.state.diagnostics_stamp
            || self.progress.full_rescan_due(&self.plan)?
        {
            self.full_rescan_open_store()?;
        }
        Ok(self.progress.aggregate.clone())
    }

    fn verify_idempotent_retry(&self, event: &SoakEvent, encoded: &[u8]) -> Result<VerifiedEvent> {
        if event.sequence.checked_add(1) != Some(self.progress.aggregate.event_count) {
            return Err(conflict("soak retry is not the most recent event"));
        }
        let persisted = read_exact_file::<EVENT_BYTES>(
            &self
                .root
                .join(EVENTS_DIRECTORY)
                .join(event_name(event.sequence)),
            "soak committed event",
        )?;
        if persisted.as_slice() != encoded {
            return Err(conflict("soak retry differs from the committed event"));
        }
        decode_event_for_workload(&self.plan, &self.workload, &persisted)
    }

    fn verify_idempotent_diagnostic_retry(
        &self,
        diagnostic: &AttemptDiagnostic,
        encoded: &[u8],
    ) -> Result<VerifiedDiagnostic> {
        if diagnostic.sequence != self.progress.aggregate.event_count
            || diagnostic.attempt != self.progress.current_failed_attempts
        {
            return Err(conflict("soak diagnostic retry is not the latest attempt"));
        }
        let persisted = read_exact_file::<DIAGNOSTIC_BYTES>(
            &self
                .root
                .join(DIAGNOSTICS_DIRECTORY)
                .join(diagnostic_name(diagnostic.sequence, diagnostic.attempt)),
            "soak committed diagnostic",
        )?;
        if persisted.as_slice() != encoded {
            return Err(conflict(
                "soak diagnostic retry differs from the committed attempt",
            ));
        }
        AttemptDiagnostic::decode(&self.plan, &persisted)
    }

    fn capture_authority_stamps(&self) -> Result<(DirectoryStamp, DirectoryStamp)> {
        Ok((
            DirectoryStamp::capture(
                &self.root.join(EVENTS_DIRECTORY),
                "inspect soak events directory stamp",
            )?,
            DirectoryStamp::capture(
                &self.root.join(DIAGNOSTICS_DIRECTORY),
                "inspect soak diagnostics directory stamp",
            )?,
        ))
    }

    fn publish_authority_progress(&mut self, progress: AuthorityProgress) -> Result<()> {
        let (events_stamp, diagnostics_stamp) = self.capture_authority_stamps()?;
        self.authority_state.publish(
            &self.plan,
            &self.workload,
            progress.clone(),
            events_stamp,
            diagnostics_stamp,
        )?;
        self.progress = progress;
        Ok(())
    }

    fn full_rescan_open_store(&mut self) -> Result<()> {
        let event_inventory = inventory_events(&self.root.join(EVENTS_DIRECTORY), &self.plan)?;
        let diagnostic_inventory =
            inventory_diagnostics(&self.root.join(DIAGNOSTICS_DIRECTORY), &self.plan)?;
        if event_inventory.pending.is_some()
            || event_inventory.final_count != self.progress.aggregate.event_count
            || diagnostic_inventory.pending.is_some()
            || diagnostic_inventory.final_count != self.progress.diagnostic_count
        {
            return Err(conflict("soak namespace changed while the store is open"));
        }
        let scan = scan_authority(
            &self.root,
            &self.plan,
            &self.workload,
            event_inventory.final_count,
            diagnostic_inventory.final_count,
        )?;
        let mut expected = self.progress.clone();
        expected.mark_full_rescan();
        if scan.progress != expected {
            return Err(corrupt(
                "soak authority accelerator differs from the complete chain",
            ));
        }
        self.publish_authority_progress(scan.progress)
    }

    fn require_healthy(&self) -> Result<()> {
        if self.poisoned {
            return Err(conflict(
                "soak store has an uncertain publication and must be reopened",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct EventInventory {
    pub(crate) final_count: u64,
    pub(crate) pending: Option<PendingEvent>,
}

#[derive(Debug)]
pub(crate) struct PendingEvent {
    sequence: u64,
    path: PathBuf,
    publishes_one: u64,
}

#[derive(Debug)]
pub(crate) struct DiagnosticInventory {
    pub(crate) final_count: u64,
    pub(crate) pending: Option<PendingDiagnostic>,
}

#[derive(Debug)]
pub(crate) struct PendingDiagnostic {
    sequence: u64,
    attempt: u32,
    path: PathBuf,
}

#[derive(Debug)]
pub(crate) struct ScanResult {
    pub(crate) progress: AuthorityProgress,
    pub(crate) aggregate: SoakAggregate,
    pub(crate) last_database_head: Option<u64>,
    pub(crate) last_database_identity_digest: Option<[u8; 32]>,
    pub(crate) last_finished_unix_ms: Option<u64>,
    pub(crate) diagnostic_count: u64,
    pub(crate) current_failed_attempts: u32,
    pub(crate) last_diagnostic_digest: [u8; 32],
    pub(crate) last_diagnostic_identity: Option<(u64, u32)>,
    pub(crate) report_facts: Option<AuthorityReportFacts>,
}

fn scan_result_from_progress(
    progress: AuthorityProgress,
    report_facts: Option<AuthorityReportFacts>,
) -> ScanResult {
    ScanResult {
        aggregate: progress.aggregate.clone(),
        last_database_head: (progress.aggregate.event_count != 0)
            .then_some(progress.aggregate.final_database_head),
        last_database_identity_digest: progress.last_database_identity_digest,
        last_finished_unix_ms: progress.last_finished_unix_ms,
        diagnostic_count: progress.diagnostic_count,
        current_failed_attempts: progress.current_failed_attempts,
        last_diagnostic_digest: progress.last_diagnostic_digest,
        last_diagnostic_identity: progress.last_diagnostic_identity,
        report_facts,
        progress,
    }
}

fn replay_required_suffix(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    base: &AuthorityProgress,
    event_count: u64,
    diagnostic_count: u64,
) -> Result<(AuthorityProgress, bool)> {
    match crate::authority_replay::replay_suffix(
        root,
        plan,
        workload,
        base,
        event_count,
        diagnostic_count,
    )? {
        Some(progress) => Ok((progress, false)),
        None => Ok((
            scan_authority(root, plan, workload, event_count, diagnostic_count)?.progress,
            true,
        )),
    }
}

pub(crate) fn inventory_events(directory: &Path, plan: &SoakPlan) -> Result<EventInventory> {
    require_real_directory(directory, "soak events directory")?;
    let mut count = 0_u64;
    let mut sum = 0_u128;
    let mut minimum = u64::MAX;
    let mut maximum = 0_u64;
    let mut pending = None;
    let entries = fs::read_dir(directory).map_err(|error| io("read soak events", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io("read soak event entry", error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| io("inspect soak event entry", error))?;
        if !file_type.is_file() || file_type.is_symlink() {
            return Err(corrupt("soak events namespace contains a non-file"));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| corrupt("soak event filename is not UTF-8"))?;
        if let Some(sequence) = parse_event_name(&name) {
            if sequence >= plan.limits.max_events {
                return Err(limit("soak event filename exceeds the plan"));
            }
            let length = entry
                .metadata()
                .map_err(|error| io("inspect soak event length", error))?
                .len();
            if length != EVENT_BYTES as u64 {
                return Err(corrupt("soak committed event length is not exact"));
            }
            count = count
                .checked_add(1)
                .ok_or_else(|| limit("soak event inventory overflows"))?;
            sum = sum
                .checked_add(u128::from(sequence))
                .ok_or_else(|| limit("soak event sequence sum overflows"))?;
            minimum = minimum.min(sequence);
            maximum = maximum.max(sequence);
        } else if let Some(sequence) = parse_pending_name(&name) {
            if pending.is_some() {
                return Err(corrupt("soak namespace contains multiple pending events"));
            }
            if sequence >= plan.limits.max_events {
                return Err(limit("soak pending event exceeds the plan"));
            }
            let length = entry
                .metadata()
                .map_err(|error| io("inspect soak pending length", error))?
                .len();
            if length != EVENT_BYTES as u64 {
                return Err(corrupt("soak pending event length is not exact"));
            }
            pending = Some(PendingEvent {
                sequence,
                path: entry.path(),
                publishes_one: u64::from(sequence == count),
            });
        } else {
            return Err(corrupt("soak events namespace contains an unknown entry"));
        }
    }
    if count != 0 {
        let expected_sum = u128::from(count) * u128::from(count - 1) / 2;
        if minimum != 0 || maximum != count - 1 || sum != expected_sum {
            return Err(corrupt("soak committed event filenames are not contiguous"));
        }
    }
    if let Some(value) = pending.as_mut() {
        value.publishes_one = u64::from(value.sequence == count);
        if value.sequence != count && value.sequence.checked_add(1) != Some(count) {
            return Err(corrupt("soak pending event is not at the chain tail"));
        }
    }
    Ok(EventInventory {
        final_count: count,
        pending,
    })
}

pub(crate) fn inventory_diagnostics(
    directory: &Path,
    plan: &SoakPlan,
) -> Result<DiagnosticInventory> {
    require_real_directory(directory, "soak diagnostics directory")?;
    let mut final_count = 0_u64;
    let mut pending = None;
    let entries = fs::read_dir(directory).map_err(|error| io("read soak diagnostics", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io("read soak diagnostic entry", error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| io("inspect soak diagnostic entry", error))?;
        if !file_type.is_file() || file_type.is_symlink() {
            return Err(corrupt("soak diagnostics namespace contains a non-file"));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| corrupt("soak diagnostic filename is not UTF-8"))?;
        let (sequence, attempt, is_pending) = if let Some(identity) = parse_diagnostic_name(&name) {
            (identity.0, identity.1, false)
        } else if let Some(identity) = parse_pending_diagnostic_name(&name) {
            (identity.0, identity.1, true)
        } else {
            return Err(corrupt(
                "soak diagnostics namespace contains an unknown entry",
            ));
        };
        if sequence >= plan.limits.max_events
            || attempt == 0
            || attempt > plan.limits.max_attempts_per_event
        {
            return Err(limit("soak diagnostic filename exceeds the plan"));
        }
        let length = entry
            .metadata()
            .map_err(|error| io("inspect soak diagnostic length", error))?
            .len();
        if length != DIAGNOSTIC_BYTES as u64 {
            return Err(corrupt("soak diagnostic length is not exact"));
        }
        if is_pending {
            if pending.is_some() {
                return Err(corrupt(
                    "soak namespace contains multiple pending diagnostics",
                ));
            }
            pending = Some(PendingDiagnostic {
                sequence,
                attempt,
                path: entry.path(),
            });
        } else {
            final_count = final_count
                .checked_add(1)
                .ok_or_else(|| limit("soak diagnostic inventory overflows"))?;
            if final_count > plan.limits.max_diagnostic_bytes / DIAGNOSTIC_BYTES as u64 {
                return Err(limit("soak diagnostic inventory exceeds the plan"));
            }
        }
    }
    let diagnostic_bytes = final_count
        .checked_mul(DIAGNOSTIC_BYTES as u64)
        .ok_or_else(|| limit("soak diagnostic inventory bytes overflow"))?;
    if diagnostic_bytes > plan.limits.max_diagnostic_bytes {
        return Err(limit("soak diagnostic inventory exceeds the plan"));
    }
    Ok(DiagnosticInventory {
        final_count,
        pending,
    })
}

pub(crate) fn scan_authority(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    event_count: u64,
    diagnostic_count: u64,
) -> Result<ScanResult> {
    let mut progress = AuthorityProgress::genesis(plan)?;
    let mut report = AuthorityReportAccumulator::new();
    let events = root.join(EVENTS_DIRECTORY);
    let diagnostics = root.join(DIAGNOSTICS_DIRECTORY);
    let mut consumed_diagnostics = 0_u64;
    for sequence in 0..event_count {
        let bytes = read_exact_file::<EVENT_BYTES>(
            &events.join(event_name(sequence)),
            "soak committed event",
        )?;
        let event = decode_event_for_workload(plan, workload, &bytes)?;
        if event.event().sequence != sequence {
            return Err(corrupt("soak event filename and payload sequence differ"));
        }
        let failed_attempts = event
            .event()
            .attempt
            .checked_sub(1)
            .ok_or_else(|| corrupt("soak event attempt is zero"))?;
        for attempt in 1..=failed_attempts {
            let verified = read_diagnostic(
                &diagnostics,
                plan,
                sequence,
                attempt,
                progress.last_diagnostic_digest,
            )?;
            report.push_diagnostic(verified.diagnostic())?;
            progress.apply_diagnostic(plan, &verified)?;
            consumed_diagnostics = consumed_diagnostics
                .checked_add(1)
                .ok_or_else(|| limit("soak diagnostic scan count overflows"))?;
        }
        report.push_event(event.event())?;
        progress.apply_event(plan, workload, &event)?;
    }
    let remaining = diagnostic_count
        .checked_sub(consumed_diagnostics)
        .ok_or_else(|| corrupt("soak diagnostics do not cover committed event attempts"))?;
    if remaining > u64::from(plan.limits.max_attempts_per_event) {
        return Err(corrupt(
            "soak diagnostics exceed the next sequence attempt limit",
        ));
    }
    let current_failed_attempts = u32::try_from(remaining)
        .map_err(|_| limit("soak current diagnostic attempt count overflows"))?;
    for attempt in 1..=current_failed_attempts {
        let verified = read_diagnostic(
            &diagnostics,
            plan,
            event_count,
            attempt,
            progress.last_diagnostic_digest,
        )?;
        report.push_diagnostic(verified.diagnostic())?;
        progress.apply_diagnostic(plan, &verified)?;
        consumed_diagnostics = consumed_diagnostics
            .checked_add(1)
            .ok_or_else(|| limit("soak diagnostic scan count overflows"))?;
    }
    if consumed_diagnostics != diagnostic_count {
        return Err(corrupt("soak diagnostic inventory is not contiguous"));
    }
    let report_facts = if event_count == 0 {
        None
    } else {
        Some(report.finish()?)
    };
    progress.mark_full_rescan();
    progress.validate(plan)?;
    Ok(scan_result_from_progress(progress, report_facts))
}

fn read_diagnostic(
    directory: &Path,
    plan: &SoakPlan,
    sequence: u64,
    attempt: u32,
    previous_digest: [u8; 32],
) -> Result<VerifiedDiagnostic> {
    let path = directory.join(diagnostic_name(sequence, attempt));
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Err(corrupt("soak diagnostic chain has a missing member"));
        }
        Err(error) => return Err(io("inspect expected soak diagnostic", error)),
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err(corrupt("soak diagnostic chain member is not a real file"));
        }
        Ok(_) => {}
    }
    let bytes = read_exact_file::<DIAGNOSTIC_BYTES>(&path, "soak committed diagnostic")?;
    let verified = AttemptDiagnostic::decode(plan, &bytes)?;
    if verified.diagnostic().sequence != sequence
        || verified.diagnostic().attempt != attempt
        || verified.diagnostic().previous_diagnostic_digest != previous_digest
    {
        return Err(corrupt(
            "soak diagnostic filename or digest chain is inconsistent",
        ));
    }
    Ok(verified)
}

pub(crate) fn decode_event_for_workload(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    bytes: &[u8],
) -> Result<VerifiedEvent> {
    let verified = SoakEvent::decode(plan, bytes)?;
    verified
        .event()
        .validate_for_workload(plan, workload)
        .map_err(|_| corrupt("soak event workload contract is invalid"))?;
    Ok(verified)
}

fn inspect_pending_event(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    pending: &PendingEvent,
    scan: &ScanResult,
) -> Result<PendingPublication> {
    let bytes = read_exact_file::<EVENT_BYTES>(&pending.path, "soak pending event")?;
    let event = decode_event_for_workload(plan, workload, &bytes)?;
    if event.event().sequence != pending.sequence {
        return Err(corrupt("soak pending filename and payload sequence differ"));
    }
    let final_path = root
        .join(EVENTS_DIRECTORY)
        .join(event_name(pending.sequence));
    let already_committed = pending.publishes_one == 0;
    if already_committed {
        let committed = read_exact_file::<EVENT_BYTES>(&final_path, "soak committed event")?;
        if committed != bytes {
            return Err(corrupt("soak pending and committed tail events differ"));
        }
    } else {
        let expected_attempt = scan
            .current_failed_attempts
            .checked_add(1)
            .ok_or_else(|| limit("soak pending event attempt overflows"))?;
        if event.event().previous_event_digest != scan.aggregate.final_event_digest
            || event.event().attempt != expected_attempt
            || event.event().database_head_before
                != scan
                    .last_database_head
                    .unwrap_or(event.event().database_head_before)
            || scan
                .last_database_identity_digest
                .is_some_and(|identity| identity != event.event().database_identity_digest)
            || event.event().preceding_gap_ns
                != expected_gap_ns(scan.last_finished_unix_ms, event.event().started_unix_ms)
                    .map_err(|_| corrupt("soak pending event time chain is invalid"))?
        {
            return Err(corrupt(
                "soak pending event does not extend the committed chain",
            ));
        }
    }
    Ok(PendingPublication::Event {
        sequence: pending.sequence,
        attempt: event.event().attempt,
        digest: event.digest(),
        already_committed,
    })
}

fn reconcile_pending_event(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    pending: &PendingEvent,
    scan: &ScanResult,
) -> Result<()> {
    let inspected = inspect_pending_event(root, plan, workload, pending, scan)?;
    let already_committed = match inspected {
        PendingPublication::Event {
            already_committed, ..
        } => already_committed,
        PendingPublication::Diagnostic { .. } => unreachable!("event inspection type"),
    };
    let events = root.join(EVENTS_DIRECTORY);
    if !already_committed {
        let final_path = events.join(event_name(pending.sequence));
        fs::hard_link(&pending.path, &final_path)
            .map_err(|error| io("recover soak pending event", error))?;
        sync_directory(&events)?;
    }
    fs::remove_file(&pending.path).map_err(|error| io("remove recovered pending event", error))?;
    sync_directory(&events)
}

fn inspect_pending_diagnostic(
    root: &Path,
    plan: &SoakPlan,
    pending: &PendingDiagnostic,
    scan: &ScanResult,
) -> Result<PendingPublication> {
    let bytes = read_exact_file::<DIAGNOSTIC_BYTES>(&pending.path, "soak pending diagnostic")?;
    let verified = AttemptDiagnostic::decode(plan, &bytes)?;
    if verified.diagnostic().sequence != pending.sequence
        || verified.diagnostic().attempt != pending.attempt
    {
        return Err(corrupt(
            "soak pending diagnostic filename and payload differ",
        ));
    }
    let final_path = root
        .join(DIAGNOSTICS_DIRECTORY)
        .join(diagnostic_name(pending.sequence, pending.attempt));
    let publishes_one = pending.sequence == scan.aggregate.event_count
        && pending.attempt
            == scan
                .current_failed_attempts
                .checked_add(1)
                .ok_or_else(|| limit("soak pending diagnostic attempt overflows"))?;
    if publishes_one {
        if verified.diagnostic().previous_diagnostic_digest != scan.last_diagnostic_digest {
            return Err(corrupt(
                "soak pending diagnostic does not extend the diagnostic chain",
            ));
        }
        let projected = scan
            .diagnostic_count
            .checked_add(1)
            .and_then(|count| count.checked_mul(DIAGNOSTIC_BYTES as u64))
            .ok_or_else(|| limit("soak pending diagnostic byte count overflows"))?;
        if projected > plan.limits.max_diagnostic_bytes {
            return Err(limit("soak pending diagnostic exceeds the plan"));
        }
    } else {
        if scan.last_diagnostic_identity != Some((pending.sequence, pending.attempt)) {
            return Err(corrupt(
                "soak pending diagnostic is not at the diagnostic chain tail",
            ));
        }
        let committed =
            read_exact_file::<DIAGNOSTIC_BYTES>(&final_path, "soak committed diagnostic")?;
        if committed != bytes {
            return Err(corrupt(
                "soak pending and committed tail diagnostics differ",
            ));
        }
    }
    Ok(PendingPublication::Diagnostic {
        sequence: pending.sequence,
        attempt: pending.attempt,
        digest: verified.digest(),
        already_committed: !publishes_one,
    })
}

fn reconcile_pending_diagnostic(
    root: &Path,
    plan: &SoakPlan,
    pending: &PendingDiagnostic,
    scan: &ScanResult,
) -> Result<u64> {
    let inspected = inspect_pending_diagnostic(root, plan, pending, scan)?;
    let already_committed = match inspected {
        PendingPublication::Diagnostic {
            already_committed, ..
        } => already_committed,
        PendingPublication::Event { .. } => unreachable!("diagnostic inspection type"),
    };
    let directory = root.join(DIAGNOSTICS_DIRECTORY);
    let final_path = directory.join(diagnostic_name(pending.sequence, pending.attempt));
    if !already_committed {
        fs::hard_link(&pending.path, &final_path)
            .map_err(|error| io("recover soak pending diagnostic", error))?;
        sync_directory(&directory)?;
    }
    fs::remove_file(&pending.path)
        .map_err(|error| io("remove recovered pending diagnostic", error))?;
    sync_directory(&directory)?;
    Ok(u64::from(!already_committed))
}

pub(crate) fn load_control_identity(root: &Path) -> Result<(SoakPlan, WorkloadPlan, [u8; 32])> {
    let plan_bytes = read_exact_file::<PLAN_BYTES>(&root.join(PLAN_FILE), "soak plan")?;
    let plan = SoakPlan::decode(&plan_bytes)?;
    let plan_digest = plan.digest()?;
    let workload_bytes = read_exact_file::<{ crate::workload_wire::WORKLOAD_BYTES }>(
        &root.join(WORKLOAD_FILE),
        "soak workload",
    )?;
    let workload = WorkloadPlan::decode(&workload_bytes)?;
    workload
        .validate_for_plan(&plan)
        .map_err(|_| corrupt("persisted soak workload does not match the plan"))?;
    let owner = read_exact_file::<OWNER_BYTES>(&root.join(OWNER_FILE), "soak owner")?;
    decode_owner(&owner, plan.run_id, plan_digest)?;
    Ok((plan, workload, plan_digest))
}

pub(crate) fn validate_root_namespace(root: &Path) -> Result<()> {
    let mut seen = [false; 8];
    let entries = fs::read_dir(root).map_err(|error| io("read soak root", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io("read soak root entry", error))?;
        let name = entry.file_name();
        let index = match name.to_str() {
            Some(OWNER_FILE) => 0,
            Some(PLAN_FILE) => 1,
            Some(WORKLOAD_FILE) => 2,
            Some(LOCK_FILE) => 3,
            Some(EVENTS_DIRECTORY) => 4,
            Some(DIAGNOSTICS_DIRECTORY) => 5,
            Some(STATE_DIRECTORY) => 6,
            Some(REPORT_DIRECTORY) => 7,
            _ => return Err(corrupt("soak root contains an unknown entry")),
        };
        if seen[index] {
            return Err(corrupt("soak root contains a duplicate entry"));
        }
        seen[index] = true;
        let kind = entry
            .file_type()
            .map_err(|error| io("inspect soak root entry", error))?;
        let expected_file = index <= 3;
        if kind.is_symlink()
            || (expected_file && !kind.is_file())
            || (!expected_file && !kind.is_dir())
        {
            return Err(corrupt("soak root entry has an invalid type"));
        }
    }
    if seen.iter().any(|value| !value) {
        return Err(corrupt("soak root is incomplete"));
    }
    Ok(())
}

fn encode_owner(run_id: [u8; 16], plan_digest: [u8; 32]) -> [u8; OWNER_BYTES] {
    let mut output = [0_u8; OWNER_BYTES];
    output[..8].copy_from_slice(&OWNER_MAGIC);
    output[8..10].copy_from_slice(&OWNER_VERSION.to_le_bytes());
    output[10..12].copy_from_slice(&(OWNER_BYTES as u16).to_le_bytes());
    output[12..28].copy_from_slice(&run_id);
    output[28..60].copy_from_slice(&plan_digest);
    let crc = crc32fast::hash(&output[..60]);
    output[60..64].copy_from_slice(&crc.to_le_bytes());
    output
}

fn decode_owner(bytes: &[u8; OWNER_BYTES], run_id: [u8; 16], plan_digest: [u8; 32]) -> Result<()> {
    let version = u16::from_le_bytes([bytes[8], bytes[9]]);
    let length = u16::from_le_bytes([bytes[10], bytes[11]]);
    let crc = u32::from_le_bytes(bytes[60..64].try_into().expect("fixed owner CRC"));
    if bytes[..8] != OWNER_MAGIC
        || version != OWNER_VERSION
        || length != OWNER_BYTES as u16
        || bytes[12..28] != run_id
        || bytes[28..60] != plan_digest
        || crc != crc32fast::hash(&bytes[..60])
    {
        return Err(corrupt("soak ownership marker is invalid"));
    }
    Ok(())
}

pub(crate) fn event_name(sequence: u64) -> String {
    format!("{sequence:020}.event")
}

pub(crate) fn pending_name(sequence: u64) -> String {
    format!(".{sequence:020}.pending")
}

pub(crate) fn diagnostic_name(sequence: u64, attempt: u32) -> String {
    format!("{sequence:020}-{attempt:010}.diagnostic")
}

pub(crate) fn pending_diagnostic_name(sequence: u64, attempt: u32) -> String {
    format!(".{sequence:020}-{attempt:010}.pending")
}

fn parse_event_name(name: &str) -> Option<u64> {
    parse_sequence_name(name, "", ".event")
}

fn parse_pending_name(name: &str) -> Option<u64> {
    parse_sequence_name(name, ".", ".pending")
}

fn parse_diagnostic_name(name: &str) -> Option<(u64, u32)> {
    parse_diagnostic_identity(name, "", ".diagnostic")
}

fn parse_pending_diagnostic_name(name: &str) -> Option<(u64, u32)> {
    parse_diagnostic_identity(name, ".", ".pending")
}

fn parse_sequence_name(name: &str, prefix: &str, suffix: &str) -> Option<u64> {
    let digits = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn parse_diagnostic_identity(name: &str, prefix: &str, suffix: &str) -> Option<(u64, u32)> {
    let body = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    if body.len() != 31 || body.as_bytes().get(20) != Some(&b'-') {
        return None;
    }
    let sequence = &body[..20];
    let attempt = &body[21..];
    if !sequence.bytes().all(|byte| byte.is_ascii_digit())
        || !attempt.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    Some((sequence.parse().ok()?, attempt.parse().ok()?))
}

fn reject_existing_path(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(conflict("soak root already exists")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io("inspect soak root", error)),
    }
}

pub(crate) fn require_real_directory(path: &Path, context: &str) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|error| io(context, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(corrupt(format!("{context} is not a real directory")));
    }
    Ok(())
}

pub(crate) fn require_real_file(path: &Path, context: &str) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|error| io(context, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(corrupt(format!("{context} is not a real file")));
    }
    Ok(())
}

pub(crate) fn read_exact_file<const N: usize>(path: &Path, context: &str) -> Result<[u8; N]> {
    require_real_file(path, context)?;
    let mut file = File::open(path).map_err(|error| io(context, error))?;
    let metadata = file.metadata().map_err(|error| io(context, error))?;
    if !metadata.is_file() || metadata.len() != N as u64 {
        return Err(corrupt(format!("{context} length is not exact")));
    }
    let mut output = [0_u8; N];
    file.read_exact(&mut output)
        .map_err(|error| io(context, error))?;
    let mut trailing = [0_u8; 1];
    if file
        .read(&mut trailing)
        .map_err(|error| io(context, error))?
        != 0
    {
        return Err(corrupt(format!("{context} grew while it was read")));
    }
    Ok(output)
}

fn write_new_synced(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| io("create soak control file", error))?;
    file.write_all(bytes)
        .map_err(|error| io("write soak control file", error))?;
    file.sync_all()
        .map_err(|error| io("sync soak control file", error))
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| io("sync soak directory", error))
}
