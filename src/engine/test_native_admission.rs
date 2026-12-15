//! Qualified test resource class, outside every original product deadline.
use cognivium_testkit::concurrency_gate::{
    ConcurrencyGate, ConcurrencyGateSnapshot, ConcurrencyPermit,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    io,
    sync::OnceLock,
    time::{Duration, Instant},
};

const CAPACITY: usize = 2;
const MAXIMUM_WAITERS: usize = 64;
const MAXIMUM_WAIT: Duration = Duration::from_secs(600);
const PREFIX: &[u8] = b"ROOT_DURABILITY_TEST_ADMISSION ";
static GATE: OnceLock<ConcurrencyGate> = OnceLock::new();
static MEMBERS: OnceLock<BTreeSet<String>> = OnceLock::new();

pub(super) struct PhysicalPermit {
    permit: Option<ConcurrencyPermit<'static>>,
    name: String,
    ticket: u64,
}

pub(super) fn physical_permit() -> PhysicalPermit {
    let name = std::thread::current()
        .name()
        .expect("physical workflow requires a named parent test")
        .to_owned();
    let (permit, wait_ns) = with_validated_parent(&name, || {
        let started = Instant::now();
        let permit = gate().acquire(MAXIMUM_WAIT).unwrap_or_else(|error| {
            panic!("physical Root workflow admission failed for {name}: {error}")
        });
        let wait_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        (permit, wait_ns)
    })
    .expect("only the audited physical workflow class may acquire");
    let admission = permit.admission();
    emit(
        "admit",
        &name,
        admission.ticket,
        Some(admission.contended),
        Some(wait_ns),
        admission.snapshot,
    )
    .expect("physical workflow admission frame must be writable");
    PhysicalPermit {
        permit: Some(permit),
        name,
        ticket: admission.ticket,
    }
}

fn gate() -> &'static ConcurrencyGate {
    GATE.get_or_init(|| {
        ConcurrencyGate::new(CAPACITY, MAXIMUM_WAITERS)
            .expect("qualified Root workflow bounds are valid")
    })
}

fn members() -> &'static BTreeSet<String> {
    MEMBERS.get_or_init(|| {
        #[derive(Deserialize)]
        struct Class {
            members: Vec<Member>,
        }
        #[derive(Deserialize)]
        struct Member {
            test: String,
        }
        let class: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0821.json"
        ))
        .expect("audited Root class is valid JSON");
        let count = class.members.len();
        let mut names: BTreeSet<_> = class.members.into_iter().map(|row| row.test).collect();
        assert_eq!(count, 164);
        assert_eq!(names.len(), count, "duplicate Root workflow parent");
        // Keep the frozen ADR-0821 class intact. New real-persistence parents
        // have a separate audit and use exactly the same original gate bounds.
        let extension: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0823.json"
        ))
        .expect("Observation persistence class is valid JSON");
        assert_eq!(extension.members.len(), 3);
        for member in extension.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 167);
        let evidence: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0828.json"
        ))
        .expect("Evidence persistence class is valid JSON");
        assert_eq!(evidence.members.len(), 4);
        for member in evidence.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 171);
        let points: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0829.json"
        ))
        .expect("Evidence maintenance persistence class is valid JSON");
        assert_eq!(points.members.len(), 2);
        for member in points.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 173);
        let commit: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0831.json"
        ))
        .expect("Retention pre-WAL commit class is valid JSON");
        assert_eq!(commit.members.len(), 9);
        for member in commit.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 182);
        let encrypted_retention: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0834.json"
        ))
        .expect("encrypted Retention restoration class is valid JSON");
        assert_eq!(encrypted_retention.members.len(), 5);
        for member in encrypted_retention.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 187);
        let root_format: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0835.json"
        ))
        .expect("encrypted root format persistence class is valid JSON");
        assert_eq!(root_format.members.len(), 2);
        for member in root_format.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 189);
        let root_upgrade: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0836.json"
        ))
        .expect("durable root upgrade persistence class is valid JSON");
        assert_eq!(root_upgrade.members.len(), 12);
        for member in root_upgrade.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 201);
        let upgrade_debt: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0836-debt.json"
        ))
        .expect("authenticated upgrade debt persistence class is valid JSON");
        assert_eq!(upgrade_debt.members.len(), 9);
        for member in upgrade_debt.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 210);
        let root_process: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0837.json"
        ))
        .expect("root process crash persistence class is valid JSON");
        assert_eq!(root_process.members.len(), 2);
        for member in root_process.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 212);
        let root_backup: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0838.json"
        ))
        .expect("root real backup persistence class is valid JSON");
        assert_eq!(root_backup.members.len(), 1);
        for member in root_backup.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 213);
        let root_handoff: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0839.json"
        ))
        .expect("root Some15 handoff persistence class is valid JSON");
        assert_eq!(root_handoff.members.len(), 8);
        for member in root_handoff.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 221);
        let retention_publication: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0841.json"
        ))
        .expect("typed Retention publication persistence class is valid JSON");
        assert_eq!(retention_publication.members.len(), 10);
        for member in retention_publication.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 231);
        let builds: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0845.json"
        ))
        .expect("Storage-backed encrypted Retention build class is valid JSON");
        assert_eq!(builds.members.len(), 5);
        for member in builds.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 236);
        let control: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0846.json"
        ))
        .expect("public encrypted Retention control persistence class is valid JSON");
        assert_eq!(control.members.len(), 5);
        for member in control.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 241);
        let recovery: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0847.json"
        ))
        .expect("interrupted encrypted Retention recovery class is valid JSON");
        assert_eq!(recovery.members.len(), 4);
        for member in recovery.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 245);
        let http: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0848.json"
        ))
        .expect("encrypted Retention HTTP class is valid JSON");
        assert_eq!(http.members.len(), 9);
        for member in http.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 254);
        let aggregate: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0849.json"
        ))
        .expect("encrypted Retention aggregate custody class is valid JSON");
        assert_eq!(aggregate.members.len(), 4);
        for member in aggregate.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 258);
        let boundaries: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0850.json"
        ))
        .expect("actual Retention resource boundary class is valid JSON");
        assert_eq!(boundaries.members.len(), 3);
        for member in boundaries.members {
            assert!(names.insert(member.test), "duplicate Root workflow parent");
        }
        assert_eq!(names.len(), 261);
        // The old pending-owner contract is retained with its implemented
        // key-audit expectation; its backup refusal remains an actual case.
        assert!(names.remove("engine::initialization::encrypted_bootstrap::tests::retention_restore::pending_backup_and_key_audit_owners_refuse_bound_inactive_retention"));
        let audit: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0851.json"
        )).expect("encrypted Retention key audit class is valid JSON");
        assert_eq!(audit.members.len(), 5);
        for member in audit.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 265);
        // ADR-0852 retains the previous parent while implementing its backup contract.
        assert!(names.remove("engine::initialization::encrypted_bootstrap::tests::retention_restore::pending_backup_owner_refuses_bound_retention_while_authenticated_key_audit_succeeds"));
        let backup: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0852.json"
        )).expect("encrypted Retention backup class is valid JSON");
        assert_eq!(backup.members.len(), 7);
        for member in backup.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 271);
        let active_protocol: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0853.json"
        )).expect("owned Active Retention protocol class is valid JSON");
        assert_eq!(active_protocol.members.len(), 7);
        for member in active_protocol.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 278);
        let active_root: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0854.json"
        )).expect("encrypted Active Root commit class is valid JSON");
        assert_eq!(active_root.members.len(), 10);
        for member in active_root.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 288);
        let lifecycle: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0855.json"
        )).expect("encrypted Retention catch-up class is valid JSON");
        assert_eq!(lifecycle.members.len(), 8);
        for member in lifecycle.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 296);
        let switch_visibility: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856.json"
        )).expect("encrypted Retention switch visibility class is valid JSON");
        assert_eq!(switch_visibility.members.len(), 4);
        for member in switch_visibility.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 300);
        let switch_wal: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-wal.json"
        )).expect("actual Retention WAL visibility class is valid JSON");
        assert_eq!(switch_wal.members.len(), 5);
        for member in switch_wal.members { assert!(names.insert(member.test), "duplicate Root workflow parent"); }
        assert_eq!(names.len(), 305);
        let first_activation: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-first.json"
        )).expect("actual encrypted first activation class is valid JSON");
        assert_eq!(first_activation.members.len(), 4);
        for member in first_activation.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 309);
        let first_boundaries: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-first-boundaries.json"
        )).expect("first activation original policy boundary class is valid JSON");
        assert_eq!(first_boundaries.members.len(), 1);
        for member in first_boundaries.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 310);
        let first_race: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-first-race.json"
        )).expect("first activation original idempotency race class is valid JSON");
        assert_eq!(first_race.members.len(), 1);
        for member in first_race.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 311);
        let existing_switch: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-existing.json"
        )).expect("actual existing switch class is valid JSON");
        assert_eq!(existing_switch.members.len(), 1);
        for member in existing_switch.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 312);
        let existing_boundaries: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-existing-boundaries.json"
        )).expect("actual existing switch boundaries class is valid JSON");
        assert_eq!(existing_boundaries.members.len(), 5);
        for member in existing_boundaries.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 317);
        let switch_slot: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-switch-slot.json"
        )).expect("original switch slot basis class is valid JSON");
        assert_eq!(switch_slot.members.len(), 1);
        for member in switch_slot.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 318);
        let switch_lifecycle: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-switch-lifecycle.json"
        )).expect("existing switch early lifecycle class is valid JSON");
        assert_eq!(switch_lifecycle.members.len(), 1);
        for member in switch_lifecycle.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 319);
        let native_switch: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-native-switch.json"
        )).expect("public encrypted native switch class is valid JSON");
        assert_eq!(native_switch.members.len(), 2);
        for member in native_switch.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 321);
        let http_switch: Class = serde_json::from_str(include_str!(
            "../../tests/fixtures/native-io/0856-http-switch.json"
        )).expect("encrypted HTTP cold switch class is valid JSON");
        assert_eq!(http_switch.members.len(), 3);
        for member in http_switch.members {assert!(names.insert(member.test), "duplicate Root workflow parent");}
        assert_eq!(names.len(), 324);
        names
    })
}

fn validate_parent(name: &str) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > 512 {
        return Err("physical workflow parent identity length is invalid");
    }
    if !members().contains(name) {
        return Err("physical workflow parent is outside the audited class");
    }
    Ok(())
}

fn with_validated_parent<T>(name: &str, enter: impl FnOnce() -> T) -> Result<T, &'static str> {
    validate_parent(name)?;
    Ok(enter())
}

#[derive(Serialize)]
struct Record<'a> {
    version: u8,
    phase: &'a str,
    test: &'a str,
    pid: u32,
    ticket: u64,
    contended: Option<bool>,
    wait_ns: Option<u64>,
    capacity: usize,
    maximum_waiters: usize,
    active: usize,
    waiting: usize,
    peak_active: usize,
    peak_waiting: usize,
    admissions_total: u64,
    contended_admissions_total: u64,
}
fn record<'a>(
    phase: &'a str,
    name: &'a str,
    ticket: u64,
    contended: Option<bool>,
    wait_ns: Option<u64>,
    s: ConcurrencyGateSnapshot,
) -> Record<'a> {
    Record {
        version: 1,
        phase,
        test: name,
        pid: std::process::id(),
        ticket,
        contended,
        wait_ns,
        capacity: s.capacity,
        maximum_waiters: s.maximum_waiters,
        active: s.active,
        waiting: s.waiting,
        peak_active: s.peak_active,
        peak_waiting: s.peak_waiting,
        admissions_total: s.admissions_total,
        contended_admissions_total: s.contended_admissions_total,
    }
}
fn emit(
    phase: &str,
    name: &str,
    ticket: u64,
    contended: Option<bool>,
    wait_ns: Option<u64>,
    snapshot: ConcurrencyGateSnapshot,
) -> io::Result<()> {
    let row = record(phase, name, ticket, contended, wait_ns, snapshot);
    super::test_native_phase::write_frame(&mut io::stderr().lock(), PREFIX, &row)
}

impl Drop for PhysicalPermit {
    fn drop(&mut self) {
        // Each parent declares this owner before all original fixtures/tasks.
        drop(self.permit.take());
        match gate().snapshot() {
            Ok(snapshot) => {
                let _ = emit("release", &self.name, self.ticket, None, None, snapshot);
            }
            Err(error) => eprintln!(
                "ROOT_DURABILITY_TEST_RELEASE_ERROR test={:?} ticket={} error={error:?}",
                self.name, self.ticket
            ),
        }
    }
}

#[cfg(test)]
mod tests;
