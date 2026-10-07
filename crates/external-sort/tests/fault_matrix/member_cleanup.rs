use super::*;
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Stdio;

const CHILD: &str = "COGNIVIUM_SORT_MEMBER_CLEANUP_CHILD";
const ROOT: &str = "COGNIVIUM_SORT_MEMBER_CLEANUP_ROOT";
const INDEX: &str = "COGNIVIUM_SORT_MEMBER_CLEANUP_INDEX";
const OCCURRENCE: &str = "COGNIVIUM_SORT_MEMBER_CLEANUP_OCCURRENCE";
const MARKER: &str = "COGNIVIUM_SORT_MEMBER_CLEANUP_MARKER";

fn leave_members(path: &Path) {
    leave_complete_orphan(path);
    let workspace = fs::read_dir(path).unwrap().next().unwrap().unwrap().path();
    let run = fs::read_dir(&workspace)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|entry| {
            entry
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("run-")
        })
        .unwrap();
    // Reconciliation treats run contents as opaque disposable scratch. Use actual
    // emitted run bytes to populate a >64-member abandoned namespace fixture.
    for id in 1001..1130 {
        let copy = workspace.join(format!("run-{id:020}.cgs"));
        fs::copy(&run, &copy).unwrap();
        std::fs::File::open(copy).unwrap().sync_all().unwrap();
    }
    std::fs::File::open(&workspace).unwrap().sync_all().unwrap();
}

fn child() -> ! {
    let path = std::env::var_os(ROOT).unwrap();
    let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
    let occurrence = std::env::var(OCCURRENCE).unwrap().parse::<usize>().unwrap();
    let controller = FaultController::default();
    controller
        .arm_pause(
            FaultPoint::RECONCILE_MUTATIONS[index],
            occurrence,
            std::env::var_os(MARKER).unwrap().into(),
            b"paused".to_vec(),
        )
        .unwrap();
    let scratch = injected_root(Path::new(&path), controller);
    scratch
        .reconcile(&SharedMemoryBudget::new(1024 * 1024))
        .unwrap();
    std::process::exit(91)
}

#[test]
fn signals_during_member_marker_and_sync_boundaries_are_restartable() {
    if std::env::var_os(CHILD).is_some() {
        child();
    }
    for (index, point) in FaultPoint::RECONCILE_MUTATIONS.iter().enumerate() {
        let occurrences: &[usize] = if matches!(
            point,
            FaultPoint::BeforeReconcileMemberRemove | FaultPoint::ReconcileMemberRemoved
        ) {
            &[1, 65, 130]
        } else {
            &[1]
        };
        for &occurrence in occurrences {
            for signal in [ChildSignal::Terminate, ChildSignal::Kill] {
                let root = persistent_root(".cognivium-sort-member-signals-");
                let scratch = root.path().join("scratch");
                fs::create_dir(&scratch).unwrap();
                leave_members(&scratch);
                // The scratch fixture creator expects only its private workspace;
                // the unrelated file is installed after creation.
                fs::write(scratch.join("foreign"), b"keep").unwrap();
                let marker = root.path().join("pause");
                let mut child = ChildGuard(Command::new(std::env::current_exe().unwrap())
                    .arg("--exact").arg("member_cleanup::signals_during_member_marker_and_sync_boundaries_are_restartable")
                    .arg("--nocapture").env(CHILD, "signal").env(ROOT, &scratch).env(INDEX, index.to_string())
                    .env(OCCURRENCE, occurrence.to_string()).env(MARKER, &marker)
                    .stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
                wait_for_pause_marker(&mut child, &marker).unwrap();
                let status = signal_and_wait(&mut child, signal).unwrap();
                assert_eq!(
                    status.signal(),
                    Some(match signal {
                        ChildSignal::Terminate => 15,
                        ChildSignal::Kill => 9,
                    })
                );
                drop(child);
                let memory = SharedMemoryBudget::new(1024 * 1024);
                root_scratch(&scratch).reconcile(&memory).unwrap();
                assert_eq!(memory.usage().used, 0);
                assert_eq!(fs::read(scratch.join("foreign")).unwrap(), b"keep");
                assert_eq!(fs::read_dir(&scratch).unwrap().count(), 1);
                // Retry real sorting without replacing or deleting the foreign file.
                assert_eq!(execute_sort(&root_scratch(&scratch)).unwrap().len(), 3);
                assert_eq!(fs::read(scratch.join("foreign")).unwrap(), b"keep");
            }
        }
    }
}

fn root_scratch(path: &Path) -> ScratchRoot {
    super::root(path)
}
