//! Owned real processes stop after actual root syscalls/authentication; neither
//! parser mocks nor ignored-child registration count as crash acceptance.
use super::root_upgrade_fixture::Fixture;
use super::tests::{FakeProvider, governor, replay_resources, resources};
use super::*;
use cognivium_common::database_format::{ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3};
use cognivium_resource_governor::DeviceIoOperationLimits;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Write},
    os::unix::process::ExitStatusExt,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::Duration,
};

const CHILD: &str = "engine::initialization::encrypted_bootstrap::root_upgrade_process_tests::original_root_process_child";
const CONTROL: &str = "COGNIVIUM_ROOT_UPGRADE_PROCESS_CONTROL";
const READY: &str = "ROOT_UPGRADE_PROCESS_READY ";
const UPGRADE: &[&str] = &[
    "checked",
    "created",
    "permissions",
    "written",
    "file_synced",
    "renamed",
    "directory_synced",
    "verified",
];
const REPAIR: &[&str] = &[
    "authenticated",
    "checked",
    "deleted",
    "directory_synced",
    "verified",
];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    kind: String,
    directory: PathBuf,
    head: u64,
    point: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ready {
    pid: u32,
    program: PathBuf,
    kind: String,
    point: String,
}

#[test]
#[ignore = "only the owning real-process parent may drive this entry"]
fn original_root_process_child() {
    let path = std::env::var_os(CONTROL).expect("owned process control path required");
    let case: Case = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert!(case.head <= 1);
    let known = match case.kind.as_str() {
        "upgrade" => UPGRADE,
        "repair" => REPAIR,
        _ => panic!("unknown root process kind"),
    };
    assert!(known.contains(&case.point.as_str()));
    let park = |point: &'static str| -> Result<()> {
        if point == case.point {
            let ready = Ready {
                pid: std::process::id(),
                program: std::env::current_exe().unwrap(),
                kind: case.kind.clone(),
                point: point.into(),
            };
            println!("\n{READY}{}", serde_json::to_string(&ready).unwrap());
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::park();
            }
        }
        Ok(())
    };
    let io = governor();
    let provider = Arc::new(FakeProvider::default());
    let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
    let config = DatabaseConfig::new(&case.directory);
    let original = resources(io.clone(), provider, root_upgrade_fixture::DATABASE_ID);
    let memory = MemoryConsolidationMemory::new_replay(parent.clone());
    // Repair hooks must run before normal writable startup can retire debt.
    if case.kind == "repair" {
        let (operation, _observer) = io
            .observe_operation(
                &SharedMemoryBudget::new(512),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 64 * 1024 * 1024,
                    maximum_metadata_operations: 4096,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        operation
            .run_with_inherited_deadline(None, || {
                Ok(super::upgrade_debt::repair_at_for_test(
                    &config, &original, &parent, case.head, park,
                ))
            })
            .unwrap()
            .unwrap();
    } else {
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            original,
            replay_resources(&config, &parent, &memory),
        )
        .unwrap();
        let runtime = replayed
            .into_database_runtime(
                EncryptedIndexRuntimeResources {
                    index_memory: &IndexMemoryRuntime::isolated(64 * 1024 * 1024),
                    metadata_memory: &SharedMemoryBudget::new(64 * 1024),
                    paged_vector: &PagedVectorResources::isolated(64 * 1024 * 1024),
                    paged_fulltext: &PagedFullTextResources::isolated(64 * 1024 * 1024),
                    learned_sparse: None,
                },
                SharedMemoryBudget::new(16 * 1024 * 1024),
            )
            .unwrap();
        assert_eq!(runtime.metrics_snapshot().unwrap().state_head, case.head);
        let (operation, _observer) = io
            .observe_operation(
                &SharedMemoryBudget::new(512),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 4096,
                    maximum_metadata_operations: 128,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let capture = operation
            .run_with_inherited_deadline(None, || {
                Ok(runtime.capture_root_upgrade(Deadline::unbounded()))
            })
            .unwrap()
            .unwrap();
        let fence = capture.complete_at_for_test(park).unwrap();
        runtime.require_root_upgrade_current(&fence).unwrap();
    }
    panic!("requested root process checkpoint was not reached");
}

struct OwnedProcess {
    child: Child,
    reader: Option<std::thread::JoinHandle<std::io::Result<()>>>,
}
impl Drop for OwnedProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn tree(directory: &Path) -> BTreeMap<String, String> {
    fn visit(root: &Path, path: &Path, out: &mut BTreeMap<String, String>) {
        for entry in fs::read_dir(path).unwrap() {
            let p = entry.unwrap().path();
            let meta = fs::symlink_metadata(&p).unwrap();
            if meta.is_dir() {
                visit(root, &p, out);
            } else if meta.is_file() {
                out.insert(
                    p.strip_prefix(root).unwrap().to_string_lossy().into_owned(),
                    blake3::hash(&fs::read(p).unwrap()).to_hex().to_string(),
                );
            } else {
                panic!("unexpected nonregular root process input");
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(directory, directory, &mut out);
    out
}

fn run(kind: &str, legacy: bool, head: u64, point: &str, signal: &str) {
    let fixture = Fixture::new(legacy);
    let input = crate::engine::tests::input();
    let original = (head == 1).then(|| {
        let seed = fixture
            .runtime
            .ingest("root-process", "process-seed", input.clone())
            .unwrap();
        assert_eq!(seed.commit_seq, 1);
        let observation = fixture
            .runtime
            .observation_snapshot("root-process", &seed.external_observation_id)
            .unwrap();
        (seed, serde_json::to_value(observation).unwrap())
    });
    let f = fixture.close();
    if kind == "repair" {
        fs::write(
            f.directory.join(".FORMAT.retention-v3.upgrade"),
            &ENCRYPTED_ROOT_V3[..25],
        )
        .unwrap();
    }
    let case = Case {
        kind: kind.into(),
        directory: f.directory.clone(),
        head,
        point: point.into(),
    };
    let control = f.directory.with_file_name("process-control.json");
    fs::write(&control, serde_json::to_vec(&case).unwrap()).unwrap();
    let stdout_log = f.directory.with_file_name("process.stdout");
    let stderr_log = f.directory.with_file_name("process.stderr");
    let program = std::env::current_exe().unwrap();
    let child = Command::new(&program)
        .args([
            "--exact",
            CHILD,
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CONTROL, &control)
        .stdout(Stdio::piped())
        .stderr(Stdio::from(fs::File::create(&stderr_log).unwrap()))
        .spawn()
        .unwrap();
    let mut process = OwnedProcess {
        child,
        reader: None,
    };
    let stdout = process.child.stdout.take().unwrap();
    let (send, receive) = mpsc::channel();
    let reader_log = stdout_log.clone();
    process.reader = Some(std::thread::spawn(move || {
        let mut log = fs::File::create(reader_log)?;
        for line in BufReader::new(stdout).lines() {
            let line = line?;
            writeln!(log, "{line}")?;
            if let Some(json) = line.strip_prefix(READY) {
                let ready = serde_json::from_str::<Ready>(json).map_err(std::io::Error::other)?;
                let _ = send.send(ready);
            }
        }
        Ok(())
    }));
    let ready = receive
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_else(|error| {
            panic!(
                "root process {kind}/{head}/{point}/{signal}: {error}; stderr={}",
                fs::read_to_string(&stderr_log).unwrap_or_default()
            )
        });
    assert_eq!(ready.pid, process.child.id());
    assert_eq!(ready.program, program);
    assert_eq!(ready.kind, kind);
    assert_eq!(ready.point, point);
    assert!(
        matches!(
            DatabaseLock::acquire(&f.directory, &f.io, IoContext::commit_recovery()),
            Err(Error::AlreadyOpen(_))
        ),
        "child lost original root lock"
    );
    let before = tree(&f.directory);
    let sent = Command::new("/bin/kill")
        .arg(format!("-{signal}"))
        .arg(process.child.id().to_string())
        .status()
        .unwrap();
    assert!(sent.success());
    let status = process.child.wait().unwrap();
    assert_eq!(status.signal(), Some(if signal == "TERM" { 15 } else { 9 }));
    process.reader.take().unwrap().join().unwrap().unwrap();
    let after = tree(&f.directory);
    assert_eq!(before, after, "termination mutated the paused tree");
    let temporary = f.directory.join(".FORMAT.retention-v3.upgrade");
    let format = fs::read(f.directory.join("FORMAT")).unwrap();
    if kind == "upgrade" {
        let visible = matches!(point, "renamed" | "directory_synced" | "verified");
        assert_eq!(
            format,
            if visible {
                ENCRYPTED_ROOT_V3
            } else {
                ENCRYPTED_ROOT_V2
            }
        );
        assert_eq!(temporary.exists(), !visible && point != "checked");
    } else {
        assert_eq!(
            temporary.exists(),
            matches!(point, "authenticated" | "checked")
        );
    }
    let readonly_before = tree(&f.directory);
    let config = f.config();
    let resources = f.resources();
    let memory = MemoryConsolidationMemory::new_replay(f.parent.clone());
    let readonly = EncryptedBootstrap::open_installed_read_only(
        &config,
        &resources,
        &replay_resources(&config, &f.parent, &memory),
        head,
    );
    assert_eq!(readonly.is_ok(), !temporary.exists());
    drop(readonly);
    assert_eq!(tree(&f.directory), readonly_before);
    let runtime = f.reopen().unwrap();
    let metrics = runtime.metrics_snapshot().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (head, head, head)
    );
    assert!(metrics.ready);
    assert!(!temporary.exists());
    assert_eq!(fs::read(f.directory.join("FORMAT")).unwrap(), format);
    if let Some((seed, observation)) = &original {
        let replay = runtime
            .ingest("root-process", "process-seed", input.clone())
            .unwrap();
        assert_eq!(replay.commit_seq, 1);
        assert!(replay.idempotent_replay);
        assert_eq!(replay.external_observation_id, seed.external_observation_id);
        assert_eq!(replay.claim_ids, seed.claim_ids);
        let actual = runtime
            .observation_snapshot("root-process", &seed.external_observation_id)
            .unwrap();
        assert_eq!(serde_json::to_value(actual).unwrap(), *observation);
    }
    let next = runtime
        .ingest("root-process", "after-crash", input)
        .unwrap();
    assert_eq!(next.commit_seq, head + 1);
    let final_tree = tree(&f.directory);
    if let Some(root) = std::env::var_os("COGNIVIUM_ROOT_PROCESS_EVIDENCE_DIR") {
        let root = PathBuf::from(root);
        fs::create_dir_all(&root).unwrap();
        let name = format!(
            "{kind}-f{}-h{head}-{point}-{signal}",
            if legacy { 2 } else { 3 }
        );
        let parent_record = std::env::var_os("COGNIVIUM_NATIVE_RECORDS")
            .and_then(|p| {
                fs::read(PathBuf::from(p).join(format!("{}.json", std::process::id()))).ok()
            })
            .map(|s| serde_json::from_slice::<serde_json::Value>(&s).unwrap())
            .expect("process evidence requires the actual Cargo runner program receipt");
        assert_eq!(
            parent_record["pid"].as_u64(),
            Some(u64::from(std::process::id()))
        );
        assert_eq!(
            parent_record["program"].as_str(),
            Some(program.to_str().unwrap())
        );
        let mut logs = BTreeMap::new();
        for (label, path) in [
            ("stdout", stdout_log),
            ("stderr", stderr_log),
            ("control", control),
        ] {
            let bytes = fs::read(path).unwrap();
            let output = root.join(format!("{name}.{label}"));
            assert!(!output.exists());
            fs::write(&output, &bytes).unwrap();
            logs.insert(
                label,
                serde_json::json!({"path":output,"bytes":bytes.len(),"blake3":blake3::hash(&bytes).to_hex().to_string()}),
            );
        }
        let record = serde_json::json!({"case":case,"ready":ready,"signal":signal,"exit_signal":status.signal(),"parent_program_record":parent_record,"logs":logs,"paused_tree":before,"terminated_tree":after,"recovered_tree":final_tree,"original_observation":original.as_ref().map(|(_, observation)| observation),"head_before":head,"head_after":head+1,"full_product_complete":false});
        let output = root.join(format!("{name}.json"));
        assert!(!output.exists());
        fs::write(output, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
    }
    drop(runtime);
    assert_eq!(f.parent.usage().used, 0);
}

#[test]
fn actual_upgrade_term_and_kill_at_every_persistent_boundary_recover_original_records() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for head in [0, 1] {
        for point in UPGRADE {
            for signal in ["TERM", "KILL"] {
                run("upgrade", true, head, point, signal);
            }
        }
    }
}

#[test]
fn actual_authenticated_cleanup_term_and_kill_preserve_legacy_and_current_roots() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for legacy in [true, false] {
        for head in [0, 1] {
            for point in REPAIR {
                for signal in ["TERM", "KILL"] {
                    run("repair", legacy, head, point, signal);
                }
            }
        }
    }
}
