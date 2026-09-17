#![cfg(feature = "fault-injection")]
//! Native producer/consumer fixture for Generation V2 and progressive scrub state.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_integrity_tree::{AlgorithmKey, MINIMUM_LEAF_BYTES, TreeLimits};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_replication_local::{
    GenerationBuildFile, GenerationIntegrityPolicy, GenerationIntegrityRuntime,
    GenerationScrubConfig, LocalGenerationReader, LocalGenerationStore, LocalReceiverControl,
    LocalReplicationConfig, RECEIVER_CONTROL_PATH,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_testkit::benchmark::{report_from_env, write_report};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const BUNDLE_ENV: &str = "COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE";
const RECEIPT_ENV: &str = "COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_RECEIPT";
const SOURCE_ARCH_ENV: &str = "COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_SOURCE_ARCH";
const ROOT_DIRECTORY: &str = "generation-root";
const CONTROL_FILE: &str = "control.json";
const PAYLOAD_PATH: &str = "database/PAYLOAD.bin";
const LOCK_PATH: &str = "database/LOCK";
const FORMAT_PATH: &str = "database/FORMAT";
const CURSOR_PATH: &str = "maintenance/scrub/SCRUB-CURSOR.json";
const MAX_CONTROL_BYTES: u64 = 2 * 1024 * 1024;
const MAXIMUM_CONSUMER_BATCHES: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InterchangeControl {
    schema_version: u16,
    producer_architecture: String,
    source_revision: String,
    recipe: String,
    fixture_tree_digest: Digest,
    generation_name: String,
    generation_digest: Digest,
    cursor_revision: u64,
    cursor_file_ordinal: u64,
    cursor_relative_path: String,
    cursor_next_leaf: u64,
}

#[test]
#[ignore = "run on each native architecture, copy bundle, then consume on the opposite architecture"]
fn produce_native_generation_scrub_fixture() {
    let bundle = new_absolute_path(BUNDLE_ENV);
    assert_clean_source();
    produce_bundle(
        &bundle,
        &native_architecture(),
        &command("git", &["rev-parse", "HEAD"]),
    )
    .unwrap();
}

#[test]
#[ignore = "consume a copied generation-scrub bundle on the opposite native architecture"]
fn consume_native_generation_scrub_fixture() {
    let bundle = existing_absolute_directory(BUNDLE_ENV);
    let expected_source = std::env::var(SOURCE_ARCH_ENV).unwrap();
    let consumer = native_architecture();
    assert_clean_source();
    let revision = command("git", &["rev-parse", "HEAD"]);
    validate_architecture(&expected_source).unwrap();
    assert_ne!(expected_source, consumer, "consumer must be opposite");
    assert_eq!(
        read_control(&bundle.join(CONTROL_FILE))
            .unwrap()
            .producer_architecture,
        expected_source,
        "downloaded producer identity differs from the workflow direction"
    );
    let mut receipt = consume_bundle(&bundle, &consumer, &revision, true).unwrap();
    assert_eq!(receipt["producer_architecture"], expected_source);
    let (file, environment) = report_from_env(RECEIPT_ENV).unwrap();
    receipt["consumer_environment"] = environment;
    write_report(file, &receipt).unwrap();
}

#[test]
fn generation_sidecar_and_cursor_resume_round_trip() {
    let temporary = persistent_test_directory();
    let bundle = temporary.path().join("bundle");
    let revision = "a".repeat(40);
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    let receipt = consume_bundle(&bundle, "arm64", &revision, true).unwrap();
    assert_eq!(receipt["producer_cursor_next_leaf"], 1);
    assert_eq!(receipt["first_resumed_leaf"], 1);
    assert_eq!(receipt["first_resumed_end_leaf"], 2);
    assert_eq!(receipt["cycle_completed"], true);
    assert_eq!(receipt["status"], "generation_scrub_consumed");
}

#[test]
fn same_architecture_tree_damage_and_cursor_damage_fail_closed() {
    let revision = "b".repeat(40);

    let same = persistent_test_directory();
    let bundle = same.path().join("same");
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    assert!(consume_bundle(&bundle, "x86-64", &revision, true).is_err());

    let payload_damage = persistent_test_directory();
    let bundle = payload_damage.path().join("payload-damage");
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    let control = read_control(&bundle.join(CONTROL_FILE)).unwrap();
    let generation = bundle
        .join(ROOT_DIRECTORY)
        .join("generations")
        .join(&control.generation_name);
    cognivium_testkit::corrupt_byte(&generation.join(PAYLOAD_PATH), 0).unwrap();
    assert!(consume_bundle(&bundle, "arm64", &revision, true).is_err());

    let cursor_damage = persistent_test_directory();
    let bundle = cursor_damage.path().join("cursor-damage");
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    fs::write(bundle.join(ROOT_DIRECTORY).join(CURSOR_PATH), b"{}\n").unwrap();
    let mut control = read_control(&bundle.join(CONTROL_FILE)).unwrap();
    control.fixture_tree_digest = digest_tree(&bundle.join(ROOT_DIRECTORY)).unwrap();
    replace_json_for_test(&bundle.join(CONTROL_FILE), &control).unwrap();
    assert!(consume_bundle(&bundle, "arm64", &revision, true).is_err());

    let control_damage = persistent_test_directory();
    let bundle = control_damage.path().join("control-damage");
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    fs::write(bundle.join(CONTROL_FILE), b"{}\n").unwrap();
    assert!(consume_bundle(&bundle, "arm64", &revision, true).is_err());

    let extra_entry = persistent_test_directory();
    let bundle = extra_entry.path().join("extra-entry");
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    fs::write(
        bundle.join(ROOT_DIRECTORY).join("unexpected-file"),
        b"unexpected",
    )
    .unwrap();
    assert!(consume_bundle(&bundle, "arm64", &revision, true).is_err());
}

#[cfg(unix)]
#[test]
fn symbolic_bundle_entry_fails_before_product_open() {
    let temporary = persistent_test_directory();
    let bundle = temporary.path().join("linked");
    let revision = "c".repeat(40);
    produce_bundle(&bundle, "x86-64", &revision).unwrap();
    std::os::unix::fs::symlink(
        bundle.join(CONTROL_FILE),
        bundle.join(ROOT_DIRECTORY).join("unexpected-link"),
    )
    .unwrap();
    assert!(consume_bundle(&bundle, "arm64", &revision, true).is_err());
}

fn produce_bundle(bundle: &Path, architecture: &str, source_revision: &str) -> io::Result<()> {
    if bundle.exists() {
        return Err(invalid("generation scrub bundle must be new"));
    }
    validate_architecture(architecture)?;
    validate_revision(source_revision)?;
    fs::create_dir(bundle)?;
    sync_parent(bundle)?;
    let root = bundle.join(ROOT_DIRECTORY);
    let governor = governor()?;
    let runtime = integrity_runtime()?;
    let config = local_config();
    let mut store = LocalGenerationStore::initialize_with_integrity(
        &root,
        governor.clone(),
        config,
        runtime.clone(),
    )
    .map_err(stable_io)?;
    let mut staging = store.begin_staging().map_err(stable_io)?;
    fs::create_dir(staging.database_path())?;
    fs::write(staging.path().join(LOCK_PATH), b"")?;
    fs::write(
        staging.path().join(FORMAT_PATH),
        b"portable-generation-format-v1\n",
    )?;
    let state = ReplicationReceiverState::from_seed(seed()).map_err(stable_io)?;
    let receiver = LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        state.clone(),
    )
    .map_err(stable_io)?;
    let receiver_file = receiver.backup_file().map_err(stable_io)?;
    drop(receiver);
    let payload = deterministic_payload();
    fs::write(staging.path().join(PAYLOAD_PATH), &payload)?;
    let files = vec![
        GenerationBuildFile::new(
            RECEIVER_CONTROL_PATH,
            receiver_file.integrity.bytes,
            Some(receiver_file.integrity.digest),
        )
        .map_err(stable_io)?,
        GenerationBuildFile::new(FORMAT_PATH, 30, None).map_err(stable_io)?,
        GenerationBuildFile::new(LOCK_PATH, 0, None).map_err(stable_io)?,
        GenerationBuildFile::new(PAYLOAD_PATH, payload.len() as u64, None).map_err(stable_io)?,
    ];
    let policy = GenerationIntegrityPolicy::merkle_v1(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
        1,
        64 * 1024 * 1024,
    )
    .map_err(stable_io)?;
    let (manifest, _) = store
        .prepare_v2_manifest(&mut staging, None, state, files, policy)
        .map_err(stable_io)?;
    let installed = store.publish(staging, &manifest).map_err(stable_io)?;
    drop(store);

    let reader = Arc::new(
        LocalGenerationReader::open_with_integrity(&root, governor, config, runtime)
            .map_err(stable_io)?,
    );
    let current = reader
        .current()
        .map_err(stable_io)?
        .ok_or_else(|| invalid("produced generation is absent"))?;
    if current.manifest.generation_digest != installed.manifest.generation_digest {
        return Err(invalid("produced current generation differs"));
    }
    let mut session = reader
        .begin_progressive_scrub(
            &manifest.generation_name().map_err(stable_io)?,
            &manifest.generation_digest,
            scrub_config(),
            SharedMemoryBudget::new(1024 * 1024),
        )
        .map_err(stable_io)?;
    let mut payload_receipt = None;
    for _ in 0..MAXIMUM_CONSUMER_BATCHES {
        let receipt = session
            .run_batch(Deadline::after(Duration::from_secs(30)))
            .map_err(stable_io)?;
        if receipt.relative_path == PAYLOAD_PATH
            && receipt.first_leaf == Some(0)
            && receipt.end_leaf == Some(1)
        {
            payload_receipt = Some(receipt);
            break;
        }
    }
    let payload_receipt = payload_receipt
        .ok_or_else(|| invalid("producer did not persist the first payload leaf"))?;
    drop(session);
    drop(reader);

    let cursor = read_cursor_value(&root.join(CURSOR_PATH))?;
    let control = InterchangeControl {
        schema_version: 1,
        producer_architecture: architecture.into(),
        source_revision: source_revision.into(),
        recipe: "generation-v2-merkle-progressive-scrub-v1".into(),
        fixture_tree_digest: digest_tree(&root)?,
        generation_name: manifest.generation_name().map_err(stable_io)?,
        generation_digest: manifest.generation_digest,
        cursor_revision: cursor_u64(&cursor, "revision")?,
        cursor_file_ordinal: cursor_u64(&cursor, "file_ordinal")?,
        cursor_relative_path: cursor_string(&cursor, "relative_path")?,
        cursor_next_leaf: cursor_u64(&cursor, "next_leaf")?,
    };
    if control.cursor_revision != payload_receipt.cursor_revision
        || control.cursor_relative_path != PAYLOAD_PATH
        || control.cursor_next_leaf != 1
    {
        return Err(invalid(
            "producer cursor does not bind the first payload leaf",
        ));
    }
    write_new_json(&bundle.join(CONTROL_FILE), &control)?;
    File::open(bundle)?.sync_all()
}

fn consume_bundle(
    bundle: &Path,
    consumer_architecture: &str,
    consumer_revision: &str,
    require_opposite: bool,
) -> io::Result<Value> {
    validate_architecture(consumer_architecture)?;
    validate_revision(consumer_revision)?;
    let control = read_control(&bundle.join(CONTROL_FILE))?;
    if control.schema_version != 1
        || control.recipe != "generation-v2-merkle-progressive-scrub-v1"
        || control.source_revision != consumer_revision
    {
        return Err(invalid("generation scrub control identity differs"));
    }
    validate_architecture(&control.producer_architecture)?;
    if require_opposite && control.producer_architecture == consumer_architecture {
        return Err(invalid("producer and consumer architectures must differ"));
    }
    let root = bundle.join(ROOT_DIRECTORY);
    if digest_tree(&root)? != control.fixture_tree_digest {
        return Err(invalid("generation scrub fixture tree digest differs"));
    }
    let cursor = read_cursor_value(&root.join(CURSOR_PATH))?;
    validate_control_cursor(&control, &cursor)?;

    let governor = governor()?;
    let reader = Arc::new(
        LocalGenerationReader::open_with_integrity(
            &root,
            governor,
            local_config(),
            integrity_runtime()?,
        )
        .map_err(stable_io)?,
    );
    let current = reader
        .current()
        .map_err(stable_io)?
        .ok_or_else(|| invalid("generation scrub current is absent"))?;
    if current.manifest.generation_digest != control.generation_digest
        || current.manifest.generation_name().map_err(stable_io)? != control.generation_name
    {
        return Err(invalid("generation scrub current differs from control"));
    }
    let mut session = reader
        .begin_progressive_scrub(
            &control.generation_name,
            &control.generation_digest,
            scrub_config(),
            SharedMemoryBudget::new(1024 * 1024),
        )
        .map_err(stable_io)?;
    let first = session
        .run_batch(Deadline::after(Duration::from_secs(30)))
        .map_err(stable_io)?;
    if first.relative_path != PAYLOAD_PATH
        || first.first_leaf != Some(1)
        || first.end_leaf != Some(2)
        || first.cursor_revision != control.cursor_revision + 1
    {
        return Err(invalid(
            "consumer did not resume the exact next payload leaf",
        ));
    }
    let mut final_receipt = first.clone();
    for _ in 1..MAXIMUM_CONSUMER_BATCHES {
        if final_receipt.cycle_completed {
            break;
        }
        final_receipt = session
            .run_batch(Deadline::after(Duration::from_secs(30)))
            .map_err(stable_io)?;
    }
    if !final_receipt.cycle_completed {
        return Err(invalid("consumer did not complete one scrub cycle"));
    }
    let final_revision = final_receipt.cursor_revision;
    drop(session);
    let resumed = reader
        .begin_progressive_scrub(
            &control.generation_name,
            &control.generation_digest,
            scrub_config(),
            SharedMemoryBudget::new(1024 * 1024),
        )
        .map_err(stable_io)?;
    let persisted = read_cursor_value(&root.join(CURSOR_PATH))?;
    if cursor_u64(&persisted, "revision")? != final_revision {
        return Err(invalid("consumer completion cursor did not reopen exactly"));
    }
    drop(resumed);
    Ok(json!({
        "schema_version": 1,
        "gate": "generation_scrub_native_artifact_consumption",
        "source_revision": control.source_revision,
        "producer_architecture": control.producer_architecture,
        "consumer_architecture": consumer_architecture,
        "input_fixture_tree_digest": control.fixture_tree_digest,
        "generation_digest": control.generation_digest,
        "producer_cursor_revision": control.cursor_revision,
        "producer_cursor_file_ordinal": control.cursor_file_ordinal,
        "producer_cursor_next_leaf": control.cursor_next_leaf,
        "first_resumed_leaf": first.first_leaf,
        "first_resumed_end_leaf": first.end_leaf,
        "completed_cursor_revision": final_revision,
        "cycle_completed": final_receipt.cycle_completed,
        "status": "generation_scrub_consumed"
    }))
}

fn validate_control_cursor(control: &InterchangeControl, cursor: &Value) -> io::Result<()> {
    let digest: Digest = serde_json::from_value(
        cursor
            .get("generation_digest")
            .cloned()
            .ok_or_else(|| invalid("cursor generation digest is absent"))?,
    )
    .map_err(invalid)?;
    if cursor_u64(cursor, "revision")? != control.cursor_revision
        || cursor_u64(cursor, "file_ordinal")? != control.cursor_file_ordinal
        || cursor_string(cursor, "relative_path")? != control.cursor_relative_path
        || cursor_u64(cursor, "next_leaf")? != control.cursor_next_leaf
        || digest != control.generation_digest
    {
        return Err(invalid("generation scrub cursor differs from control"));
    }
    Ok(())
}

fn local_config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn scrub_config() -> GenerationScrubConfig {
    GenerationScrubConfig {
        maximum_payload_bytes_per_batch: u64::from(MINIMUM_LEAF_BYTES),
        maximum_leaves_per_batch: 1,
        ..GenerationScrubConfig::default()
    }
}

fn governor() -> io::Result<DeviceIoGovernor> {
    DeviceIoGovernor::new(IoGovernorConfig::default()).map_err(stable_io)
}

fn integrity_runtime() -> io::Result<GenerationIntegrityRuntime> {
    GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(8 * 1024 * 1024),
        TreeLimits::default(),
    )
    .map_err(stable_io)
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("generation-scrub-interchange-lineage").unwrap(),
        source_id: SourceId::parse("generation-scrub-interchange-source").unwrap(),
        term: 1,
        base_commit_seq: 41,
        backup_manifest_digest: Digest::blake3(b"generation-scrub-interchange-seed"),
    }
}

fn deterministic_payload() -> Vec<u8> {
    let mut bytes = vec![0_u8; MINIMUM_LEAF_BYTES as usize * 3 + 17];
    let mut state = 0xc7b9_240d_e15a_638f_u64;
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    bytes
}

fn digest_tree(root: &Path) -> io::Result<Digest> {
    let metadata = fs::symlink_metadata(root)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(invalid("fixture root must be a real directory"));
    }
    let mut entries = Vec::new();
    collect_entries(root, root, &mut entries)?;
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-generation-scrub-fixture-tree-v1\0");
    for (relative, kind, bytes) in entries {
        let relative = relative
            .to_str()
            .ok_or_else(|| invalid("fixture path is not UTF-8"))?;
        hasher.update(&[kind]);
        hasher.update(&(relative.len() as u64).to_be_bytes());
        hasher.update(relative.as_bytes());
        hasher.update(&(bytes.len() as u64).to_be_bytes());
        hasher.update(&bytes);
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

fn collect_entries(
    root: &Path,
    directory: &Path,
    output: &mut Vec<(PathBuf, u8, Vec<u8>)>,
) -> io::Result<()> {
    let mut entries = fs::read_dir(directory)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let relative = path.strip_prefix(root).map_err(invalid)?.to_path_buf();
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.file_type().is_symlink() {
            return Err(invalid("fixture tree contains a symbolic link"));
        }
        if metadata.is_dir() {
            output.push((relative, b'd', Vec::new()));
            collect_entries(root, &path, output)?;
        } else if metadata.is_file() {
            output.push((relative, b'f', fs::read(path)?));
        } else {
            return Err(invalid("fixture tree contains a special entry"));
        }
    }
    Ok(())
}

fn read_cursor_value(path: &Path) -> io::Result<Value> {
    let bytes = read_bounded_regular(path, MAX_CONTROL_BYTES)?;
    serde_json::from_slice(&bytes).map_err(invalid)
}

fn read_control(path: &Path) -> io::Result<InterchangeControl> {
    serde_json::from_slice(&read_bounded_regular(path, MAX_CONTROL_BYTES)?).map_err(invalid)
}

fn read_bounded_regular(path: &Path, maximum: u64) -> io::Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() > maximum {
        return Err(invalid("interchange input must be a bounded regular file"));
    }
    fs::read(path)
}

fn cursor_u64(cursor: &Value, field: &str) -> io::Result<u64> {
    cursor
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid(format!("cursor {field} is invalid")))
}

fn cursor_string(cursor: &Value, field: &str) -> io::Result<String> {
    cursor
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("cursor {field} is invalid")))
}

fn write_new_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(value).map_err(invalid)?;
    if bytes.len() as u64 > MAX_CONTROL_BYTES {
        return Err(invalid("interchange JSON exceeds its limit"));
    }
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    file.write_all(&bytes)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    File::open(path.parent().ok_or_else(|| invalid("JSON has no parent"))?)?.sync_all()
}

fn replace_json_for_test(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(value).map_err(invalid)?;
    fs::write(path, bytes)?;
    File::open(path)?.sync_all()?;
    File::open(path.parent().ok_or_else(|| invalid("JSON has no parent"))?)?.sync_all()
}

fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(
        path.parent()
            .ok_or_else(|| invalid("fixture path has no parent"))?,
    )?
    .sync_all()
}

fn native_architecture() -> String {
    let kernel = command("uname", &["-m"]);
    let rust_host = command("rustc", &["-vV"])
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .unwrap()
        .split('-')
        .next()
        .unwrap()
        .to_owned();
    let target = normalize_architecture(std::env::consts::ARCH).unwrap();
    let kernel = normalize_architecture(&kernel).unwrap();
    let rust_host = normalize_architecture(&rust_host).unwrap();
    assert_eq!(target, kernel, "fixture requires a native kernel");
    assert_eq!(target, rust_host, "fixture requires a native Rust host");
    target.into()
}

fn normalize_architecture(value: &str) -> Option<&'static str> {
    match value {
        "x86_64" | "amd64" => Some("x86-64"),
        "aarch64" | "arm64" => Some("arm64"),
        _ => None,
    }
}

fn validate_architecture(value: &str) -> io::Result<()> {
    matches!(value, "x86-64" | "arm64")
        .then_some(())
        .ok_or_else(|| invalid("unsupported architecture"))
}

fn validate_revision(value: &str) -> io::Result<()> {
    (value.len() == 40
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
    .then_some(())
    .ok_or_else(|| invalid("source revision is invalid"))
}

fn assert_clean_source() {
    assert!(
        command("git", &["status", "--porcelain"]).is_empty(),
        "native interchange requires a clean source revision"
    );
}

fn command(program: &str, args: &[&str]) -> String {
    let output = Command::new(program).args(args).output().unwrap();
    assert!(output.status.success(), "command failed: {program}");
    String::from_utf8(output.stdout).unwrap().trim().into()
}

fn new_absolute_path(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be absolute");
    assert!(!path.exists(), "{variable} must not exist");
    path
}

fn existing_absolute_directory(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be absolute");
    let metadata = fs::symlink_metadata(&path).unwrap();
    assert!(metadata.is_dir() && !metadata.file_type().is_symlink());
    path.canonicalize().unwrap()
}

fn persistent_test_directory() -> tempfile::TempDir {
    let parent = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&parent).unwrap();
    tempfile::tempdir_in(parent).unwrap()
}

fn stable_io(error: impl ToString) -> io::Error {
    io::Error::other(error.to_string())
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
