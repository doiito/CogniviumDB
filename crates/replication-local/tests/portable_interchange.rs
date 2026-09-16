#![cfg(feature = "fault-injection")]
//! Native producer/consumer fixture for package, payload and durable ledger interchange.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecKey, PageCodecRuntime};
use cognivium_replication_api::{
    LineageId, PackageSink, PackageWriter, REPLICATION_FORMAT_VERSION, ReplicationBatch,
    ReplicationCodec, ReplicationPage, SourceId,
};
use cognivium_replication_local::{
    LocalPackageStore, LocalReplicationConfig, ReplicationRecord, encode_raw_page,
    package_reader_memory_upper_bound, visit_verified_package,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_testkit::benchmark::{report_from_env, write_report};
use serde::{Deserialize, Serialize};
use serde_json::json;

const ROOT_ENV: &str = "COGNIVIUM_REPLICATION_INTERCHANGE_ROOT";
const CONTROL_ENV: &str = "COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL";
const RECEIPT_ENV: &str = "COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT";
const SOURCE_ARCH_ENV: &str = "COGNIVIUM_REPLICATION_INTERCHANGE_SOURCE_ARCH";
const PAGE_BYTES: usize = 64 * 1024;
const COMPLETE_PAGES: usize = 6;
const INTERRUPTED_PAGES: usize = 6;
const VERIFIED_PREFIX_PAGES: usize = 3;
const MAX_CONTROL_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InterchangeControl {
    schema_version: u16,
    producer_architecture: String,
    source_revision: String,
    recipe: String,
    fixture_tree_digest: Digest,
    complete: ReplicationBatch,
    interrupted: ReplicationBatch,
    verified_prefix_pages: u32,
}

#[test]
#[ignore = "run on each native architecture, copy fixture, then consume on the opposite architecture"]
fn produce_portable_replication_fixture() {
    let root = new_absolute_path(ROOT_ENV);
    let control = new_absolute_path(CONTROL_ENV);
    assert_clean_source();
    let source_revision = command("git", &["rev-parse", "HEAD"]);
    let architecture = native_architecture();
    produce_fixture(&root, &control, &architecture, &source_revision).unwrap();
}

#[test]
#[ignore = "consume a copied fixture produced on the opposite native architecture"]
fn consume_portable_replication_fixture() {
    let root = existing_absolute_path(ROOT_ENV);
    let control = existing_absolute_path(CONTROL_ENV);
    let expected_source = std::env::var(SOURCE_ARCH_ENV).unwrap();
    let consumer = native_architecture();
    assert_clean_source();
    let consumer_revision = command("git", &["rev-parse", "HEAD"]);
    assert_ne!(
        expected_source, consumer,
        "consumer must use the opposite architecture"
    );
    let receipt = new_absolute_path(RECEIPT_ENV);
    let result = consume_fixture(&root, &control, &consumer, true).unwrap();
    assert_eq!(result["producer_architecture"], expected_source);
    assert_eq!(result["source_revision"], consumer_revision);
    let (file, environment) = report_from_env(RECEIPT_ENV).unwrap();
    let mut result = result;
    result["consumer_environment"] = environment;
    write_report(file, &result).unwrap();
    assert!(receipt.is_file());
}

#[test]
fn package_payload_and_real_ledger_round_trip() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("fixture");
    let control = directory.path().join("control.json");
    produce_fixture(&root, &control, "x86-64", &"a".repeat(40)).unwrap();
    let receipt = consume_fixture(&root, &control, "arm64", true).unwrap();
    assert_eq!(receipt["verified_prefix_pages"], VERIFIED_PREFIX_PAGES);
    assert_eq!(
        receipt["resumed_pages"],
        INTERRUPTED_PAGES - VERIFIED_PREFIX_PAGES
    );
    assert_eq!(receipt["complete_records"], COMPLETE_PAGES);
    assert_eq!(receipt["interrupted_records"], INTERRUPTED_PAGES);
}

#[test]
fn copied_fixture_damage_and_symbolic_links_fail_before_consumption() {
    let damaged = tempfile::tempdir().unwrap();
    let root = damaged.path().join("fixture");
    let control = damaged.path().join("control.json");
    produce_fixture(&root, &control, "x86-64", &"a".repeat(40)).unwrap();
    let mut files = Vec::new();
    collect_files(&root, &root, &mut files).unwrap();
    files.sort();
    let victim = files
        .iter()
        .find(|relative| fs::metadata(root.join(relative)).unwrap().len() > 0)
        .unwrap();
    cognivium_testkit::corrupt_byte(&root.join(victim), 0).unwrap();
    assert!(consume_fixture(&root, &control, "arm64", true).is_err());

    let linked = tempfile::tempdir().unwrap();
    let root = linked.path().join("fixture");
    let control = linked.path().join("control.json");
    produce_fixture(&root, &control, "x86-64", &"a".repeat(40)).unwrap();
    std::os::unix::fs::symlink(&control, root.join("unexpected-link")).unwrap();
    assert!(consume_fixture(&root, &control, "arm64", true).is_err());
}

fn produce_fixture(
    root: &Path,
    control_path: &Path,
    architecture: &str,
    source_revision: &str,
) -> io::Result<()> {
    if root.exists() || control_path.exists() {
        return Err(invalid("fixture root and control must be new"));
    }
    validate_architecture(architecture)?;
    validate_revision(source_revision)?;
    let store = open_store(root)?;
    let complete = build_batch(1, COMPLETE_PAGES, Digest::blake3(b"interchange-anchor"));
    write_complete(&store, &complete)?;
    let interrupted = build_batch(
        1 + COMPLETE_PAGES as u64,
        INTERRUPTED_PAGES,
        complete.package_digest.clone(),
    );
    let mut writer = store.begin_resumable(&interrupted).map_err(stable_io)?;
    for page in &interrupted.pages[..VERIFIED_PREFIX_PAGES] {
        let bytes = materialize_page(page.first_commit_seq, page.ordinal as usize);
        writer.write_page(page, &bytes).map_err(stable_io)?;
    }
    drop(writer);
    drop(store);
    let fixture_tree_digest = digest_tree(root)?;
    let control = InterchangeControl {
        schema_version: 1,
        producer_architecture: architecture.into(),
        source_revision: source_revision.into(),
        recipe: "replication-interchange-v1-raw-lz4-zstd".into(),
        fixture_tree_digest,
        complete,
        interrupted,
        verified_prefix_pages: VERIFIED_PREFIX_PAGES as u32,
    };
    write_new_json(control_path, &control)
}

fn consume_fixture(
    root: &Path,
    control_path: &Path,
    consumer_architecture: &str,
    require_opposite: bool,
) -> io::Result<serde_json::Value> {
    validate_architecture(consumer_architecture)?;
    let control = read_control(control_path)?;
    validate_architecture(&control.producer_architecture)?;
    validate_revision(&control.source_revision)?;
    if require_opposite && control.producer_architecture == consumer_architecture {
        return Err(invalid(
            "fixture producer and consumer architectures must differ",
        ));
    }
    if control.recipe != "replication-interchange-v1-raw-lz4-zstd"
        || control.verified_prefix_pages as usize != VERIFIED_PREFIX_PAGES
        || digest_tree(root)? != control.fixture_tree_digest
    {
        return Err(invalid("fixture control or tree digest differs"));
    }
    let store = open_store(root)?;
    let complete = store
        .verify(&control.complete.package_digest)
        .map_err(stable_io)?;
    if complete != control.complete {
        return Err(invalid("complete manifest differs from control"));
    }
    let complete_records = visit_and_verify_records(&store, &complete)?;
    let mut writer = store
        .begin_resumable(&control.interrupted)
        .map_err(stable_io)?;
    if writer.verified_pages() != control.verified_prefix_pages {
        return Err(invalid("durable ledger prefix differs from control"));
    }
    let verified_prefix = writer.verified_pages() as usize;
    let mut resumed_bytes = 0_u64;
    for page in &control.interrupted.pages[verified_prefix..] {
        let bytes = materialize_page(page.first_commit_seq, page.ordinal as usize);
        resumed_bytes = resumed_bytes
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("resumed bytes overflow"))?;
        writer.write_page(page, &bytes).map_err(stable_io)?;
    }
    Box::new(writer).finish().map_err(stable_io)?;
    let interrupted = store
        .verify(&control.interrupted.package_digest)
        .map_err(stable_io)?;
    if interrupted != control.interrupted {
        return Err(invalid("resumed manifest differs from control"));
    }
    let interrupted_records = visit_and_verify_records(&store, &interrupted)?;
    Ok(json!({
        "schema_version":1,
        "gate":"replication_native_artifact_consumption",
        "source_revision":control.source_revision,
        "producer_architecture":control.producer_architecture,
        "consumer_architecture":consumer_architecture,
        "input_fixture_tree_digest":control.fixture_tree_digest,
        "complete_package_digest":complete.package_digest,
        "interrupted_package_digest":interrupted.package_digest,
        "verified_prefix_pages":verified_prefix,
        "resumed_pages":interrupted.pages.len() - verified_prefix,
        "resumed_encoded_bytes":resumed_bytes,
        "complete_records":complete_records,
        "interrupted_records":interrupted_records,
        "status":"consumed_and_resumed"
    }))
}

fn write_complete(store: &LocalPackageStore, batch: &ReplicationBatch) -> io::Result<()> {
    let mut writer = store.begin(batch).map_err(stable_io)?;
    for page in &batch.pages {
        writer
            .write_page(
                page,
                &materialize_page(page.first_commit_seq, page.ordinal as usize),
            )
            .map_err(stable_io)?;
    }
    writer.finish().map_err(stable_io)
}

fn visit_and_verify_records(
    store: &LocalPackageStore,
    batch: &ReplicationBatch,
) -> io::Result<u64> {
    let memory = SharedMemoryBudget::new(
        package_reader_memory_upper_bound(batch)
            .map_err(stable_io)?
            .checked_add(PAGE_BYTES)
            .ok_or_else(|| invalid("reader memory bound overflows"))?,
    );
    let mut ordinal = 0_usize;
    let receipt = visit_verified_package(
        store,
        batch,
        &memory,
        Deadline::after(Duration::from_secs(30)),
        |commit_seq, payload| {
            let expected = record_payload(commit_seq, ordinal);
            if payload != expected {
                return Err(cognivium_common::StableError::new(
                    "INTERCHANGE_RECORD_MISMATCH",
                    "decoded record differs from deterministic recipe",
                ));
            }
            ordinal += 1;
            Ok(())
        },
    )
    .map_err(stable_io)?;
    if ordinal as u64 != receipt.record_count || receipt.record_count != batch.record_count {
        return Err(invalid("record receipt differs from manifest"));
    }
    Ok(receipt.record_count)
}

fn build_batch(first_commit: u64, page_count: usize, previous: Digest) -> ReplicationBatch {
    let mut pages = Vec::with_capacity(page_count);
    let mut payload_hasher = blake3::Hasher::new();
    let mut offset = 0_u64;
    for ordinal in 0..page_count {
        let commit_seq = first_commit + ordinal as u64;
        let bytes = materialize_page(commit_seq, ordinal);
        let raw = encode_raw_page(&[ReplicationRecord {
            commit_seq,
            payload: record_payload(commit_seq, ordinal),
        }])
        .unwrap();
        let codec = recipe_codec(ordinal);
        payload_hasher.update(&bytes);
        pages.push(ReplicationPage {
            ordinal: ordinal as u32,
            first_commit_seq: commit_seq,
            last_commit_seq: commit_seq,
            encoded_offset: offset,
            encoded_bytes: bytes.len() as u32,
            decoded_bytes: raw.bytes.len() as u32,
            codec,
            decoded_crc32: raw.decoded_crc32,
        });
        offset += bytes.len() as u64;
    }
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("native-interchange-lineage").unwrap(),
        source_id: SourceId::parse("native-interchange-source").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"native-interchange-seed"),
        first_commit_seq: first_commit,
        last_commit_seq: first_commit + page_count as u64 - 1,
        record_count: page_count as u64,
        previous_package_digest: previous,
        payload_bytes: offset,
        payload_digest: Digest::from_blake3_bytes(*payload_hasher.finalize().as_bytes()),
        pages,
        package_digest: Digest::blake3(b"pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    batch
}

fn materialize_page(commit_seq: u64, ordinal: usize) -> Vec<u8> {
    let raw = encode_raw_page(&[ReplicationRecord {
        commit_seq,
        payload: record_payload(commit_seq, ordinal),
    }])
    .unwrap();
    let key = match recipe_codec(ordinal) {
        ReplicationCodec::Raw => return raw.bytes,
        ReplicationCodec::AdaptiveLz4Fast => PageCodecKey::lz4_fast(),
        ReplicationCodec::AdaptiveZstdLevel1 => PageCodecKey::zstd_level1(),
    };
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let bound = runtime
        .registry()
        .require(key)
        .unwrap()
        .maximum_encoded_bytes(raw.bytes.len())
        .unwrap();
    PageCodecEncoderPool::with_runtime(runtime)
        .encode(key, &raw.bytes, raw.bytes.len(), bound)
        .unwrap()
}

fn recipe_codec(ordinal: usize) -> ReplicationCodec {
    match ordinal % 3 {
        0 => ReplicationCodec::Raw,
        1 => ReplicationCodec::AdaptiveLz4Fast,
        _ => ReplicationCodec::AdaptiveZstdLevel1,
    }
}

fn record_payload(commit_seq: u64, ordinal: usize) -> Vec<u8> {
    let mut payload = vec![0_u8; PAGE_BYTES - 16];
    match ordinal % 3 {
        0 => fill_entropy(&mut payload, commit_seq),
        1 => payload
            .iter_mut()
            .enumerate()
            .for_each(|(index, byte)| *byte = (index % 17) as u8),
        _ => {
            let split = payload.len() / 2;
            payload[..split]
                .iter_mut()
                .enumerate()
                .for_each(|(index, byte)| *byte = (index % 17) as u8);
            fill_entropy(&mut payload[split..], commit_seq);
        }
    }
    payload
}

fn fill_entropy(output: &mut [u8], seed: u64) {
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in output.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
}

fn digest_tree(root: &Path) -> io::Result<Digest> {
    let mut files = Vec::new();
    collect_files(root, root, &mut files)?;
    files.sort();
    let mut hasher = blake3::Hasher::new();
    for relative in files {
        let path = root.join(&relative);
        hasher.update(relative.to_string_lossy().as_bytes());
        hasher.update(&fs::read(path)?);
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

fn collect_files(root: &Path, directory: &Path, output: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.file_type().is_symlink() {
            return Err(invalid("fixture tree contains a symbolic link"));
        }
        if metadata.is_dir() {
            collect_files(root, &entry.path(), output)?;
        } else if metadata.is_file() {
            output.push(entry.path().strip_prefix(root).unwrap().to_path_buf());
        } else {
            return Err(invalid("fixture tree contains a special file"));
        }
    }
    Ok(())
}

fn read_control(path: &Path) -> io::Result<InterchangeControl> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() > MAX_CONTROL_BYTES
    {
        return Err(invalid(
            "interchange control must be a bounded regular file",
        ));
    }
    serde_json::from_slice(&fs::read(path)?).map_err(invalid)
}

fn write_new_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(value).map_err(invalid)?;
    if bytes.len() as u64 > MAX_CONTROL_BYTES {
        return Err(invalid("interchange control exceeds its bound"));
    }
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    file.write_all(&bytes)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    File::open(
        path.parent()
            .ok_or_else(|| invalid("control has no parent"))?,
    )?
    .sync_all()
}

fn open_store(root: &Path) -> io::Result<LocalPackageStore> {
    LocalPackageStore::open(
        root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).map_err(stable_io)?,
        LocalReplicationConfig::default(),
    )
    .map_err(stable_io)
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
        "interchange producer requires a clean source revision"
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

fn existing_absolute_path(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var(variable).unwrap());
    assert!(path.is_absolute(), "{variable} must be absolute");
    let metadata = fs::symlink_metadata(&path).unwrap();
    assert!((metadata.is_dir() || metadata.is_file()) && !metadata.file_type().is_symlink());
    path.canonicalize().unwrap()
}

fn stable_io(error: impl ToString) -> io::Error {
    io::Error::other(error.to_string())
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
