//! Deterministic, bounded production of the six operational package fixtures.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_replication_api::{LineageId, MAX_REPLICATION_PAGE_BYTES, SourceId};
use cognivium_replication_local::{
    LocalPackageStore, LocalReplicationConfig, RawExportPlan, RawExportReceipt,
    ReplicationExportEncoding,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig, filesystem_capacity};
use cognivium_testkit::benchmark::command;
use cognivium_testkit::benchmark::replication_hdd_operational::{
    SelectionEvidence, read_selection,
};
use rustix::fs::RenameFlags;
use serde::Serialize;

use super::file_input::canonical_directory;
use super::input::load_operational_packages;
use super::report::{OperationalConfiguration, OperationalDataset, OperationalVariant};
use crate::{Error, Result};

const CASE_COUNT: u64 = 6;
const FRAME_HEADER_BYTES: u64 = 16;
const MAX_PACKAGE_MANIFEST_BYTES: u64 = 256 * 1024 * 1024;
const CAPACITY_EMERGENCY_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;
const FIXTURE_METADATA_RESERVE_BYTES: u64 = 64 * 1024 * 1024;
const MIN_DEADLINE_SECONDS: u64 = 60;
const MAX_DEADLINE_SECONDS: u64 = 24 * 60 * 60;

#[derive(Debug, Clone)]
pub struct PackageFixtureConfig {
    pub selection: PathBuf,
    pub workspace: PathBuf,
    pub output_root: PathBuf,
    pub deadline: Duration,
}

#[derive(Debug, Clone, Serialize)]
pub struct PackageFixtureReceipt {
    pub schema_version: u16,
    pub gate: &'static str,
    pub selection_digest: String,
    pub output_root: PathBuf,
    pub logical_package_bytes: u64,
    pub packages: Vec<GeneratedPackageReceipt>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GeneratedPackageReceipt {
    pub variant: &'static str,
    pub dataset: &'static str,
    pub page_bytes: u64,
    pub requested_codec: String,
    pub package_digest: String,
    pub decoded_bytes: u64,
    pub encoded_bytes: u64,
    pub pages: usize,
    pub compressed_pages: usize,
}

#[derive(Debug, Clone)]
struct FixturePlan {
    selection_digest: String,
    current: OperationalConfiguration,
    candidate: OperationalConfiguration,
    decoded_bytes: u64,
}

impl FixturePlan {
    fn from_selection(selection: &SelectionEvidence) -> Result<Self> {
        Ok(Self {
            selection_digest: selection.digest().into(),
            current: OperationalConfiguration::new(
                selection.current_page_bytes(),
                selection.current_requested_codec(),
            )?,
            candidate: OperationalConfiguration::new(
                selection.candidate_page_bytes(),
                selection.candidate_requested_codec(),
            )?,
            decoded_bytes: selection.decoded_package_bytes(),
        })
    }

    fn configuration(&self, variant: OperationalVariant) -> &OperationalConfiguration {
        match variant {
            OperationalVariant::Current => &self.current,
            OperationalVariant::Candidate => &self.candidate,
        }
    }
}

pub fn generate_package_fixture(config: PackageFixtureConfig) -> Result<PackageFixtureReceipt> {
    validate_config(&config)?;
    let selection = read_selection(&config.selection)?;
    generate_with_plan(
        config,
        FixturePlan::from_selection(&selection)?,
        Some(&selection),
    )
}

fn generate_with_plan(
    config: PackageFixtureConfig,
    plan: FixturePlan,
    selection: Option<&SelectionEvidence>,
) -> Result<PackageFixtureReceipt> {
    let workspace = persistent_directory(&config.workspace, "fixture workspace")?;
    let output_parent_path = config
        .output_root
        .parent()
        .ok_or_else(|| invalid("fixture output root has no parent"))?;
    let output_parent = persistent_directory(output_parent_path, "fixture output parent")?;
    require_same_mount(&workspace, &output_parent)?;
    require_absent(&config.output_root, "fixture output root")?;
    let output_name = config
        .output_root
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| invalid("fixture output name is not UTF-8"))?;

    let capacity = filesystem_capacity(&output_parent).map_err(stable_error)?;
    let requested_capacity = capacity_upper_bound(&plan)?;
    let capacity_governor =
        DeviceIoGovernor::new(IoGovernorConfig::default()).map_err(stable_error)?;
    let _capacity = capacity_governor
        .reserve_capacity(
            capacity.available_bytes,
            requested_capacity,
            CAPACITY_EMERGENCY_RESERVE_BYTES,
        )
        .map_err(stable_error)?;

    let suffix = uuid::Uuid::now_v7();
    let scratch = workspace.join(format!(".cognivium-hdd-fixture-{suffix}.scratch"));
    let final_stage = output_parent.join(format!(".{output_name}.{suffix}.next"));
    fs::create_dir(&scratch)?;
    let mut scratch_guard = DirectoryGuard::new(scratch.clone());
    fs::create_dir(&final_stage)?;
    let mut final_guard = DirectoryGuard::new(final_stage.clone());
    sync_directory(&workspace)?;
    sync_directory(&output_parent)?;

    let mut store_config = LocalReplicationConfig {
        max_manifest_bytes: MAX_PACKAGE_MANIFEST_BYTES,
        ..LocalReplicationConfig::default()
    };
    store_config.capacity_emergency_reserve_bytes = CAPACITY_EMERGENCY_RESERVE_BYTES;
    let store = LocalPackageStore::open(
        scratch.join("store"),
        DeviceIoGovernor::new(IoGovernorConfig::default()).map_err(stable_error)?,
        store_config,
    )
    .map_err(stable_error)?;
    let deadline = Deadline::after(config.deadline);
    let mut packages = Vec::with_capacity(CASE_COUNT as usize);
    let mut run_cases = Vec::with_capacity(CASE_COUNT as usize);
    let mut next_commit = 1_u64;
    for variant in OperationalVariant::ALL {
        for dataset in OperationalDataset::ALL {
            let configuration = plan.configuration(variant);
            let record_sizes =
                decoded_record_sizes(plan.decoded_bytes, configuration.page_bytes())?;
            let record_count = u64::try_from(record_sizes.len())
                .map_err(|_| invalid("fixture record count exceeds wire width"))?;
            let last_commit = next_commit
                .checked_add(record_count)
                .and_then(|value| value.checked_sub(1))
                .ok_or_else(|| invalid("fixture commit sequence overflows"))?;
            let maximum_pages = record_sizes.len();
            let encoding = encoding(configuration.requested_codec())?;
            let export_plan = RawExportPlan {
                lineage_id: LineageId::parse("cognivium-operational-hdd-fixture")
                    .map_err(stable_error)?,
                source_id: SourceId::parse(format!(
                    "fixture-{}-{}",
                    variant.name(),
                    dataset.name()
                ))
                .map_err(stable_error)?,
                term: 1,
                seed_digest: domain_digest(&plan.selection_digest, variant, dataset, b"seed"),
                first_commit_seq: next_commit,
                last_commit_seq: last_commit,
                previous_package_digest: domain_digest(
                    &plan.selection_digest,
                    variant,
                    dataset,
                    b"previous",
                ),
                target_page_bytes: u32::try_from(configuration.page_bytes())
                    .map_err(|_| invalid("fixture page target exceeds wire width"))?,
                maximum_pages,
                maximum_payload_bytes: plan.decoded_bytes,
            };
            let runtime = PageCodecRuntime::isolated_with_builtins();
            let export_memory = export_plan
                .memory_upper_bound_with_encoding(
                    store_config.max_manifest_bytes,
                    encoding,
                    &runtime,
                )
                .map_err(stable_error)?;
            let payload_memory = usize::try_from(configuration.page_bytes())
                .map_err(|_| invalid("fixture page target exceeds this platform"))?;
            let memory = SharedMemoryBudget::new(
                export_memory
                    .checked_add(payload_memory)
                    .ok_or_else(|| invalid("fixture memory bound overflows"))?,
            );
            let mut exporter = store
                .begin_export(export_plan, encoding, &memory, deadline)
                .map_err(stable_error)?;
            for (ordinal, decoded_size) in record_sizes.into_iter().enumerate() {
                deadline.check().map_err(stable_error)?;
                let commit_seq = next_commit
                    .checked_add(
                        u64::try_from(ordinal)
                            .map_err(|_| invalid("fixture ordinal exceeds wire width"))?,
                    )
                    .ok_or_else(|| invalid("fixture commit sequence overflows"))?;
                let payload_bytes = decoded_size
                    .checked_sub(FRAME_HEADER_BYTES)
                    .ok_or_else(|| invalid("fixture record is smaller than its frame header"))?;
                let payload_len = usize::try_from(payload_bytes)
                    .map_err(|_| invalid("fixture payload exceeds this platform"))?;
                let _payload_reservation = memory.reserve(payload_len).map_err(stable_error)?;
                let payload = deterministic_payload(
                    dataset,
                    payload_len,
                    &plan.selection_digest,
                    variant,
                    commit_seq,
                )?;
                exporter.push(commit_seq, &payload).map_err(stable_error)?;
            }
            let batch = exporter
                .finish(
                    RawExportReceipt::new(next_commit, last_commit, record_count)
                        .map_err(stable_error)?,
                )
                .map_err(stable_error)?;
            let verified = store.verify(&batch.package_digest).map_err(stable_error)?;
            if verified != batch || memory.usage().used != 0 {
                return Err(invalid(
                    "fixture package verification or memory conservation failed",
                ));
            }
            let case_name = format!("{}-{}", variant.name(), dataset.name());
            materialize_case(&store, &batch.package_digest, &final_stage.join(&case_name))?;
            let decoded_bytes = batch.pages.iter().try_fold(0_u64, |total, page| {
                total
                    .checked_add(u64::from(page.decoded_bytes))
                    .ok_or_else(|| invalid("fixture decoded byte count overflows"))
            })?;
            if decoded_bytes != plan.decoded_bytes {
                return Err(invalid("fixture decoded byte count is not exact"));
            }
            packages.push(GeneratedPackageReceipt {
                variant: variant.name(),
                dataset: dataset.name(),
                page_bytes: configuration.page_bytes(),
                requested_codec: configuration.requested_codec().into(),
                package_digest: batch.package_digest.value.clone(),
                decoded_bytes,
                encoded_bytes: batch.payload_bytes,
                pages: batch.pages.len(),
                compressed_pages: batch
                    .pages
                    .iter()
                    .filter(|page| page.codec != cognivium_replication_api::ReplicationCodec::Raw)
                    .count(),
            });
            run_cases.push(RunCase {
                variant: variant.name(),
                dataset: dataset.name(),
                directory: case_name,
            });
            next_commit = last_commit
                .checked_add(1)
                .ok_or_else(|| invalid("fixture commit sequence overflows"))?;
        }
    }
    let run_manifest = RunManifest {
        schema_version: 1,
        gate: "replication_hdd_operational_input",
        selection_digest: &plan.selection_digest,
        cases: run_cases,
    };
    write_json_create_new(&final_stage.join("run.json"), &run_manifest)?;
    sync_directory(&final_stage)?;
    if let Some(selection) = selection {
        load_operational_packages(&final_stage, final_stage.join("run.json"), selection)?;
    }

    scratch_guard.remove_and_disarm()?;
    sync_directory(&workspace)?;
    publish_directory(&output_parent, &final_stage, &config.output_root)?;
    final_guard.disarm();

    Ok(PackageFixtureReceipt {
        schema_version: 1,
        gate: "replication_hdd_package_fixture",
        selection_digest: plan.selection_digest,
        output_root: config.output_root,
        logical_package_bytes: plan.decoded_bytes,
        packages,
    })
}

fn validate_config(config: &PackageFixtureConfig) -> Result<()> {
    for (name, path) in [
        ("selection", &config.selection),
        ("workspace", &config.workspace),
        ("output root", &config.output_root),
    ] {
        if !path.is_absolute() || path.to_str().is_none() {
            return Err(invalid(&format!("{name} must be an absolute UTF-8 path")));
        }
    }
    if !(MIN_DEADLINE_SECONDS..=MAX_DEADLINE_SECONDS).contains(&config.deadline.as_secs()) {
        return Err(invalid("fixture deadline is outside hard bounds"));
    }
    Ok(())
}

fn persistent_directory(path: &Path, name: &str) -> Result<PathBuf> {
    let path = canonical_directory(path, name)?;
    if path.starts_with("/tmp") || path.starts_with("/dev/shm") {
        return Err(invalid(&format!("{name} is on volatile storage")));
    }
    let text = path
        .to_str()
        .ok_or_else(|| invalid(&format!("{name} is not UTF-8")))?;
    let filesystem = command("findmnt", &["-T", text, "-n", "-o", "FSTYPE"])?;
    if filesystem.is_empty() || matches!(filesystem.as_str(), "tmpfs" | "ramfs") {
        return Err(invalid(&format!("{name} filesystem is not persistent")));
    }
    Ok(path)
}

fn require_same_mount(left: &Path, right: &Path) -> Result<()> {
    let identity = |path: &Path| -> Result<String> {
        let text = path
            .to_str()
            .ok_or_else(|| invalid("fixture mount path is not UTF-8"))?;
        Ok(command("findmnt", &["-T", text, "-n", "-o", "MAJ:MIN"])?)
    };
    if identity(left)? != identity(right)? {
        return Err(invalid(
            "fixture workspace and output are on different mounts",
        ));
    }
    Ok(())
}

fn require_absent(path: &Path, name: &str) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(invalid(&format!("{name} already exists"))),
        Err(error) => Err(error.into()),
    }
}

fn capacity_upper_bound(plan: &FixturePlan) -> Result<u64> {
    let payload = plan
        .decoded_bytes
        .checked_mul(CASE_COUNT)
        .ok_or_else(|| invalid("fixture payload capacity overflows"))?;
    let pages = [plan.current.page_bytes(), plan.candidate.page_bytes()]
        .into_iter()
        .try_fold(0_u64, |total, page_bytes| {
            let per_package = plan.decoded_bytes.div_ceil(page_bytes).saturating_add(1);
            total
                .checked_add(per_package.saturating_mul(3))
                .ok_or_else(|| invalid("fixture page capacity overflows"))
        })?;
    payload
        .checked_add(
            pages
                .checked_mul(1024)
                .ok_or_else(|| invalid("fixture manifest capacity overflows"))?,
        )
        .and_then(|value| value.checked_add(FIXTURE_METADATA_RESERVE_BYTES))
        .ok_or_else(|| invalid("fixture capacity bound overflows"))
}

fn decoded_record_sizes(decoded_bytes: u64, page_bytes: u64) -> Result<Vec<u64>> {
    if !(16_384..=u64::from(MAX_REPLICATION_PAGE_BYTES)).contains(&page_bytes)
        || decoded_bytes < page_bytes
    {
        return Err(invalid("fixture decoded/page shape is outside hard bounds"));
    }
    let full = decoded_bytes / page_bytes;
    let remainder = decoded_bytes % page_bytes;
    let mut sizes = Vec::new();
    let capacity = usize::try_from(full.saturating_add(1))
        .map_err(|_| invalid("fixture record count exceeds this platform"))?;
    sizes
        .try_reserve_exact(capacity)
        .map_err(|_| invalid("fixture record directory allocation failed"))?;
    match remainder {
        0 => sizes.resize(capacity.saturating_sub(1), page_bytes),
        value if value >= FRAME_HEADER_BYTES => {
            sizes.resize(
                usize::try_from(full)
                    .map_err(|_| invalid("fixture record count exceeds this platform"))?,
                page_bytes,
            );
            sizes.push(value);
        }
        value => {
            if full == 0 {
                return Err(invalid("fixture tail cannot contain a frame header"));
            }
            sizes.resize(
                usize::try_from(full - 1)
                    .map_err(|_| invalid("fixture record count exceeds this platform"))?,
                page_bytes,
            );
            sizes.push(
                page_bytes
                    .checked_sub(FRAME_HEADER_BYTES - value)
                    .ok_or_else(|| invalid("fixture tail rebalance underflows"))?,
            );
            sizes.push(FRAME_HEADER_BYTES);
        }
    }
    if sizes.is_empty()
        || sizes
            .iter()
            .any(|size| *size < FRAME_HEADER_BYTES || *size > u64::from(MAX_REPLICATION_PAGE_BYTES))
        || sizes.iter().sum::<u64>() != decoded_bytes
    {
        return Err(invalid("fixture record partition is invalid"));
    }
    Ok(sizes)
}

fn encoding(name: &str) -> Result<ReplicationExportEncoding> {
    match name {
        "raw" => Ok(ReplicationExportEncoding::raw()),
        "adaptive_lz4_fast" => Ok(ReplicationExportEncoding::adaptive_lz4_fast()),
        "adaptive_zstd_level1" => Ok(ReplicationExportEncoding::adaptive_zstd_level1()),
        _ => Err(invalid("fixture codec is unsupported")),
    }
}

fn deterministic_payload(
    dataset: OperationalDataset,
    length: usize,
    selection_digest: &str,
    variant: OperationalVariant,
    commit_seq: u64,
) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(length)
        .map_err(|_| invalid("fixture payload allocation failed"))?;
    payload.resize(length, 0);
    let low_bytes = match dataset {
        OperationalDataset::LowEntropy => length,
        OperationalDataset::Mixed => length / 2,
        OperationalDataset::HighEntropy => 0,
    };
    for (index, byte) in payload[..low_bytes].iter_mut().enumerate() {
        *byte = (index % 17) as u8;
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium:hdd-fixture-entropy:v1\0");
    hasher.update(selection_digest.as_bytes());
    hasher.update(variant.name().as_bytes());
    hasher.update(dataset.name().as_bytes());
    hasher.update(&commit_seq.to_le_bytes());
    let digest = hasher.finalize();
    let mut seed = u64::from_le_bytes(
        digest.as_bytes()[..8]
            .try_into()
            .map_err(|_| invalid("fixture entropy seed is invalid"))?,
    );
    for chunk in payload[low_bytes..].chunks_mut(8) {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        chunk.copy_from_slice(&seed.to_le_bytes()[..chunk.len()]);
    }
    Ok(payload)
}

fn domain_digest(
    selection_digest: &str,
    variant: OperationalVariant,
    dataset: OperationalDataset,
    domain: &[u8],
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium:hdd-package-fixture:v1\0");
    hasher.update(domain);
    hasher.update(selection_digest.as_bytes());
    hasher.update(variant.name().as_bytes());
    hasher.update(dataset.name().as_bytes());
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn materialize_case(store: &LocalPackageStore, digest: &Digest, target: &Path) -> Result<()> {
    fs::create_dir(target)?;
    for file in store.backup_anchor(digest).map_err(stable_error)? {
        let name = file
            .source
            .file_name()
            .ok_or_else(|| invalid("fixture package member has no filename"))?;
        fs::hard_link(&file.source, target.join(name))?;
    }
    sync_directory(target)
}

fn write_json_create_new(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

fn publish_directory(parent: &Path, staging: &Path, output: &Path) -> Result<()> {
    let staging_name = staging
        .file_name()
        .ok_or_else(|| invalid("fixture staging directory has no filename"))?;
    let output_name = output
        .file_name()
        .ok_or_else(|| invalid("fixture output directory has no filename"))?;
    let directory = File::open(parent)?;
    #[cfg(target_os = "linux")]
    rustix::fs::renameat_with(
        &directory,
        staging_name,
        &directory,
        output_name,
        RenameFlags::NOREPLACE,
    )
    .map_err(io::Error::from)?;
    #[cfg(not(target_os = "linux"))]
    return Err(invalid("fixture publication requires Linux"));
    directory.sync_all()?;
    Ok(())
}

fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[derive(Debug, Serialize)]
struct RunManifest<'a> {
    schema_version: u16,
    gate: &'static str,
    selection_digest: &'a str,
    cases: Vec<RunCase>,
}

#[derive(Debug, Serialize)]
struct RunCase {
    variant: &'static str,
    dataset: &'static str,
    directory: String,
}

#[derive(Debug)]
struct DirectoryGuard {
    path: PathBuf,
    armed: bool,
}

impl DirectoryGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn remove_and_disarm(&mut self) -> Result<()> {
        fs::remove_dir_all(&self.path)?;
        self.armed = false;
        Ok(())
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DirectoryGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn stable_error(error: cognivium_common::StableError) -> Error {
    Error::CodedConflict {
        code: error.code,
        message: error.message,
    }
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_replication_api::{ReplicationBatch, ReplicationCodec};

    #[test]
    fn record_partition_is_exact_at_divisible_and_short_tail_boundaries() {
        assert_eq!(
            decoded_record_sizes(32_768, 16_384).unwrap(),
            vec![16_384; 2]
        );
        assert_eq!(
            decoded_record_sizes(16_384 + 15, 16_384).unwrap(),
            vec![16_383, 16]
        );
        assert_eq!(
            decoded_record_sizes(16_384 + 16, 16_384).unwrap(),
            vec![16_384, 16]
        );
        assert!(decoded_record_sizes(16_383, 16_384).is_err());
    }

    #[test]
    fn six_packages_are_deterministic_verified_and_atomically_published() {
        let root = tempfile::tempdir_in("target").unwrap();
        let workspace = root.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let plan = FixturePlan {
            selection_digest: "a".repeat(64),
            current: OperationalConfiguration::new(16_384, "raw").unwrap(),
            candidate: OperationalConfiguration::new(16_384, "adaptive_lz4_fast").unwrap(),
            decoded_bytes: 128 * 1024,
        };
        let first_output = root.path().join("first");
        let first = generate_with_plan(
            PackageFixtureConfig {
                selection: root.path().join("unused-selection"),
                workspace: workspace.clone(),
                output_root: first_output.clone(),
                deadline: Duration::from_secs(60),
            },
            plan.clone(),
            None,
        )
        .unwrap();
        assert_eq!(first.packages.len(), 6);
        assert_eq!(fs::read_dir(&first_output).unwrap().count(), 7);
        assert!(
            first
                .packages
                .iter()
                .all(|package| package.decoded_bytes == 128 * 1024)
        );
        assert!(
            first
                .packages
                .iter()
                .filter(
                    |package| package.variant == "candidate" && package.dataset != "high_entropy"
                )
                .all(|package| package.compressed_pages > 0)
        );

        let second = generate_with_plan(
            PackageFixtureConfig {
                selection: root.path().join("unused-selection"),
                workspace,
                output_root: root.path().join("second"),
                deadline: Duration::from_secs(60),
            },
            plan,
            None,
        )
        .unwrap();
        assert_eq!(
            first
                .packages
                .iter()
                .map(|package| &package.package_digest)
                .collect::<Vec<_>>(),
            second
                .packages
                .iter()
                .map(|package| &package.package_digest)
                .collect::<Vec<_>>()
        );
        assert!(
            generate_with_plan(
                PackageFixtureConfig {
                    selection: root.path().join("unused-selection"),
                    workspace: root.path().join("workspace"),
                    output_root: first_output,
                    deadline: Duration::from_secs(60),
                },
                FixturePlan {
                    selection_digest: "a".repeat(64),
                    current: OperationalConfiguration::new(16_384, "raw").unwrap(),
                    candidate: OperationalConfiguration::new(16_384, "adaptive_lz4_fast").unwrap(),
                    decoded_bytes: 128 * 1024,
                },
                None,
            )
            .is_err()
        );

        let manifest: ReplicationBatch = serde_json::from_slice(
            &fs::read(
                root.path()
                    .join("second/candidate-low_entropy/MANIFEST.json"),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(
            manifest
                .pages
                .iter()
                .any(|page| page.codec == ReplicationCodec::AdaptiveLz4Fast)
        );
    }
}
