//! Strict loading and binding of the six operational package fixtures.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Read, Take};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use cognivium_replication_api::{MAX_REPLICATION_PAGE_BYTES, ReplicationBatch, ReplicationCodec};
use cognivium_testkit::benchmark::replication_hdd_operational::SelectionEvidence;
use serde::Deserialize;

use super::matrix::OperationalPackageCase;
use super::report::{OperationalConfiguration, OperationalDataset, OperationalVariant};
use crate::{Error, Result};

const MAX_RUN_MANIFEST_BYTES: u64 = 2 * 1024 * 1024;
const MAX_PACKAGE_MANIFEST_BYTES: u64 = 256 * 1024 * 1024;
const PACKAGE_MANIFEST: &str = "MANIFEST.json";
const PACKAGE_PAYLOAD: &str = "PAYLOAD.bin";

#[derive(Debug)]
pub struct LoadedOperationalMatrix {
    cases: Vec<OperationalPackageCase>,
    logical_package_matrix_digest: String,
}

impl LoadedOperationalMatrix {
    pub fn into_parts(self) -> (Vec<OperationalPackageCase>, String) {
        (self.cases, self.logical_package_matrix_digest)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunManifestWire {
    schema_version: u16,
    gate: String,
    selection_digest: String,
    cases: Vec<RunCaseWire>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunCaseWire {
    variant: OperationalVariant,
    dataset: OperationalDataset,
    directory: String,
}

#[derive(Debug, Clone)]
struct SelectionContract {
    digest: String,
    current: OperationalConfiguration,
    candidate: OperationalConfiguration,
    decoded_package_bytes: u64,
}

impl SelectionContract {
    fn from_selection(selection: &SelectionEvidence) -> Result<Self> {
        Ok(Self {
            digest: selection.digest().into(),
            current: OperationalConfiguration::new(
                selection.current_page_bytes(),
                selection.current_requested_codec(),
            )?,
            candidate: OperationalConfiguration::new(
                selection.candidate_page_bytes(),
                selection.candidate_requested_codec(),
            )?,
            decoded_package_bytes: selection.decoded_package_bytes(),
        })
    }

    fn configuration(&self, variant: OperationalVariant) -> &OperationalConfiguration {
        match variant {
            OperationalVariant::Current => &self.current,
            OperationalVariant::Candidate => &self.candidate,
        }
    }
}

pub fn load_operational_packages(
    root: impl AsRef<Path>,
    run_manifest: impl AsRef<Path>,
    selection: &SelectionEvidence,
) -> Result<LoadedOperationalMatrix> {
    load_with_contract(
        root.as_ref(),
        run_manifest.as_ref(),
        &SelectionContract::from_selection(selection)?,
    )
}

fn load_with_contract(
    root: &Path,
    run_manifest: &Path,
    selection: &SelectionContract,
) -> Result<LoadedOperationalMatrix> {
    let root = canonical_directory(root, "operational package root")?;
    let run_manifest = canonical_member_file(&root, run_manifest, "operational run manifest")?;
    let wire: RunManifestWire = read_bounded_json(&run_manifest, MAX_RUN_MANIFEST_BYTES)?;
    if wire.schema_version != 1
        || wire.gate != "replication_hdd_operational_input"
        || wire.selection_digest != selection.digest
        || wire.cases.len() != OperationalVariant::ALL.len() * OperationalDataset::ALL.len()
    {
        return Err(invalid("operational run manifest identity is invalid"));
    }

    let mut declared = BTreeMap::new();
    for case in wire.cases {
        validate_relative_directory(&case.directory)?;
        let key = (case.variant, case.dataset);
        if declared.insert(key, case.directory).is_some() {
            return Err(invalid(
                "operational run manifest contains a duplicate case",
            ));
        }
    }
    let mut package_digests = BTreeSet::new();
    let mut loaded = Vec::with_capacity(declared.len());
    let mut matrix_digest = blake3::Hasher::new();
    matrix_digest.update(b"cognivium:replication-hdd-operational-packages:v1\0");
    for variant in OperationalVariant::ALL {
        for dataset in OperationalDataset::ALL {
            let relative = declared
                .get(&(variant, dataset))
                .ok_or_else(|| invalid("operational run manifest case matrix is incomplete"))?;
            let directory = canonical_member_directory(&root, &root.join(relative))?;
            validate_package_members(&directory)?;
            let manifest_path = directory.join(PACKAGE_MANIFEST);
            let payload_path = directory.join(PACKAGE_PAYLOAD);
            let batch: ReplicationBatch =
                read_bounded_json(&manifest_path, MAX_PACKAGE_MANIFEST_BYTES)?;
            batch.validate().map_err(stable_error)?;
            let configuration = selection.configuration(variant).clone();
            validate_batch_shape(
                &batch,
                &configuration,
                dataset,
                selection.decoded_package_bytes,
            )?;
            if !package_digests.insert(batch.package_digest.value.clone()) {
                return Err(invalid(
                    "operational package matrix reuses one package digest",
                ));
            }
            update_string(&mut matrix_digest, variant.name())?;
            update_string(&mut matrix_digest, dataset.name())?;
            matrix_digest.update(&configuration.page_bytes().to_le_bytes());
            update_string(&mut matrix_digest, configuration.requested_codec())?;
            matrix_digest.update(&selection.decoded_package_bytes.to_le_bytes());
            update_string(&mut matrix_digest, &batch.package_digest.value)?;
            update_string(&mut matrix_digest, &batch.payload_digest.value)?;
            loaded.push(OperationalPackageCase::open(
                variant,
                dataset,
                configuration,
                &directory,
                &payload_path,
                batch,
            )?);
        }
    }
    Ok(LoadedOperationalMatrix {
        cases: loaded,
        logical_package_matrix_digest: matrix_digest.finalize().to_hex().to_string(),
    })
}

fn validate_batch_shape(
    batch: &ReplicationBatch,
    configuration: &OperationalConfiguration,
    dataset: OperationalDataset,
    expected_decoded_bytes: u64,
) -> Result<()> {
    let decoded_bytes = batch.pages.iter().try_fold(0_u64, |total, page| {
        total
            .checked_add(u64::from(page.decoded_bytes))
            .ok_or_else(|| invalid("operational package decoded byte count overflows"))
    })?;
    if decoded_bytes != expected_decoded_bytes {
        return Err(invalid(
            "operational package decoded bytes differ from the selection",
        ));
    }
    let page_bytes = u32::try_from(configuration.page_bytes())
        .map_err(|_| invalid("selected page size exceeds the format domain"))?;
    if batch.pages.iter().any(|page| {
        page.decoded_bytes > page_bytes
            && (page.first_commit_seq != page.last_commit_seq
                || page.decoded_bytes > MAX_REPLICATION_PAGE_BYTES)
    }) {
        return Err(invalid(
            "operational package page exceeds the selected non-atomic page target",
        ));
    }
    let requested = configuration.requested_codec();
    let allowed = |codec| match requested {
        "raw" => codec == ReplicationCodec::Raw,
        "adaptive_lz4_fast" => {
            matches!(
                codec,
                ReplicationCodec::Raw | ReplicationCodec::AdaptiveLz4Fast
            )
        }
        "adaptive_zstd_level1" => {
            matches!(
                codec,
                ReplicationCodec::Raw | ReplicationCodec::AdaptiveZstdLevel1
            )
        }
        _ => false,
    };
    if batch.pages.iter().any(|page| !allowed(page.codec)) {
        return Err(invalid(
            "operational package page codec differs from the selected codec",
        ));
    }
    let expected_compressed = match requested {
        "adaptive_lz4_fast" => Some(ReplicationCodec::AdaptiveLz4Fast),
        "adaptive_zstd_level1" => Some(ReplicationCodec::AdaptiveZstdLevel1),
        _ => None,
    };
    if dataset != OperationalDataset::HighEntropy
        && expected_compressed
            .is_some_and(|codec| !batch.pages.iter().any(|page| page.codec == codec))
    {
        return Err(invalid(
            "compressible operational package contains no selected compressed page",
        ));
    }
    Ok(())
}

fn validate_package_members(directory: &Path) -> Result<()> {
    let mut names = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if names.len() == 2 {
            return Err(invalid("operational package directory has extra members"));
        }
        let file_type = entry.file_type()?;
        if file_type.is_symlink() || !file_type.is_file() {
            return Err(invalid(
                "operational package directory member is not a regular file",
            ));
        }
        names.push(
            entry
                .file_name()
                .into_string()
                .map_err(|_| invalid("operational package filename is not UTF-8"))?,
        );
    }
    names.sort();
    if names != [PACKAGE_MANIFEST, PACKAGE_PAYLOAD] {
        return Err(invalid(
            "operational package directory does not contain the exact package files",
        ));
    }
    Ok(())
}

fn canonical_directory(path: &Path, name: &str) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        return Err(invalid(&format!("{name} is not a regular directory")));
    }
    Ok(fs::canonicalize(path)?)
}

fn canonical_member_directory(root: &Path, path: &Path) -> Result<PathBuf> {
    let canonical = canonical_directory(path, "operational package directory")?;
    if canonical == root || !canonical.starts_with(root) {
        return Err(invalid("operational package directory escapes its root"));
    }
    Ok(canonical)
}

fn canonical_member_file(root: &Path, path: &Path, name: &str) -> Result<PathBuf> {
    let before = fs::symlink_metadata(path)?;
    if before.file_type().is_symlink() || !before.file_type().is_file() {
        return Err(invalid(&format!("{name} is not a regular file")));
    }
    let canonical = fs::canonicalize(path)?;
    if !canonical.starts_with(root) {
        return Err(invalid(&format!("{name} escapes its root")));
    }
    Ok(canonical)
}

fn validate_relative_directory(value: &str) -> Result<()> {
    let path = Path::new(value);
    if value.is_empty()
        || value.len() > 256
        || path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(invalid(
            "operational package directory is not a bounded relative path",
        ));
    }
    Ok(())
}

fn read_bounded_json<T: serde::de::DeserializeOwned>(path: &Path, maximum: u64) -> Result<T> {
    let before = fs::symlink_metadata(path)?;
    if before.file_type().is_symlink()
        || !before.file_type().is_file()
        || before.len() == 0
        || before.len() > maximum
    {
        return Err(invalid("bounded JSON input is not a valid regular file"));
    }
    let file = File::open(path)?;
    require_same_file(&before, &file.metadata()?)?;
    let capacity = usize::try_from(before.len())
        .map_err(|_| invalid("bounded JSON input exceeds this platform"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(capacity)
        .map_err(|_| invalid("bounded JSON input allocation failed"))?;
    let mut reader: Take<File> = file.take(maximum.saturating_add(1));
    reader.read_to_end(&mut bytes)?;
    if bytes.len() != capacity {
        return Err(invalid("bounded JSON input changed while it was read"));
    }
    serde_json::from_slice(&bytes).map_err(Error::from)
}

#[cfg(target_os = "linux")]
fn require_same_file(before: &fs::Metadata, opened: &fs::Metadata) -> Result<()> {
    if before.dev() != opened.dev() || before.ino() != opened.ino() {
        return Err(invalid("bounded JSON input changed while it was opened"));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn require_same_file(_before: &fs::Metadata, _opened: &fs::Metadata) -> Result<()> {
    Err(invalid("operational HDD input loading requires Linux"))
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) -> Result<()> {
    let length = u64::try_from(value.len())
        .map_err(|_| invalid("operational package identity exceeds this platform"))?;
    hasher.update(&length.to_le_bytes());
    hasher.update(value.as_bytes());
    Ok(())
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
    use cognivium_common::Digest;
    use cognivium_replication_api::{LineageId, REPLICATION_FORMAT_VERSION, SourceId};
    use cognivium_replication_local::{ReplicationRecord, encode_raw_page};
    use serde_json::json;

    #[test]
    fn six_package_manifest_loads_in_canonical_order_and_binds_digest() {
        let directory = tempfile::tempdir().unwrap();
        let (batch, payload) = fixture(1);
        let decoded = u64::from(batch.pages[0].decoded_bytes);
        let mut cases = Vec::new();
        let mut ordinal = 0_u64;
        for variant in OperationalVariant::ALL {
            for dataset in OperationalDataset::ALL {
                ordinal += 1;
                let name = format!("{}-{}", variant.name(), dataset.name());
                let package = directory.path().join(&name);
                fs::create_dir(&package).unwrap();
                let (batch, payload) = fixture(ordinal);
                fs::write(
                    package.join(PACKAGE_MANIFEST),
                    serde_json::to_vec(&batch).unwrap(),
                )
                .unwrap();
                fs::write(package.join(PACKAGE_PAYLOAD), payload).unwrap();
                cases.push(json!({
                    "variant":variant.name(),"dataset":dataset.name(),"directory":name
                }));
            }
        }
        drop(payload);
        let manifest = directory.path().join("run.json");
        fs::write(
            &manifest,
            serde_json::to_vec(&json!({
                "schema_version":1,"gate":"replication_hdd_operational_input",
                "selection_digest":"a".repeat(64),"cases":cases
            }))
            .unwrap(),
        )
        .unwrap();
        let contract = SelectionContract {
            digest: "a".repeat(64),
            current: OperationalConfiguration::new(65_536, "raw").unwrap(),
            candidate: OperationalConfiguration::new(65_536, "raw").unwrap(),
            decoded_package_bytes: decoded,
        };
        let loaded = load_with_contract(directory.path(), &manifest, &contract).unwrap();
        assert_eq!(loaded.cases.len(), 6);
        assert_eq!(loaded.logical_package_matrix_digest.len(), 64);

        let first_package = directory.path().join("current-low_entropy");
        let extra = first_package.join("unexpected");
        fs::write(&extra, b"not part of the immutable package").unwrap();
        assert!(matches!(
            load_with_contract(directory.path(), &manifest, &contract),
            Err(Error::InvalidInput(message)) if message.contains("extra members")
        ));
        fs::remove_file(&extra).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let payload_path = first_package.join(PACKAGE_PAYLOAD);
            let moved_payload = directory.path().join("moved-payload");
            fs::rename(&payload_path, &moved_payload).unwrap();
            symlink(&moved_payload, &payload_path).unwrap();
            assert!(matches!(
                load_with_contract(directory.path(), &manifest, &contract),
                Err(Error::InvalidInput(message)) if message.contains("not a regular file")
            ));
        }

        let mut wrong = batch;
        wrong.pages[0].codec = ReplicationCodec::AdaptiveLz4Fast;
        assert!(
            validate_batch_shape(
                &wrong,
                &contract.current,
                OperationalDataset::HighEntropy,
                decoded
            )
            .is_err()
        );
    }

    fn fixture(ordinal: u64) -> (ReplicationBatch, Vec<u8>) {
        let encoded = encode_raw_page(&[ReplicationRecord {
            commit_seq: ordinal,
            payload: format!("fixture-{ordinal}").into_bytes(),
        }])
        .unwrap();
        let payload = encoded.bytes;
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: LineageId::parse("hdd-input-lineage").unwrap(),
            source_id: SourceId::parse(format!("source-{ordinal}")).unwrap(),
            term: 1,
            seed_digest: Digest::blake3(b"seed"),
            first_commit_seq: ordinal,
            last_commit_seq: ordinal,
            record_count: 1,
            previous_package_digest: Digest::blake3(b"previous"),
            payload_bytes: payload.len() as u64,
            payload_digest: Digest::blake3(&payload),
            pages: vec![cognivium_replication_api::ReplicationPage {
                ordinal: 0,
                first_commit_seq: ordinal,
                last_commit_seq: ordinal,
                encoded_offset: 0,
                encoded_bytes: payload.len() as u32,
                decoded_bytes: payload.len() as u32,
                codec: ReplicationCodec::Raw,
                decoded_crc32: encoded.decoded_crc32,
            }],
            package_digest: Digest::blake3(b"placeholder"),
        };
        batch.package_digest = batch.canonical_digest();
        (batch, payload)
    }
}
