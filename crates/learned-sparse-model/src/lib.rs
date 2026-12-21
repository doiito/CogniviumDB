#![forbid(unsafe_code)]

//! Offline, digest-bound learned-sparse model bundle validation.

pub mod bge_m3;
mod pipeline;
mod splade;

pub use splade::{SpladePostprocessPlan, splade_max_log1p_relu};

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Component, Path};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::sparse::{
    SparseEmbeddingLimits, SparseModelIdentity, SparseOutputTransform,
};
use serde::{Deserialize, Serialize};

pub const MANIFEST_FILE: &str = "model-bundle.json";
pub const MODEL_BUNDLE_SCHEMA_VERSION: u16 = 2;
const HASH_BUFFER_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ModelBundleLimits {
    pub maximum_manifest_bytes: u64,
    pub maximum_file_bytes: u64,
    pub maximum_total_bytes: u64,
    pub maximum_files: u16,
}

impl Default for ModelBundleLimits {
    fn default() -> Self {
        Self {
            maximum_manifest_bytes: 256 * 1024,
            maximum_file_bytes: 4 * 1024 * 1024 * 1024,
            maximum_total_bytes: 6 * 1024 * 1024 * 1024,
            maximum_files: 16,
        }
    }
}

impl ModelBundleLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_manifest_bytes == 0
            || self.maximum_file_bytes == 0
            || self.maximum_total_bytes == 0
            || self.maximum_files < 3
        {
            return Err(bundle_error("model bundle limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ModelFileRole {
    Model,
    Tokenizer,
    Vocabulary,
    ModelConfig,
    TokenizerConfig,
    SpecialTokens,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ModelBundleFile {
    pub role: ModelFileRole,
    pub name: String,
    pub bytes: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OnnxSparseContract {
    pub input_ids: String,
    pub attention_mask: String,
    pub token_type_ids: Option<String>,
    pub output: String,
    pub output_rank: u8,
    pub minimum_opset: u16,
    pub maximum_opset: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseModelBundleManifest {
    pub schema_version: u16,
    pub identity: SparseModelIdentity,
    pub inference_limits: SparseEmbeddingLimits,
    pub onnx: OnnxSparseContract,
    pub files: Vec<ModelBundleFile>,
}

impl SparseModelBundleManifest {
    pub fn validate(&self, limits: ModelBundleLimits) -> Result<()> {
        self.validate_shape(limits)?;
        if pipeline::digest_validated(self) != self.identity.pipeline_digest {
            return Err(bundle_error(
                "sparse pipeline identity does not match the model bundle",
            ));
        }
        Ok(())
    }

    fn validate_shape(&self, limits: ModelBundleLimits) -> Result<()> {
        let limits = limits.validate()?;
        self.identity.validate()?;
        self.inference_limits
            .validate(self.identity.vocabulary_size)?;
        if self.schema_version != MODEL_BUNDLE_SCHEMA_VERSION
            || self.identity.output_transform != SparseOutputTransform::SpladeMaxLog1pRelu
            || self.files.len() < 3
            || self.files.len() > usize::from(limits.maximum_files)
        {
            return Err(bundle_error("model bundle manifest shape is invalid"));
        }
        validate_onnx_contract(&self.onnx)?;

        let mut names = BTreeSet::new();
        let mut roles = BTreeMap::new();
        let mut total_bytes = 0_u64;
        for file in &self.files {
            validate_member_name(&file.name)?;
            validate_digest(&file.digest)?;
            if file.bytes == 0 || file.bytes > limits.maximum_file_bytes {
                return Err(bundle_error("model bundle member size is invalid"));
            }
            total_bytes = total_bytes
                .checked_add(file.bytes)
                .ok_or_else(|| bundle_error("model bundle total size overflow"))?;
            if total_bytes > limits.maximum_total_bytes
                || !names.insert(file.name.as_str())
                || roles.insert(file.role, file).is_some()
            {
                return Err(bundle_error(
                    "model bundle files must have unique bounded names and roles",
                ));
            }
        }
        for role in [
            ModelFileRole::Model,
            ModelFileRole::Tokenizer,
            ModelFileRole::Vocabulary,
        ] {
            if !roles.contains_key(&role) {
                return Err(bundle_error("model bundle is missing a required member"));
            }
        }
        if roles[&ModelFileRole::Model].digest != self.identity.model_digest
            || roles[&ModelFileRole::Tokenizer].digest != self.identity.tokenizer_digest
            || roles[&ModelFileRole::Vocabulary].digest != self.identity.vocabulary_digest
        {
            return Err(bundle_error(
                "model identity digests do not match their bundle members",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct VerifiedModelFile {
    file: File,
    bytes: u64,
    digest: Digest,
}

#[derive(Debug)]
pub struct VerifiedSparseModelBundle {
    manifest: SparseModelBundleManifest,
    files: BTreeMap<ModelFileRole, VerifiedModelFile>,
}

impl VerifiedSparseModelBundle {
    pub fn manifest(&self) -> &SparseModelBundleManifest {
        &self.manifest
    }

    pub fn member_bytes(&self, role: ModelFileRole) -> Option<u64> {
        self.files.get(&role).map(|file| file.bytes)
    }

    pub fn member_digest(&self, role: ModelFileRole) -> Option<&Digest> {
        self.files.get(&role).map(|file| &file.digest)
    }

    /// Reads one already verified member through its retained file identity.
    /// The explicit bound prevents a caller from accidentally materializing a
    /// multi-gigabyte model without a separate memory admission decision.
    pub fn read_member(&self, role: ModelFileRole, maximum_bytes: u64) -> Result<Vec<u8>> {
        let member = self
            .files
            .get(&role)
            .ok_or_else(|| bundle_error("model bundle member is unavailable"))?;
        if member.bytes > maximum_bytes {
            return Err(bundle_error("model bundle member exceeds read limit"));
        }
        let length = usize::try_from(member.bytes)
            .map_err(|_| bundle_error("model bundle member exceeds this architecture"))?;
        let mut bytes = vec![0_u8; length];
        read_exact_at_start(&member.file, &mut bytes)?;
        if Digest::blake3(&bytes) != member.digest {
            return Err(bundle_error(
                "model bundle member changed after verification",
            ));
        }
        Ok(bytes)
    }

    /// Accounted form used by production runtime adapters. It preflights the
    /// complete logical read, charges actual positioned-read progress, checks
    /// the shared deadline between chunks and revalidates the retained inode.
    pub fn read_member_accounted(
        &self,
        role: ModelFileRole,
        maximum_bytes: u64,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<u8>> {
        let member = self
            .files
            .get(&role)
            .ok_or_else(|| bundle_error("model bundle member is unavailable"))?;
        if member.bytes > maximum_bytes {
            return Err(bundle_error("model bundle member exceeds read limit"));
        }
        budget.ensure_io(member.bytes)?;
        let length = usize::try_from(member.bytes)
            .map_err(|_| bundle_error("model bundle member exceeds this architecture"))?;
        let mut bytes = vec![0_u8; length];
        read_exact_at_start_accounted(&member.file, &mut bytes, budget)?;
        if Digest::blake3(&bytes) != member.digest {
            return Err(bundle_error(
                "model bundle member changed after verification",
            ));
        }
        Ok(bytes)
    }
}

pub fn open_verified_bundle(
    root: &Path,
    limits: ModelBundleLimits,
    budget: &mut ResourceBudget,
) -> Result<VerifiedSparseModelBundle> {
    let limits = limits.validate()?;
    budget.check_deadline()?;
    if !root.is_absolute() || root.to_str().is_none() {
        return Err(bundle_error(
            "model bundle root must be an absolute UTF-8 path",
        ));
    }
    let root_file = open_root_directory(root)?;
    let mut manifest_file = open_member(&root_file, MANIFEST_FILE)?;
    let manifest_metadata = manifest_file.metadata().map_err(map_io)?;
    if !manifest_metadata.is_file() || manifest_metadata.len() > limits.maximum_manifest_bytes {
        return Err(bundle_error("model bundle manifest is not a bounded file"));
    }
    budget.consume_io(manifest_metadata.len())?;
    let manifest_capacity = usize::try_from(manifest_metadata.len())
        .map_err(|_| bundle_error("model bundle manifest exceeds this architecture"))?;
    let mut manifest_bytes = Vec::with_capacity(manifest_capacity);
    manifest_file
        .by_ref()
        .take(limits.maximum_manifest_bytes + 1)
        .read_to_end(&mut manifest_bytes)
        .map_err(map_io)?;
    if manifest_bytes.len() as u64 != manifest_metadata.len() {
        return Err(bundle_error("model bundle manifest changed while reading"));
    }
    let manifest: SparseModelBundleManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|value| bundle_error(format!("invalid model bundle manifest: {value}")))?;
    manifest.validate(limits)?;

    let mut files = BTreeMap::new();
    for expected in &manifest.files {
        budget.check_deadline()?;
        let mut file = open_member(&root_file, &expected.name)?;
        let metadata = file.metadata().map_err(map_io)?;
        if !metadata.is_file() || metadata.len() != expected.bytes {
            return Err(bundle_error("model bundle member shape changed"));
        }
        let digest = hash_exact(&mut file, expected.bytes, budget)?;
        if digest != expected.digest {
            return Err(bundle_error("model bundle member digest mismatch"));
        }
        file.seek(SeekFrom::Start(0)).map_err(map_io)?;
        files.insert(
            expected.role,
            VerifiedModelFile {
                file,
                bytes: expected.bytes,
                digest,
            },
        );
    }
    Ok(VerifiedSparseModelBundle { manifest, files })
}

fn validate_onnx_contract(contract: &OnnxSparseContract) -> Result<()> {
    for name in [
        Some(contract.input_ids.as_str()),
        Some(contract.attention_mask.as_str()),
        contract.token_type_ids.as_deref(),
        Some(contract.output.as_str()),
    ]
    .into_iter()
    .flatten()
    {
        if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
            return Err(bundle_error("ONNX tensor name is invalid"));
        }
    }
    if contract.output_rank != 3
        || contract.minimum_opset == 0
        || contract.maximum_opset < contract.minimum_opset
    {
        return Err(bundle_error("ONNX sparse tensor contract is invalid"));
    }
    Ok(())
}

fn validate_member_name(name: &str) -> Result<()> {
    let mut components = Path::new(name).components();
    if name.is_empty()
        || name.len() > 255
        || name == MANIFEST_FILE
        || !matches!(components.next(), Some(Component::Normal(_)))
        || components.next().is_some()
        || name.chars().any(char::is_control)
    {
        return Err(bundle_error(
            "model bundle member must be one plain relative UTF-8 filename",
        ));
    }
    Ok(())
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|value| value.is_ascii_hexdigit())
        || digest.value.bytes().any(|value| value.is_ascii_uppercase())
    {
        return Err(bundle_error("model bundle digest is not canonical BLAKE3"));
    }
    Ok(())
}

fn hash_exact(file: &mut File, expected_bytes: u64, budget: &mut ResourceBudget) -> Result<Digest> {
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0_u8; HASH_BUFFER_BYTES];
    let mut remaining = expected_bytes;
    while remaining != 0 {
        budget.check_deadline()?;
        let wanted = usize::try_from(remaining.min(buffer.len() as u64))
            .map_err(|_| bundle_error("model bundle read size overflow"))?;
        let read = file.read(&mut buffer[..wanted]).map_err(map_io)?;
        if read == 0 {
            return Err(bundle_error("model bundle member is truncated"));
        }
        budget.consume_io(read as u64)?;
        hasher.update(&buffer[..read]);
        remaining -= read as u64;
    }
    let mut trailing = [0_u8; 1];
    if file.read(&mut trailing).map_err(map_io)? != 0 {
        return Err(bundle_error("model bundle member grew while reading"));
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

#[cfg(unix)]
fn open_root_directory(path: &Path) -> Result<File> {
    let descriptor = rustix::fs::openat(
        rustix::fs::CWD,
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::DIRECTORY,
        rustix::fs::Mode::empty(),
    )
    .map_err(map_errno)?;
    Ok(File::from(descriptor))
}

#[cfg(not(unix))]
fn open_root_directory(path: &Path) -> Result<File> {
    File::open(path).map_err(map_io)
}

#[cfg(unix)]
fn open_member(root: &File, name: &str) -> Result<File> {
    validate_member_name_or_manifest(name)?;
    let descriptor = rustix::fs::openat(
        root,
        name,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )
    .map_err(map_errno)?;
    let file = File::from(descriptor);
    if !file.metadata().map_err(map_io)?.is_file() {
        return Err(bundle_error("model bundle member is not a regular file"));
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_member(_root: &File, _name: &str) -> Result<File> {
    Err(bundle_error(
        "secure model bundle open is unsupported on this platform",
    ))
}

fn validate_member_name_or_manifest(name: &str) -> Result<()> {
    if name == MANIFEST_FILE {
        Ok(())
    } else {
        validate_member_name(name)
    }
}

#[cfg(unix)]
fn read_exact_at_start(file: &File, bytes: &mut [u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;

    let mut offset = 0_usize;
    while offset < bytes.len() {
        let read = file
            .read_at(&mut bytes[offset..], offset as u64)
            .map_err(map_io)?;
        if read == 0 {
            return Err(bundle_error("verified model bundle member is truncated"));
        }
        offset += read;
    }
    Ok(())
}

#[cfg(unix)]
fn read_exact_at_start_accounted(
    file: &File,
    bytes: &mut [u8],
    budget: &mut ResourceBudget,
) -> Result<()> {
    use std::os::unix::fs::FileExt;

    let mut offset = 0_usize;
    while offset < bytes.len() {
        budget.check_deadline()?;
        let end = offset.saturating_add(HASH_BUFFER_BYTES).min(bytes.len());
        let read = file
            .read_at(&mut bytes[offset..end], offset as u64)
            .map_err(map_io)?;
        if read == 0 {
            return Err(bundle_error("verified model bundle member is truncated"));
        }
        budget.consume_io(read as u64)?;
        offset += read;
    }
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at_start(file: &File, bytes: &mut [u8]) -> Result<()> {
    let mut file = file.try_clone().map_err(map_io)?;
    file.seek(SeekFrom::Start(0)).map_err(map_io)?;
    file.read_exact(bytes).map_err(map_io)
}

#[cfg(not(unix))]
fn read_exact_at_start_accounted(
    file: &File,
    bytes: &mut [u8],
    budget: &mut ResourceBudget,
) -> Result<()> {
    let mut file = file.try_clone().map_err(map_io)?;
    file.seek(SeekFrom::Start(0)).map_err(map_io)?;
    let mut offset = 0_usize;
    while offset < bytes.len() {
        budget.check_deadline()?;
        let end = offset.saturating_add(HASH_BUFFER_BYTES).min(bytes.len());
        let read = file.read(&mut bytes[offset..end]).map_err(map_io)?;
        if read == 0 {
            return Err(bundle_error("verified model bundle member is truncated"));
        }
        budget.consume_io(read as u64)?;
        offset += read;
    }
    Ok(())
}

#[cfg(unix)]
fn map_errno(value: rustix::io::Errno) -> StableError {
    map_io(std::io::Error::from_raw_os_error(value.raw_os_error()))
}

fn map_io(value: std::io::Error) -> StableError {
    StableError::new("SPARSE_MODEL_IO", value.to_string())
}

fn bundle_error(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_MODEL_BUNDLE", message)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_index_api::FormatVersion;
    use cognivium_types::ProviderId;
    use tempfile::TempDir;

    use super::*;

    pub(crate) fn fixture(root: &Path) -> SparseModelBundleManifest {
        let values = [
            (ModelFileRole::Model, "model.onnx", b"onnx".as_slice()),
            (
                ModelFileRole::Tokenizer,
                "tokenizer.json",
                b"tokenizer".as_slice(),
            ),
            (
                ModelFileRole::Vocabulary,
                "vocabulary.txt",
                b"zero\none\n".as_slice(),
            ),
            (ModelFileRole::ModelConfig, "config.json", b"{}".as_slice()),
            (
                ModelFileRole::TokenizerConfig,
                "tokenizer_config.json",
                b"{}".as_slice(),
            ),
            (
                ModelFileRole::SpecialTokens,
                "special_tokens.json",
                b"{}".as_slice(),
            ),
        ];
        for (_, name, bytes) in values {
            fs::write(root.join(name), bytes).unwrap();
        }
        let files = values
            .into_iter()
            .map(|(role, name, bytes)| ModelBundleFile {
                role,
                name: name.into(),
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
            })
            .collect::<Vec<_>>();
        let manifest = SparseModelBundleManifest {
            schema_version: MODEL_BUNDLE_SCHEMA_VERSION,
            identity: SparseModelIdentity {
                provider_id: ProviderId::parse("builtin.sparse.splade").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                revision: "fixture".into(),
                model_digest: files[0].digest.clone(),
                tokenizer_digest: files[1].digest.clone(),
                vocabulary_digest: files[2].digest.clone(),
                pipeline_digest: Digest::blake3(b"fixture-pipeline"),
                vocabulary_size: 2,
                output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
            },
            inference_limits: SparseEmbeddingLimits {
                maximum_input_bytes: 4096,
                maximum_tokens: 128,
                maximum_batch_size: 8,
                maximum_non_zero: 2,
            },
            onnx: OnnxSparseContract {
                input_ids: "input_ids".into(),
                attention_mask: "attention_mask".into(),
                token_type_ids: Some("token_type_ids".into()),
                output: "logits".into(),
                output_rank: 3,
                minimum_opset: 14,
                maximum_opset: 18,
            },
            files,
        }
        .with_pipeline_digest(ModelBundleLimits::default())
        .unwrap();
        fs::write(
            root.join(MANIFEST_FILE),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        manifest
    }

    fn budget(bytes: u64) -> ResourceBudget {
        ResourceBudget::new(1, bytes, Deadline::after(Duration::from_secs(5)))
    }

    #[test]
    fn rejects_unbound_inference_limit_changes() {
        let directory = TempDir::new().unwrap();
        let mut manifest = fixture(directory.path());
        let original_identity = manifest.identity.clone();
        manifest.inference_limits.maximum_tokens -= 1;
        assert_eq!(manifest.identity, original_identity);
        assert!(manifest.validate(ModelBundleLimits::default()).is_err());
    }

    #[test]
    fn rejects_unbound_auxiliary_configuration_changes() {
        let directory = TempDir::new().unwrap();
        let manifest = fixture(directory.path());
        for role in [
            ModelFileRole::ModelConfig,
            ModelFileRole::TokenizerConfig,
            ModelFileRole::SpecialTokens,
        ] {
            let mut changed = manifest.clone();
            let file = changed
                .files
                .iter_mut()
                .find(|file| file.role == role)
                .unwrap();
            file.digest = Digest::blake3(b"changed configuration");
            assert_eq!(changed.identity, manifest.identity);
            assert!(
                changed.validate(ModelBundleLimits::default()).is_err(),
                "role {role:?}"
            );
        }
    }

    #[test]
    fn opens_digest_bound_bundle_and_retains_verified_identity() {
        let directory = TempDir::new().unwrap();
        let expected = fixture(directory.path());
        let mut verification_budget = budget(1024 * 1024);
        let bundle = open_verified_bundle(
            directory.path(),
            ModelBundleLimits::default(),
            &mut verification_budget,
        )
        .unwrap();
        assert_eq!(bundle.manifest(), &expected);
        assert_eq!(
            bundle.read_member(ModelFileRole::Model, 4).unwrap(),
            b"onnx"
        );
        let mut read_budget = budget(4);
        assert_eq!(
            bundle
                .read_member_accounted(ModelFileRole::Model, 4, &mut read_budget)
                .unwrap(),
            b"onnx"
        );
        assert_eq!(read_budget.remaining_io_bytes(), 0);
        assert_eq!(bundle.member_bytes(ModelFileRole::Vocabulary), Some(9));
    }

    #[test]
    fn rejects_tamper_traversal_and_insufficient_io_budget() {
        let directory = TempDir::new().unwrap();
        let mut manifest = fixture(directory.path());
        fs::write(directory.path().join("model.onnx"), b"evil").unwrap();
        let mut generous = budget(1024 * 1024);
        assert_eq!(
            open_verified_bundle(
                directory.path(),
                ModelBundleLimits::default(),
                &mut generous,
            )
            .unwrap_err()
            .code,
            "SPARSE_MODEL_BUNDLE"
        );

        manifest.files[0].name = "../model.onnx".into();
        assert_eq!(
            manifest
                .validate(ModelBundleLimits::default())
                .unwrap_err()
                .code,
            "SPARSE_MODEL_BUNDLE"
        );

        fixture(directory.path());
        let mut tiny = budget(1);
        assert_eq!(
            open_verified_bundle(directory.path(), ModelBundleLimits::default(), &mut tiny,)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_member() {
        use std::os::unix::fs::symlink;

        let directory = TempDir::new().unwrap();
        fixture(directory.path());
        fs::remove_file(directory.path().join("model.onnx")).unwrap();
        symlink("tokenizer.json", directory.path().join("model.onnx")).unwrap();
        let mut budget = budget(1024 * 1024);
        assert_eq!(
            open_verified_bundle(directory.path(), ModelBundleLimits::default(), &mut budget,)
                .unwrap_err()
                .code,
            "SPARSE_MODEL_IO"
        );
    }
}
