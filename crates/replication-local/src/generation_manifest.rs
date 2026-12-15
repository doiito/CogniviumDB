use std::collections::BTreeSet;

use cognivium_common::{Digest, Result, stream_io::FileIntegrity};
use cognivium_integrity_tree::{TreeConfiguration, TreeEnvelope, TreeLimits, TreeShapePlan};
use cognivium_replication_api::ReplicationReceiverState;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _, ser::Error as _};

use crate::{corrupt, error};

pub const GENERATION_FORMAT_V1: u16 = 1;
pub const GENERATION_FORMAT_V2: u16 = 2;
pub const GENERATION_FORMAT_V3: u16 = 3;
pub const GENERATION_FORMAT_V4: u16 = 4;
pub const GENERATION_FORMAT_VERSION: u16 = GENERATION_FORMAT_V1;
pub const MAX_GENERATION_FILES: usize = 65_536;
pub const MAX_GENERATION_PATH_BYTES: usize = 1_024;
pub const RECEIVER_CONTROL_PATH: &str = "RECEIVER.json";
pub const DATABASE_PREFIX: &str = "database/";
pub const INTEGRITY_PREFIX: &str = "integrity/";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationFileIntegrityRef<'a> {
    FlatV1 {
        file_digest: &'a Digest,
    },
    MerkleV1 {
        file_digest: &'a Digest,
        tree: &'a TreeEnvelope,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationFile {
    pub relative_path: String,
    pub bytes: u64,
    pub digest: Digest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merkle: Option<TreeEnvelope>,
}

impl GenerationFile {
    pub fn new(relative_path: impl Into<String>, integrity: FileIntegrity) -> Result<Self> {
        let value = Self {
            relative_path: relative_path.into(),
            bytes: integrity.bytes,
            digest: integrity.digest,
            merkle: None,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn new_merkle(relative_path: impl Into<String>, tree: TreeEnvelope) -> Result<Self> {
        let value = Self {
            relative_path: relative_path.into(),
            bytes: tree.descriptor.payload_bytes,
            digest: tree.descriptor.file_digest.clone(),
            merkle: Some(tree),
        };
        value.validate()?;
        Ok(value)
    }

    pub fn integrity(&self) -> GenerationFileIntegrityRef<'_> {
        match &self.merkle {
            Some(tree) => GenerationFileIntegrityRef::MerkleV1 {
                file_digest: &self.digest,
                tree,
            },
            None => GenerationFileIntegrityRef::FlatV1 {
                file_digest: &self.digest,
            },
        }
    }

    fn validate(&self) -> Result<()> {
        validate_path(&self.relative_path)?;
        validate_digest(&self.digest, "generation file")?;
        if let Some(tree) = &self.merkle {
            validate_tree_shape(tree)?;
            if tree.descriptor.payload_bytes != self.bytes
                || tree.descriptor.file_digest != self.digest
            {
                return Err(corrupt(
                    "replica generation Merkle descriptor differs from its file",
                ));
            }
        }
        Ok(())
    }
}

fn validate_tree_shape(tree: &TreeEnvelope) -> Result<()> {
    tree.validate().map_err(|value| {
        corrupt(format!(
            "replica generation Merkle envelope is invalid: {value}"
        ))
    })?;
    let configuration = TreeConfiguration::new(
        tree.descriptor.algorithm,
        tree.descriptor.leaf_bytes,
        tree.descriptor.algorithm_config.clone(),
    )
    .map_err(|value| {
        corrupt(format!(
            "replica generation Merkle configuration is invalid: {value}"
        ))
    })?;
    let plan = TreeShapePlan::new(
        tree.descriptor.payload_bytes,
        &configuration,
        TreeLimits::default(),
    )
    .map_err(|value| {
        corrupt(format!(
            "replica generation Merkle plan is invalid: {value}"
        ))
    })?;
    if tree.descriptor.leaf_count != plan.leaf_count()
        || tree.descriptor.node_count != plan.node_count()
        || tree.descriptor.level_count != plan.level_counts().len() as u32
        || tree.sidecar_bytes != plan.sidecar_bytes()
    {
        return Err(corrupt(
            "replica generation Merkle shape differs from its canonical plan",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaGenerationManifest {
    pub format_version: u16,
    pub parent_generation_digest: Option<Digest>,
    pub receiver: ReplicationReceiverState,
    pub receiver_state_digest: Digest,
    pub validation_context_digest: Option<Digest>,
    pub files: Vec<GenerationFile>,
    pub file_count: u64,
    pub total_bytes: u64,
    pub integrity_file_count: u64,
    pub integrity_total_bytes: u64,
    pub generation_digest: Digest,
}

#[derive(Serialize)]
struct ManifestV1Ref<'a> {
    format_version: u16,
    parent_generation_digest: &'a Option<Digest>,
    receiver: &'a ReplicationReceiverState,
    receiver_state_digest: &'a Digest,
    files: &'a [GenerationFile],
    file_count: u64,
    total_bytes: u64,
    generation_digest: &'a Digest,
}

#[derive(Serialize)]
struct ManifestV2Ref<'a> {
    format_version: u16,
    parent_generation_digest: &'a Option<Digest>,
    receiver: &'a ReplicationReceiverState,
    receiver_state_digest: &'a Digest,
    files: &'a [GenerationFile],
    file_count: u64,
    total_bytes: u64,
    integrity_file_count: u64,
    integrity_total_bytes: u64,
    generation_digest: &'a Digest,
}

#[derive(Serialize)]
struct ManifestV3Ref<'a> {
    format_version: u16,
    parent_generation_digest: &'a Option<Digest>,
    receiver: &'a ReplicationReceiverState,
    receiver_state_digest: &'a Digest,
    validation_context_digest: &'a Digest,
    files: &'a [GenerationFile],
    file_count: u64,
    total_bytes: u64,
    generation_digest: &'a Digest,
}

#[derive(Serialize)]
struct ManifestV4Ref<'a> {
    format_version: u16,
    parent_generation_digest: &'a Option<Digest>,
    receiver: &'a ReplicationReceiverState,
    receiver_state_digest: &'a Digest,
    validation_context_digest: &'a Digest,
    files: &'a [GenerationFile],
    file_count: u64,
    total_bytes: u64,
    integrity_file_count: u64,
    integrity_total_bytes: u64,
    generation_digest: &'a Digest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestV1Owned {
    format_version: u16,
    parent_generation_digest: Option<Digest>,
    receiver: ReplicationReceiverState,
    receiver_state_digest: Digest,
    files: Vec<GenerationFile>,
    file_count: u64,
    total_bytes: u64,
    generation_digest: Digest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestV2Owned {
    format_version: u16,
    parent_generation_digest: Option<Digest>,
    receiver: ReplicationReceiverState,
    receiver_state_digest: Digest,
    files: Vec<GenerationFile>,
    file_count: u64,
    total_bytes: u64,
    integrity_file_count: u64,
    integrity_total_bytes: u64,
    generation_digest: Digest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestV3Owned {
    format_version: u16,
    parent_generation_digest: Option<Digest>,
    receiver: ReplicationReceiverState,
    receiver_state_digest: Digest,
    #[serde(deserialize_with = "deserialize_validation_context_digest")]
    validation_context_digest: Digest,
    files: Vec<GenerationFile>,
    file_count: u64,
    total_bytes: u64,
    generation_digest: Digest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestV4Owned {
    format_version: u16,
    parent_generation_digest: Option<Digest>,
    receiver: ReplicationReceiverState,
    receiver_state_digest: Digest,
    #[serde(deserialize_with = "deserialize_validation_context_digest")]
    validation_context_digest: Digest,
    files: Vec<GenerationFile>,
    file_count: u64,
    total_bytes: u64,
    integrity_file_count: u64,
    integrity_total_bytes: u64,
    generation_digest: Digest,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ManifestOwned {
    V4(ManifestV4Owned),
    V3(ManifestV3Owned),
    V2(ManifestV2Owned),
    V1(ManifestV1Owned),
}

impl Serialize for ReplicaGenerationManifest {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.validate().map_err(S::Error::custom)?;
        match self.format_version {
            GENERATION_FORMAT_V1 => ManifestV1Ref {
                format_version: self.format_version,
                parent_generation_digest: &self.parent_generation_digest,
                receiver: &self.receiver,
                receiver_state_digest: &self.receiver_state_digest,
                files: &self.files,
                file_count: self.file_count,
                total_bytes: self.total_bytes,
                generation_digest: &self.generation_digest,
            }
            .serialize(serializer),
            GENERATION_FORMAT_V2 => ManifestV2Ref {
                format_version: self.format_version,
                parent_generation_digest: &self.parent_generation_digest,
                receiver: &self.receiver,
                receiver_state_digest: &self.receiver_state_digest,
                files: &self.files,
                file_count: self.file_count,
                total_bytes: self.total_bytes,
                integrity_file_count: self.integrity_file_count,
                integrity_total_bytes: self.integrity_total_bytes,
                generation_digest: &self.generation_digest,
            }
            .serialize(serializer),
            GENERATION_FORMAT_V3 => ManifestV3Ref {
                format_version: self.format_version,
                parent_generation_digest: &self.parent_generation_digest,
                receiver: &self.receiver,
                receiver_state_digest: &self.receiver_state_digest,
                validation_context_digest: self.validation_context_digest.as_ref().ok_or_else(
                    || S::Error::custom("replica generation validation context is missing"),
                )?,
                files: &self.files,
                file_count: self.file_count,
                total_bytes: self.total_bytes,
                generation_digest: &self.generation_digest,
            }
            .serialize(serializer),
            GENERATION_FORMAT_V4 => ManifestV4Ref {
                format_version: self.format_version,
                parent_generation_digest: &self.parent_generation_digest,
                receiver: &self.receiver,
                receiver_state_digest: &self.receiver_state_digest,
                validation_context_digest: self.validation_context_digest.as_ref().ok_or_else(
                    || S::Error::custom("replica generation validation context is missing"),
                )?,
                files: &self.files,
                file_count: self.file_count,
                total_bytes: self.total_bytes,
                integrity_file_count: self.integrity_file_count,
                integrity_total_bytes: self.integrity_total_bytes,
                generation_digest: &self.generation_digest,
            }
            .serialize(serializer),
            _ => Err(S::Error::custom(
                "replica generation format version is unsupported",
            )),
        }
    }
}

impl<'de> Deserialize<'de> for ReplicaGenerationManifest {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match ManifestOwned::deserialize(deserializer)? {
            ManifestOwned::V1(value) if value.format_version == GENERATION_FORMAT_V1 => Ok(Self {
                format_version: value.format_version,
                parent_generation_digest: value.parent_generation_digest,
                receiver: value.receiver,
                receiver_state_digest: value.receiver_state_digest,
                files: value.files,
                file_count: value.file_count,
                total_bytes: value.total_bytes,
                integrity_file_count: 0,
                integrity_total_bytes: 0,
                validation_context_digest: None,
                generation_digest: value.generation_digest,
            }),
            ManifestOwned::V2(value) if value.format_version == GENERATION_FORMAT_V2 => Ok(Self {
                format_version: value.format_version,
                parent_generation_digest: value.parent_generation_digest,
                receiver: value.receiver,
                receiver_state_digest: value.receiver_state_digest,
                files: value.files,
                file_count: value.file_count,
                total_bytes: value.total_bytes,
                integrity_file_count: value.integrity_file_count,
                integrity_total_bytes: value.integrity_total_bytes,
                validation_context_digest: None,
                generation_digest: value.generation_digest,
            }),
            ManifestOwned::V3(value) if value.format_version == GENERATION_FORMAT_V3 => Ok(Self {
                format_version: value.format_version,
                parent_generation_digest: value.parent_generation_digest,
                receiver: value.receiver,
                receiver_state_digest: value.receiver_state_digest,
                validation_context_digest: Some(value.validation_context_digest),
                files: value.files,
                file_count: value.file_count,
                total_bytes: value.total_bytes,
                integrity_file_count: 0,
                integrity_total_bytes: 0,
                generation_digest: value.generation_digest,
            }),
            ManifestOwned::V4(value) if value.format_version == GENERATION_FORMAT_V4 => Ok(Self {
                format_version: value.format_version,
                parent_generation_digest: value.parent_generation_digest,
                receiver: value.receiver,
                receiver_state_digest: value.receiver_state_digest,
                validation_context_digest: Some(value.validation_context_digest),
                files: value.files,
                file_count: value.file_count,
                total_bytes: value.total_bytes,
                integrity_file_count: value.integrity_file_count,
                integrity_total_bytes: value.integrity_total_bytes,
                generation_digest: value.generation_digest,
            }),
            _ => Err(D::Error::custom(
                "replica generation fields do not match its format version",
            )),
        }
    }
}

impl ReplicaGenerationManifest {
    pub fn new(
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        files: Vec<GenerationFile>,
    ) -> Result<Self> {
        Self::new_version(
            GENERATION_FORMAT_V1,
            parent_generation_digest,
            receiver,
            files,
            None,
        )
    }

    pub fn new_v2(
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        files: Vec<GenerationFile>,
    ) -> Result<Self> {
        Self::new_version(
            GENERATION_FORMAT_V2,
            parent_generation_digest,
            receiver,
            files,
            None,
        )
    }

    pub fn new_v3(
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        files: Vec<GenerationFile>,
        validation_context_digest: Digest,
    ) -> Result<Self> {
        Self::new_version(
            GENERATION_FORMAT_V3,
            parent_generation_digest,
            receiver,
            files,
            Some(validation_context_digest),
        )
    }

    pub fn new_v4(
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        files: Vec<GenerationFile>,
        validation_context_digest: Digest,
    ) -> Result<Self> {
        Self::new_version(
            GENERATION_FORMAT_V4,
            parent_generation_digest,
            receiver,
            files,
            Some(validation_context_digest),
        )
    }

    fn new_version(
        format_version: u16,
        parent_generation_digest: Option<Digest>,
        receiver: ReplicationReceiverState,
        mut files: Vec<GenerationFile>,
        validation_context_digest: Option<Digest>,
    ) -> Result<Self> {
        receiver.validate()?;
        if let Some(parent) = &parent_generation_digest {
            validate_digest(parent, "parent generation")?;
        }
        if let Some(context) = &validation_context_digest {
            validate_digest(context, "generation validation context")?;
        }
        files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        let file_count =
            u64::try_from(files.len()).map_err(|_| limit("generation file count exceeds u64"))?;
        let total_bytes = files.iter().try_fold(0_u64, |total, file| {
            total
                .checked_add(file.bytes)
                .ok_or_else(|| limit("generation total bytes overflow"))
        })?;
        let (integrity_file_count, integrity_total_bytes) = integrity_totals(&files)?;
        let mut value = Self {
            format_version,
            parent_generation_digest,
            receiver_state_digest: receiver.canonical_digest(),
            receiver,
            validation_context_digest,
            files,
            file_count,
            total_bytes,
            integrity_file_count,
            integrity_total_bytes,
            generation_digest: Digest::blake3(b"replica-generation-pending"),
        };
        value.validate_shape()?;
        value.generation_digest = value.canonical_digest();
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_shape()?;
        if self.generation_digest != self.canonical_digest() {
            return Err(corrupt("replica generation canonical digest differs"));
        }
        Ok(())
    }

    pub fn generation_name(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "g-{:020}-{}",
            self.receiver.installed_head,
            &self.generation_digest.value[..16]
        ))
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        match self.format_version {
            GENERATION_FORMAT_V1 => hasher.update(b"cognivium-replica-generation-v1\0"),
            GENERATION_FORMAT_V2 => hasher.update(b"cognivium-replica-generation-v2\0"),
            GENERATION_FORMAT_V3 => hasher.update(b"cognivium-replica-generation-v3\0"),
            GENERATION_FORMAT_V4 => hasher.update(b"cognivium-replica-generation-v4\0"),
            _ => hasher.update(b"cognivium-replica-generation-unsupported\0"),
        };
        hasher.update(&self.format_version.to_be_bytes());
        match &self.parent_generation_digest {
            Some(parent) => {
                hasher.update(&[1]);
                update_digest(&mut hasher, parent);
            }
            None => {
                hasher.update(&[0]);
            }
        }
        update_digest(&mut hasher, &self.receiver_state_digest);
        if format_has_validation_context(self.format_version) {
            match &self.validation_context_digest {
                Some(context) => update_digest(&mut hasher, context),
                None => {
                    hasher.update(b"missing-validation-context");
                }
            }
        }
        hasher.update(&self.file_count.to_be_bytes());
        hasher.update(&self.total_bytes.to_be_bytes());
        if format_has_merkle(self.format_version) {
            hasher.update(&self.integrity_file_count.to_be_bytes());
            hasher.update(&self.integrity_total_bytes.to_be_bytes());
        }
        for file in &self.files {
            update_string(&mut hasher, &file.relative_path);
            hasher.update(&file.bytes.to_be_bytes());
            update_digest(&mut hasher, &file.digest);
            if format_has_merkle(self.format_version) {
                update_optional_tree(&mut hasher, file.merkle.as_ref());
            }
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }

    fn validate_shape(&self) -> Result<()> {
        self.receiver.validate()?;
        validate_digest(&self.receiver_state_digest, "receiver state")?;
        validate_digest(&self.generation_digest, "generation")?;
        if let Some(parent) = &self.parent_generation_digest {
            validate_digest(parent, "parent generation")?;
        }
        if let Some(context) = &self.validation_context_digest {
            validate_digest(context, "generation validation context")?;
        }
        if !matches!(
            self.format_version,
            GENERATION_FORMAT_V1
                | GENERATION_FORMAT_V2
                | GENERATION_FORMAT_V3
                | GENERATION_FORMAT_V4
        ) || self.receiver_state_digest != self.receiver.canonical_digest()
            || self.files.is_empty()
            || self.files.len() > MAX_GENERATION_FILES
            || self.file_count != self.files.len() as u64
        {
            return Err(corrupt("replica generation shape is invalid"));
        }
        if format_has_validation_context(self.format_version)
            != self.validation_context_digest.is_some()
        {
            return Err(corrupt(
                "replica generation validation context differs from its format",
            ));
        }
        let mut total_bytes = 0_u64;
        let mut previous: Option<&str> = None;
        let mut receiver_count = 0_u8;
        let mut database_count = 0_u64;
        let mut paths = BTreeSet::new();
        for file in &self.files {
            file.validate()?;
            if file.relative_path == RECEIVER_CONTROL_PATH && file.merkle.is_some() {
                return Err(corrupt(
                    "replica receiver control file cannot use Merkle integrity",
                ));
            }
            if previous.is_some_and(|value| value >= file.relative_path.as_str()) {
                return Err(corrupt(
                    "replica generation file inventory is not strictly sorted",
                ));
            }
            for ancestor in ancestors(&file.relative_path) {
                if paths.contains(ancestor) {
                    return Err(corrupt(
                        "replica generation inventory has a file prefix conflict",
                    ));
                }
            }
            receiver_count = receiver_count
                .checked_add(u8::from(file.relative_path == RECEIVER_CONTROL_PATH))
                .ok_or_else(|| corrupt("replica receiver file count overflows"))?;
            database_count = database_count
                .checked_add(u64::from(file.relative_path.starts_with(DATABASE_PREFIX)))
                .ok_or_else(|| corrupt("replica database file count overflows"))?;
            total_bytes = total_bytes
                .checked_add(file.bytes)
                .ok_or_else(|| limit("generation total bytes overflow"))?;
            previous = Some(&file.relative_path);
            paths.insert(file.relative_path.as_str());
        }
        let (integrity_file_count, integrity_total_bytes) = integrity_totals(&self.files)?;
        if !format_has_merkle(self.format_version) {
            if integrity_file_count != 0
                || self.integrity_file_count != 0
                || self.integrity_total_bytes != 0
            {
                return Err(corrupt("flat replica generation contains Merkle state"));
            }
        } else if self.integrity_file_count != integrity_file_count
            || self.integrity_total_bytes != integrity_total_bytes
        {
            return Err(corrupt("replica generation integrity totals disagree"));
        }
        if receiver_count != 1 || database_count == 0 || total_bytes != self.total_bytes {
            return Err(corrupt(
                "replica generation receiver or byte totals disagree",
            ));
        }
        Ok(())
    }
}

pub(crate) fn format_has_merkle(format_version: u16) -> bool {
    matches!(format_version, GENERATION_FORMAT_V2 | GENERATION_FORMAT_V4)
}

pub(crate) fn format_has_validation_context(format_version: u16) -> bool {
    matches!(format_version, GENERATION_FORMAT_V3 | GENERATION_FORMAT_V4)
}

pub fn integrity_sidecar_path(ordinal: u64) -> String {
    format!("{INTEGRITY_PREFIX}f-{ordinal:020}.mtree")
}

fn integrity_totals(files: &[GenerationFile]) -> Result<(u64, u64)> {
    files
        .iter()
        .try_fold((0_u64, 0_u64), |(count, bytes), file| {
            let Some(tree) = &file.merkle else {
                return Ok((count, bytes));
            };
            Ok((
                count
                    .checked_add(1)
                    .ok_or_else(|| limit("generation integrity file count overflows"))?,
                bytes
                    .checked_add(tree.sidecar_bytes)
                    .ok_or_else(|| limit("generation integrity total bytes overflow"))?,
            ))
        })
}

fn update_optional_tree(hasher: &mut blake3::Hasher, tree: Option<&TreeEnvelope>) {
    let Some(tree) = tree else {
        hasher.update(&[0]);
        return;
    };
    hasher.update(&[1]);
    let descriptor = &tree.descriptor;
    hasher.update(&descriptor.format_version.to_be_bytes());
    hasher.update(&descriptor.algorithm.id.to_be_bytes());
    hasher.update(&descriptor.algorithm.version.to_be_bytes());
    hasher.update(&descriptor.leaf_bytes.to_be_bytes());
    hasher.update(&descriptor.payload_bytes.to_be_bytes());
    hasher.update(&descriptor.leaf_count.to_be_bytes());
    hasher.update(&descriptor.node_count.to_be_bytes());
    hasher.update(&descriptor.level_count.to_be_bytes());
    update_bytes(hasher, &descriptor.algorithm_config);
    update_digest(hasher, &descriptor.algorithm_config_digest);
    update_digest(hasher, &descriptor.root_digest);
    update_digest(hasher, &descriptor.file_digest);
    hasher.update(&tree.sidecar_bytes.to_be_bytes());
    update_digest(hasher, &tree.sidecar_digest);
}

fn update_bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value);
}

pub(crate) fn validate_path(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_GENERATION_PATH_BYTES
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains('\\')
        || value.bytes().any(|byte| byte.is_ascii_control())
        || !(value == RECEIVER_CONTROL_PATH || value.starts_with(DATABASE_PREFIX))
        || value
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(corrupt("replica generation relative path is invalid"));
    }
    Ok(())
}

pub(crate) fn ancestors(value: &str) -> impl Iterator<Item = &str> {
    value.match_indices('/').map(|(index, _)| &value[..index])
}

pub(crate) fn validate_digest(digest: &Digest, name: &str) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(corrupt(format!("replica {name} digest is invalid")))
    } else {
        Ok(())
    }
}

fn deserialize_validation_context_digest<'de, D>(
    deserializer: D,
) -> std::result::Result<Digest, D::Error>
where
    D: Deserializer<'de>,
{
    let digest = Digest::deserialize_strict(deserializer)?;
    validate_digest(&digest, "generation validation context").map_err(D::Error::custom)?;
    Ok(digest)
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    update_string(hasher, &digest.algorithm);
    update_string(hasher, &digest.value);
}

fn limit(message: impl Into<String>) -> cognivium_common::StableError {
    error("REPLICA_GENERATION_LIMIT", message)
}
