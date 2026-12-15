use crate::{
    BACKUP_FORMAT_V1, BACKUP_FORMAT_V2, DEFAULT_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES, MANIFEST,
    TEMPORARY, corrupt, limit, paths, validate_backup_capacity_emergency_reserve_bytes,
};
use cognivium_common::{Digest, Result};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, MapAccess, Visitor},
};
use std::{collections::BTreeMap, fmt, path::PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupFile {
    pub bytes: u64,
    pub blake3: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupManifest {
    pub format_version: u16,
    pub commit_seq: u64,
    pub created_at: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "strict_optional_digest"
    )]
    pub hook_trust_snapshot_digest: Option<Digest>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "strict_optional_encrypted_replication"
    )]
    pub encrypted_replication: Option<EncryptedReplicationBackup>,
    #[serde(deserialize_with = "unique_files")]
    pub files: BTreeMap<String, BackupFile>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EncryptedReplicationBackupMode {
    TailOnly,
    RetainedInventory,
}

/// Non-secret top-level plan for an encrypted replication backup.
///
/// The encrypted anchor carries the authenticated source identity and exact
/// inventory. This metadata only prevents consumers from inferring restore
/// semantics from directory contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptedReplicationBackup {
    format_version: u16,
    root: String,
    mode: EncryptedReplicationBackupMode,
    anchor: String,
    available_after: u64,
}

impl EncryptedReplicationBackup {
    pub const FORMAT_VERSION: u16 = 1;
    pub const ROOT: &'static str = "replication-encrypted";
    pub const ANCHOR: &'static str = "replication-encrypted/BACKUP-ANCHOR.enc";

    pub fn tail_only(available_after: u64) -> Self {
        Self {
            format_version: Self::FORMAT_VERSION,
            root: Self::ROOT.to_owned(),
            mode: EncryptedReplicationBackupMode::TailOnly,
            anchor: Self::ANCHOR.to_owned(),
            available_after,
        }
    }

    pub fn retained_inventory(available_after: u64) -> Self {
        Self {
            format_version: Self::FORMAT_VERSION,
            root: Self::ROOT.to_owned(),
            mode: EncryptedReplicationBackupMode::RetainedInventory,
            anchor: Self::ANCHOR.to_owned(),
            available_after,
        }
    }

    pub const fn mode(&self) -> EncryptedReplicationBackupMode {
        self.mode
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn anchor(&self) -> &str {
        &self.anchor
    }

    pub const fn available_after(&self) -> u64 {
        self.available_after
    }

    fn validate(&self) -> Result<()> {
        if self.format_version != Self::FORMAT_VERSION
            || self.root != Self::ROOT
            || self.anchor != Self::ANCHOR
        {
            return Err(corrupt(
                "encrypted replication backup metadata is unsupported",
            ));
        }
        Ok(())
    }
}

fn strict_optional_digest<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Digest>, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StrictDigest {
        algorithm: String,
        value: String,
    }

    StrictDigest::deserialize(deserializer).map(|value| {
        Some(Digest {
            algorithm: value.algorithm,
            value: value.value,
        })
    })
}

fn strict_optional_encrypted_replication<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<EncryptedReplicationBackup>, D::Error> {
    EncryptedReplicationBackup::deserialize(deserializer).map(Some)
}

fn unique_files<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, BackupFile>, D::Error> {
    struct Unique;
    impl<'de> Visitor<'de> for Unique {
        type Value = BTreeMap<String, BackupFile>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a bounded file map without duplicate keys")
        }
        fn visit_map<M: MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut files = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, BackupFile>()? {
                if files.len() >= 65_536 || files.insert(key, value).is_some() {
                    return Err(de::Error::custom(
                        "duplicate or excessive backup file entries",
                    ));
                }
            }
            Ok(files)
        }
    }
    deserializer.deserialize_map(Unique)
}

#[derive(Debug, Clone)]
pub struct BackupLimits {
    pub max_manifest_bytes: usize,
    pub max_files: usize,
    pub max_directory_entries: usize,
    pub max_path_bytes: usize,
    pub max_depth: usize,
}
impl Default for BackupLimits {
    fn default() -> Self {
        Self {
            max_manifest_bytes: 16 * 1024 * 1024,
            max_files: 65_536,
            max_directory_entries: 131_072,
            max_path_bytes: 1024,
            max_depth: 16,
        }
    }
}
impl BackupLimits {
    pub fn validate(&self) -> Result<()> {
        if self.max_manifest_bytes == 0
            || self.max_manifest_bytes > 16 * 1024 * 1024
            || self.max_files == 0
            || self.max_files > 65_536
            || self.max_directory_entries == 0
            || self.max_directory_entries > 131_072
            || self.max_path_bytes == 0
            || self.max_path_bytes > 1024
            || self.max_depth == 0
            || self.max_depth > 16
        {
            return Err(limit("invalid backup metadata limits"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct BackupSource {
    pub source: PathBuf,
    pub bytes: u64,
    pub expected_digest: Option<Digest>,
}

#[derive(Debug)]
pub struct BackupPlan {
    pub(crate) sources: BTreeMap<String, BackupSource>,
    pub(crate) limits: BackupLimits,
    pub(crate) source_owners: Option<crate::source_owners::SourceOwners>,
    pub(crate) pinned_sources: Option<crate::pinned_inputs::PinnedSources>,
    pinned_source_memory: Option<cognivium_common::SharedMemoryBudget>,
    pub(crate) source_io_bindings: Option<crate::source_io::SourceIoBindings>,
    pub(crate) hook_trust_snapshot_digest: Option<Digest>,
    pub(crate) encrypted_replication: Option<EncryptedReplicationBackup>,
}

#[derive(Debug, Clone)]
pub struct BackupIo {
    source: DeviceIoGovernor,
    destination: DeviceIoGovernor,
    context: IoContext,
    capacity_emergency_reserve_bytes: u64,
}

impl BackupIo {
    pub fn new(
        source: DeviceIoGovernor,
        destination: DeviceIoGovernor,
        context: IoContext,
    ) -> Self {
        Self {
            source,
            destination,
            context,
            capacity_emergency_reserve_bytes: DEFAULT_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES,
        }
    }

    pub fn shared(governor: DeviceIoGovernor, context: IoContext) -> Self {
        Self::new(governor.clone(), governor, context)
    }

    pub fn source(&self) -> &DeviceIoGovernor {
        &self.source
    }

    pub fn destination(&self) -> &DeviceIoGovernor {
        &self.destination
    }

    pub fn context(&self) -> IoContext {
        self.context
    }

    pub fn with_capacity_emergency_reserve_bytes(mut self, bytes: u64) -> Result<Self> {
        validate_backup_capacity_emergency_reserve_bytes(bytes)?;
        self.capacity_emergency_reserve_bytes = bytes;
        Ok(self)
    }

    pub fn capacity_emergency_reserve_bytes(&self) -> u64 {
        self.capacity_emergency_reserve_bytes
    }
}
impl BackupPlan {
    pub fn new(limits: BackupLimits) -> Result<Self> {
        limits.validate()?;
        Ok(Self {
            sources: BTreeMap::new(),
            limits,
            source_owners: None,
            pinned_sources: None,
            pinned_source_memory: None,
            source_io_bindings: None,
            hook_trust_snapshot_digest: None,
            encrypted_replication: None,
        })
    }

    pub fn with_hook_trust_snapshot_digest(mut self, digest: Digest) -> Result<Self> {
        validate_hook_trust_snapshot_digest(&digest)?;
        if self.hook_trust_snapshot_digest.replace(digest).is_some() {
            return Err(corrupt(
                "backup Hook trust snapshot digest is already configured",
            ));
        }
        Ok(self)
    }

    pub fn with_encrypted_replication(
        mut self,
        metadata: EncryptedReplicationBackup,
    ) -> Result<Self> {
        metadata.validate()?;
        if self.encrypted_replication.replace(metadata).is_some() {
            return Err(corrupt(
                "encrypted replication backup metadata is already configured",
            ));
        }
        Ok(self)
    }

    /// Enables opaque source ownership using the caller's existing parent.
    /// This does not replace the caller's snapshot-consistency protocol.
    pub fn with_source_owner_memory(
        mut self,
        parent: &cognivium_common::SharedMemoryBudget,
    ) -> Result<Self> {
        if self.source_owners.is_some() {
            return Err(limit("backup source owner memory is already configured"));
        }
        self.source_owners = Some(crate::source_owners::SourceOwners::new(
            parent,
            self.limits.max_files,
        )?);
        self.pinned_source_memory = Some(parent.clone());
        Ok(self)
    }

    pub fn retain_source_owner(
        &mut self,
        owner: std::sync::Arc<dyn fmt::Debug + Send + Sync>,
    ) -> Result<()> {
        self.source_owners
            .as_mut()
            .ok_or_else(|| limit("backup source owner memory is not configured"))?
            .push(owner)
    }

    /// Retains an original per-member account without altering its input or
    /// extent. The member must already exist. The same original owner-memory
    /// parent prepays this metadata, including full map growth.
    pub fn bind_source_io(&mut self, relative: &str, governor: &DeviceIoGovernor) -> Result<()> {
        if !self.sources.contains_key(relative) {
            return Err(corrupt(
                "source I/O binding requires an existing backup member",
            ));
        }
        if let Some(bindings) = self.source_io_bindings.as_mut() {
            bindings.push(relative, governor)
        } else {
            let parent = self
                .pinned_source_memory
                .as_ref()
                .ok_or_else(|| limit("backup source owner memory is not configured"))?;
            let mut bindings =
                crate::source_io::SourceIoBindings::new(parent, self.limits.max_files)?;
            bindings.push(relative, governor)?;
            self.source_io_bindings = Some(bindings);
            Ok(())
        }
    }
    pub fn add(&mut self, relative: String, source: BackupSource) -> Result<()> {
        self.validate_source(&relative, &source)?;
        self.sources.insert(relative, source);
        Ok(())
    }

    /// Retains one original input through copying, verification and publication.
    /// `source.source` remains descriptive inventory; reads use `input` only.
    /// The caller must bind the input to its own authorized snapshot/lease.
    pub fn add_pinned(
        &mut self,
        relative: String,
        source: BackupSource,
        input: std::sync::Arc<dyn crate::BackupReadSource>,
        extent: crate::BackupSourceExtent,
    ) -> Result<()> {
        self.validate_source(&relative, &source)?;
        if source.expected_digest.is_none() {
            return Err(corrupt("pinned backup source requires original digest"));
        }
        if let Some(inputs) = self.pinned_sources.as_mut() {
            inputs.push(&relative, input, extent)?;
        } else {
            let parent = self
                .pinned_source_memory
                .as_ref()
                .ok_or_else(|| limit("pinned backup source memory is not configured"))?;
            let mut inputs =
                crate::pinned_inputs::PinnedSources::new(parent, self.limits.max_files)?;
            inputs.push(&relative, input, extent)?;
            self.pinned_sources = Some(inputs);
        }
        self.sources.insert(relative, source);
        Ok(())
    }

    fn validate_source(&self, relative: &str, source: &BackupSource) -> Result<()> {
        validate_name(relative, &self.limits)?;
        if let Some(digest) = &source.expected_digest {
            if digest.algorithm != "blake3" {
                return Err(corrupt("unsupported source digest"));
            }
            validate_hash(&digest.value)?;
        }
        if self.sources.len() >= self.limits.max_files {
            return Err(limit("backup file limit"));
        }
        if self.sources.contains_key(relative) {
            return Err(corrupt("duplicate backup destination"));
        }
        // Both directions: a file must never be an ancestor of another file.
        paths::check_prefix_conflict(&self.sources, relative)?;
        Ok(())
    }

    /// Authoritative, canonical-order source inventory. Consumers may verify
    /// or bind the pinned snapshot but cannot mutate its membership.
    pub fn sources(&self) -> &BTreeMap<String, BackupSource> {
        &self.sources
    }

    pub fn hook_trust_snapshot_digest(&self) -> Option<&Digest> {
        self.hook_trust_snapshot_digest.as_ref()
    }

    pub fn encrypted_replication(&self) -> Option<&EncryptedReplicationBackup> {
        self.encrypted_replication.as_ref()
    }
}

pub(crate) fn validate_name(name: &str, limits: &BackupLimits) -> Result<()> {
    if name.is_empty()
        || name.len() > limits.max_path_bytes
        || name.contains(['\\', ':'])
        || name.chars().any(char::is_control)
        || name.split('/').count() > limits.max_depth
        || name
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || name
            .split('/')
            .next()
            .is_some_and(|root| matches!(root, MANIFEST | TEMPORARY | "LOCK"))
    {
        return Err(corrupt("invalid backup relative path"));
    }
    Ok(())
}
pub(crate) fn validate_hash(hash: &str) -> Result<()> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(corrupt("invalid canonical BLAKE3 digest"));
    }
    Ok(())
}
impl BackupManifest {
    /// Bounded metadata admission only, not file integrity verification.
    /// Returns the validated manifest and the checked sum of its declared bytes.
    pub fn parse_metadata(bytes: &[u8], limits: &BackupLimits) -> Result<(Self, u64)> {
        limits.validate()?;
        if bytes.is_empty() || bytes.len() > limits.max_manifest_bytes {
            return Err(limit("backup manifest byte limit"));
        }
        let manifest: Self = serde_json::from_slice(bytes)
            .map_err(|_| corrupt("invalid backup manifest metadata"))?;
        let total = manifest.validate(limits)?;
        Ok((manifest, total))
    }

    pub(crate) fn validate(&self, limits: &BackupLimits) -> Result<u64> {
        limits.validate()?;
        match (self.format_version, &self.hook_trust_snapshot_digest) {
            (BACKUP_FORMAT_V1, None) => {}
            (BACKUP_FORMAT_V2, Some(digest)) => validate_hook_trust_snapshot_digest(digest)?,
            _ => return Err(corrupt("backup manifest format fields disagree")),
        }
        if let Some(metadata) = &self.encrypted_replication {
            if self.format_version != BACKUP_FORMAT_V2 {
                return Err(corrupt(
                    "encrypted replication backup requires manifest format two",
                ));
            }
            metadata.validate()?;
            if !self.files.contains_key(metadata.anchor())
                || !self
                    .files
                    .contains_key(&format!("{}/SOURCE.head.enc", metadata.root()))
            {
                return Err(corrupt(
                    "encrypted replication backup metadata lacks required members",
                ));
            }
        } else if self.files.keys().any(|name| {
            name == EncryptedReplicationBackup::ROOT
                || name.starts_with(&format!("{}/", EncryptedReplicationBackup::ROOT))
        }) {
            return Err(corrupt(
                "encrypted replication backup files lack explicit metadata",
            ));
        }
        if self.files.is_empty() {
            return Err(corrupt("unsupported or empty backup manifest"));
        }
        if self.files.len() > limits.max_files {
            return Err(limit("backup file limit"));
        }
        let mut total = 0_u64;
        for (name, file) in &self.files {
            validate_name(name, limits)?;
            validate_hash(&file.blake3)?;
            paths::check_prefix_conflict(&self.files, name)?;
            total = total
                .checked_add(file.bytes)
                .ok_or_else(|| limit("backup total bytes overflow"))?;
        }
        Ok(total)
    }
}

fn validate_hook_trust_snapshot_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3" {
        return Err(corrupt("unsupported Hook trust snapshot digest"));
    }
    validate_hash(&digest.value)
}
