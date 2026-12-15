use std::fmt;

use cognivium_common::{Digest, Result};
use cognivium_envelope_crypto::{ObjectIdentity, ObjectKind};
use cognivium_replication_api::{
    BatchAdmission, ReplicationRetentionState, ReplicationSourceState, ReplicationTermTransition,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::error::{corrupt, limit};
use crate::model::{valid_key_id, validate_allowed_key_policy};
use crate::{EncryptedPackageReference, EncryptedReplicationConfig, FramedObjectBinding};

const CATALOG_ENTRY_FORMAT_VERSION: u16 = 2;
const SOURCE_HEAD_FORMAT_VERSION_LEGACY: u16 = 2;
const SOURCE_HEAD_FORMAT_VERSION: u16 = 3;
const CATALOG_ROOT_BOUNDARY_FORMAT_VERSION: u16 = 1;
const RETENTION_HEAD_FORMAT_VERSION: u16 = 1;
const BACKUP_ANCHOR_FORMAT_VERSION: u16 = 1;
const RETAINED_BACKUP_ANCHOR_FORMAT_VERSION: u16 = 2;
const SOURCE_HEAD_ROLE: &[u8] = b"cognivium-replication-source-head-v1";
const RETENTION_HEAD_ROLE: &[u8] = b"cognivium-replication-retention-head-v1";
const BACKUP_ANCHOR_ROLE: &[u8] = b"cognivium-replication-backup-anchor-v1";
const CHAIN_DOMAIN: &[u8] = b"cognivium-replication-catalog-chain-v1\0";

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ControlObjectDescriptor {
    database_id: [u8; 16],
    security_domain: [u8; 16],
    object_id: [u8; 16],
    generation: u64,
    kind: u8,
    key_id: String,
    binding: FramedObjectBinding,
}

impl fmt::Debug for ControlObjectDescriptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlObjectDescriptor")
            .field("generation", &self.generation)
            .field("kind", &self.kind)
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

impl ControlObjectDescriptor {
    pub(crate) fn new(
        identity: ObjectIdentity,
        key_id: String,
        binding: FramedObjectBinding,
        maximum_logical_bytes: u64,
    ) -> Result<Self> {
        if !matches!(identity.kind, ObjectKind::Control | ObjectKind::Backup) {
            return Err(corrupt(
                "encrypted replication control object kind is invalid",
            ));
        }
        let descriptor = Self {
            database_id: identity.database_id,
            security_domain: identity.security_domain,
            object_id: identity.object_id,
            generation: identity.generation,
            kind: identity.kind as u8,
            key_id,
            binding,
        };
        descriptor.validate(
            identity.database_id,
            identity.security_domain,
            identity.kind,
            &[descriptor.key_id.as_str()],
            maximum_logical_bytes,
            EncryptedReplicationConfig::default(),
        )?;
        Ok(descriptor)
    }

    pub(crate) fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        expected_kind: ObjectKind,
        allowed_key_ids: &[&str],
        maximum_logical_bytes: u64,
        config: EncryptedReplicationConfig,
    ) -> Result<ObjectIdentity> {
        validate_allowed_key_policy(allowed_key_ids, config)?;
        let kind = ObjectKind::try_from(self.kind)
            .map_err(|_| corrupt("encrypted replication control object kind is invalid"))?;
        if expected_database_id == [0; 16]
            || expected_security_domain == [0; 16]
            || self.database_id != expected_database_id
            || self.security_domain != expected_security_domain
            || self.object_id == [0; 16]
            || self.generation == 0
            || kind != expected_kind
            || !matches!(kind, ObjectKind::Control | ObjectKind::Backup)
            || !valid_key_id(&self.key_id)
            || !allowed_key_ids.contains(&self.key_id.as_str())
        {
            return Err(corrupt(
                "encrypted replication control object differs from trusted context",
            ));
        }
        self.binding.validate(maximum_logical_bytes)?;
        Ok(ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: self.object_id,
            generation: self.generation,
            kind,
        })
    }

    pub(crate) const fn binding(&self) -> FramedObjectBinding {
        self.binding
    }

    pub(crate) fn identity(&self) -> Result<ObjectIdentity> {
        let kind = ObjectKind::try_from(self.kind)
            .map_err(|_| corrupt("encrypted replication control object kind is invalid"))?;
        Ok(ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: self.object_id,
            generation: self.generation,
            kind,
        })
    }

    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FixedControlRole {
    SourceHead,
    RetentionHead,
    BackupAnchor,
}

pub(crate) fn fixed_control_identity(
    database_id: [u8; 16],
    security_domain: [u8; 16],
    role: FixedControlRole,
) -> Result<ObjectIdentity> {
    if database_id == [0; 16] || security_domain == [0; 16] {
        return Err(corrupt(
            "encrypted replication fixed control identity is invalid",
        ));
    }
    let (label, kind) = match role {
        FixedControlRole::SourceHead => (SOURCE_HEAD_ROLE, ObjectKind::Control),
        FixedControlRole::RetentionHead => (RETENTION_HEAD_ROLE, ObjectKind::Control),
        FixedControlRole::BackupAnchor => (BACKUP_ANCHOR_ROLE, ObjectKind::Backup),
    };
    let mut hasher = blake3::Hasher::new();
    hasher.update(label);
    hasher.update(&database_id);
    hasher.update(&security_domain);
    let mut object_id = [0; 16];
    object_id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    object_id[0] |= 0x80;
    Ok(ObjectIdentity {
        database_id,
        security_domain,
        object_id,
        generation: 1,
        kind,
    })
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CatalogParent {
    descriptor: ControlObjectDescriptor,
    entry_digest: Digest,
    chain_digest: Digest,
    source_state: ReplicationSourceState,
}

impl fmt::Debug for CatalogParent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogParent")
            .field("descriptor", &self.descriptor)
            .finish_non_exhaustive()
    }
}

impl CatalogParent {
    pub(crate) fn new(
        descriptor: ControlObjectDescriptor,
        entry_digest: Digest,
        chain_digest: Digest,
        source_state: ReplicationSourceState,
    ) -> Result<Self> {
        require_digest(&entry_digest, "catalog parent entry")?;
        require_digest(&chain_digest, "catalog parent chain")?;
        source_state.validate()?;
        Ok(Self {
            descriptor,
            entry_digest,
            chain_digest,
            source_state,
        })
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogEntryBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    hook_trust_snapshot_digest: Digest,
    predecessor_source_state: ReplicationSourceState,
    predecessor_source_state_digest: Digest,
    term_transitions: Vec<ReplicationTermTransition>,
    source_before_digest: Digest,
    source_state: ReplicationSourceState,
    source_state_digest: Digest,
    reference: EncryptedPackageReference,
    previous: Option<ControlObjectDescriptor>,
    previous_entry_digest: Digest,
    previous_chain_digest: Digest,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AuthenticatedCatalogEntry {
    body: CatalogEntryBody,
    entry_digest: Digest,
    chain_digest: Digest,
}

impl fmt::Debug for AuthenticatedCatalogEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AuthenticatedCatalogEntry")
            .field("source_revision", &self.body.source_state.revision)
            .field(
                "first_commit_seq",
                &self.body.reference.batch().first_commit_seq,
            )
            .field(
                "last_commit_seq",
                &self.body.reference.batch().last_commit_seq,
            )
            .finish_non_exhaustive()
    }
}

impl AuthenticatedCatalogEntry {
    #[expect(
        clippy::too_many_arguments,
        reason = "trusted control identity and predecessor proof remain explicit"
    )]
    pub(crate) fn from_publication(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        hook_trust_snapshot_digest: Digest,
        source_before: &ReplicationSourceState,
        reference: EncryptedPackageReference,
        previous: Option<CatalogParent>,
        term_transitions: Vec<ReplicationTermTransition>,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        config.validate()?;
        require_digest(&hook_trust_snapshot_digest, "Hook trust snapshot")?;
        source_before.validate()?;
        reference.validate(database_id, security_domain, allowed_key_ids, config)?;
        if source_before.admit(reference.batch())? != BatchAdmission::Install {
            return Err(corrupt(
                "encrypted replication catalog publication is already installed",
            ));
        }
        if term_transitions.len() > config.max_term_transitions_per_catalog_entry {
            return Err(limit(
                "encrypted replication catalog term transition limit is exhausted",
            ));
        }
        let first = source_before.exported_head == source_before.seed.base_commit_seq;
        if first != previous.is_none() {
            return Err(corrupt(
                "encrypted replication catalog predecessor differs from source state",
            ));
        }
        let (
            previous_descriptor,
            previous_entry_digest,
            previous_chain_digest,
            predecessor_source_state,
        ) = match previous {
            Some(previous) => {
                previous.descriptor.validate(
                    database_id,
                    security_domain,
                    ObjectKind::Control,
                    allowed_key_ids,
                    config.max_catalog_entry_bytes,
                    config,
                )?;
                (
                    Some(previous.descriptor),
                    previous.entry_digest,
                    previous.chain_digest,
                    previous.source_state,
                )
            }
            None => {
                let root = source_before.seed.canonical_digest();
                (
                    None,
                    root.clone(),
                    root,
                    ReplicationSourceState::from_seed(source_before.seed.clone())?,
                )
            }
        };
        let mut transitioned = predecessor_source_state.clone();
        for transition in &term_transitions {
            transitioned.advance_term(transition)?;
        }
        if transitioned != *source_before {
            return Err(corrupt(
                "encrypted replication catalog term proof differs from source state",
            ));
        }
        let predecessor_source_state_digest = predecessor_source_state.canonical_digest();
        let source_before_digest = source_before.canonical_digest();
        let mut source_state = source_before.clone();
        if source_state.install(reference.batch())? != BatchAdmission::Install {
            return Err(corrupt(
                "encrypted replication catalog source transition was not installed",
            ));
        }
        let source_state_digest = source_state.canonical_digest();
        let body = CatalogEntryBody {
            format_version: CATALOG_ENTRY_FORMAT_VERSION,
            database_id,
            security_domain,
            hook_trust_snapshot_digest,
            predecessor_source_state,
            predecessor_source_state_digest,
            term_transitions,
            source_before_digest,
            source_state,
            source_state_digest,
            reference,
            previous: previous_descriptor,
            previous_entry_digest,
            previous_chain_digest,
        };
        let entry_digest = Digest::blake3(&encode(&body)?);
        let chain_digest = catalog_chain_digest(&body.previous_chain_digest, &entry_digest);
        let entry = Self {
            body,
            entry_digest,
            chain_digest,
        };
        entry.validate(database_id, security_domain, allowed_key_ids, config)?;
        entry.canonical_bytes(config)?;
        Ok(entry)
    }

    pub(crate) fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        config.validate()?;
        require_digest(&self.body.hook_trust_snapshot_digest, "Hook trust snapshot")?;
        require_digest(&self.body.previous_entry_digest, "catalog predecessor")?;
        require_digest(
            &self.body.previous_chain_digest,
            "catalog predecessor chain",
        )?;
        require_digest(
            &self.body.predecessor_source_state_digest,
            "catalog predecessor source state",
        )?;
        require_digest(&self.body.source_before_digest, "catalog source before")?;
        require_digest(&self.entry_digest, "catalog entry")?;
        require_digest(&self.chain_digest, "catalog chain")?;
        self.body.predecessor_source_state.validate()?;
        self.body.source_state.validate()?;
        self.body.reference.validate(
            expected_database_id,
            expected_security_domain,
            allowed_key_ids,
            config,
        )?;
        let batch = self.body.reference.batch();
        let state = &self.body.source_state;
        let predecessor = &self.body.predecessor_source_state;
        if self.body.format_version != CATALOG_ENTRY_FORMAT_VERSION
            || self.body.database_id != expected_database_id
            || self.body.security_domain != expected_security_domain
            || self.body.term_transitions.len() > config.max_term_transitions_per_catalog_entry
            || self.body.predecessor_source_state_digest != predecessor.canonical_digest()
            || self.body.source_state_digest != state.canonical_digest()
            || predecessor.seed != state.seed
            || state.exported_head != batch.last_commit_seq
            || state.last_package_digest != batch.package_digest
            || state.seed.lineage_id != batch.lineage_id
            || state.seed.canonical_digest() != batch.seed_digest
            || state.source_id != batch.source_id
            || state.term != batch.term
            || state.revision <= 1
        {
            return Err(corrupt(
                "encrypted replication catalog entry differs from source transition",
            ));
        }
        let mut before = predecessor.clone();
        for transition in &self.body.term_transitions {
            before.advance_term(transition)?;
        }
        if self.body.source_before_digest != before.canonical_digest()
            || before.admit(batch)? != BatchAdmission::Install
        {
            return Err(corrupt(
                "encrypted replication catalog predecessor proof is inconsistent",
            ));
        }
        let mut installed = before;
        if installed.install(batch)? != BatchAdmission::Install || installed != *state {
            return Err(corrupt(
                "encrypted replication catalog source transition is inconsistent",
            ));
        }
        let first = batch.first_commit_seq == state.seed.base_commit_seq.saturating_add(1)
            && batch.previous_package_digest == state.seed.canonical_digest();
        match &self.body.previous {
            Some(previous) if !first => {
                let identity = previous.validate(
                    expected_database_id,
                    expected_security_domain,
                    ObjectKind::Control,
                    allowed_key_ids,
                    config.max_catalog_entry_bytes,
                    config,
                )?;
                if identity.generation != predecessor.revision
                    || identity.generation >= state.revision
                {
                    return Err(corrupt(
                        "encrypted replication catalog predecessor generation is invalid",
                    ));
                }
            }
            None if first => {
                let root = state.seed.canonical_digest();
                if *predecessor != ReplicationSourceState::from_seed(state.seed.clone())?
                    || self.body.previous_entry_digest != root
                    || self.body.previous_chain_digest != state.seed.canonical_digest()
                {
                    return Err(corrupt(
                        "encrypted replication first catalog root is invalid",
                    ));
                }
            }
            _ => {
                return Err(corrupt(
                    "encrypted replication catalog predecessor presence is invalid",
                ));
            }
        }
        let expected_entry = Digest::blake3(&encode(&self.body)?);
        let expected_chain =
            catalog_chain_digest(&self.body.previous_chain_digest, &expected_entry);
        if self.entry_digest != expected_entry || self.chain_digest != expected_chain {
            return Err(corrupt(
                "encrypted replication catalog digest chain is invalid",
            ));
        }
        Ok(())
    }

    pub(crate) fn canonical_bytes(&self, config: EncryptedReplicationConfig) -> Result<Vec<u8>> {
        encode_bounded(self, config.max_catalog_entry_bytes, "catalog entry")
    }

    pub(crate) fn decode_canonical(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let entry: Self = decode_bounded(bytes, config.max_catalog_entry_bytes, "catalog entry")?;
        entry.validate(
            expected_database_id,
            expected_security_domain,
            allowed_key_ids,
            config,
        )?;
        if entry.canonical_bytes(config)? != bytes {
            return Err(corrupt(
                "encrypted replication catalog entry is not canonical",
            ));
        }
        Ok(entry)
    }

    pub(crate) fn parent(&self, descriptor: ControlObjectDescriptor) -> Result<CatalogParent> {
        CatalogParent::new(
            descriptor,
            self.entry_digest.clone(),
            self.chain_digest.clone(),
            self.body.source_state.clone(),
        )
    }

    pub(crate) fn reference(&self) -> &EncryptedPackageReference {
        &self.body.reference
    }

    pub(crate) fn source_state(&self) -> &ReplicationSourceState {
        &self.body.source_state
    }

    pub(crate) fn predecessor_source_state(&self) -> &ReplicationSourceState {
        &self.body.predecessor_source_state
    }

    pub(crate) fn source_before(&self) -> Result<ReplicationSourceState> {
        let mut state = self.body.predecessor_source_state.clone();
        for transition in &self.body.term_transitions {
            state.advance_term(transition)?;
        }
        Ok(state)
    }

    pub(crate) fn term_transitions(&self) -> &[ReplicationTermTransition] {
        &self.body.term_transitions
    }

    pub(crate) fn entry_digest(&self) -> &Digest {
        &self.entry_digest
    }

    pub(crate) fn chain_digest(&self) -> &Digest {
        &self.chain_digest
    }

    pub(crate) fn previous_descriptor(&self) -> Option<&ControlObjectDescriptor> {
        self.body.previous.as_ref()
    }

    pub(crate) fn previous_entry_digest(&self) -> &Digest {
        &self.body.previous_entry_digest
    }

    pub(crate) fn previous_chain_digest(&self) -> &Digest {
        &self.body.previous_chain_digest
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceTailAuthority {
    entry: ControlObjectDescriptor,
    entry_digest: Digest,
    chain_digest: Digest,
    source_state: ReplicationSourceState,
    source_state_digest: Digest,
    reference_digest: Digest,
    package_digest: Digest,
    last_commit_seq: u64,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogRootBoundary {
    format_version: u16,
    available_after: u64,
    predecessor: Option<ControlObjectDescriptor>,
    predecessor_entry_digest: Digest,
    predecessor_chain_digest: Digest,
    predecessor_source_state_digest: Digest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backup_anchor_body_digest: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backup_anchor_file_digest: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_source_head_digest: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_source_file_digest: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reclamation: Option<CatalogReclamationBoundary>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogReclamationBoundary {
    format_version: u16,
    previous_source_head_digest: Digest,
    previous_source_file_digest: Digest,
    retention_state_digest: Digest,
    acknowledgement_floor: u64,
}

impl CatalogRootBoundary {
    fn validate(&self, source: &ReplicationSourceState) -> Result<()> {
        for digest in [
            &self.predecessor_entry_digest,
            &self.predecessor_chain_digest,
            &self.predecessor_source_state_digest,
        ] {
            require_digest(digest, "catalog restore root")?;
        }
        if self.format_version != CATALOG_ROOT_BOUNDARY_FORMAT_VERSION
            || self.available_after < source.seed.base_commit_seq
            || self.available_after >= source.exported_head
        {
            return Err(corrupt(
                "encrypted replication catalog restore root is inconsistent",
            ));
        }
        let restore = [
            self.backup_anchor_body_digest.as_ref(),
            self.backup_anchor_file_digest.as_ref(),
            self.original_source_head_digest.as_ref(),
            self.original_source_file_digest.as_ref(),
        ];
        match (&self.reclamation, restore) {
            (
                None,
                [
                    Some(anchor),
                    Some(anchor_file),
                    Some(source_head),
                    Some(source_file),
                ],
            ) => {
                for digest in [anchor, anchor_file, source_head, source_file] {
                    require_digest(digest, "catalog restore receipt")?;
                }
            }
            (Some(reclamation), [None, None, None, None]) => {
                if self.predecessor.is_none() {
                    return Err(corrupt(
                        "encrypted replication catalog reclamation predecessor is absent",
                    ));
                }
                reclamation.validate(self.available_after)?;
            }
            _ => {
                return Err(corrupt(
                    "encrypted replication catalog root evidence is ambiguous",
                ));
            }
        }
        Ok(())
    }
}

impl CatalogReclamationBoundary {
    fn validate(&self, actual_floor: u64) -> Result<()> {
        for digest in [
            &self.previous_source_head_digest,
            &self.previous_source_file_digest,
            &self.retention_state_digest,
        ] {
            require_digest(digest, "catalog reclamation root")?;
        }
        if self.format_version != 1 || self.acknowledgement_floor < actual_floor {
            return Err(corrupt(
                "encrypted replication catalog reclamation proof is inconsistent",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceHeadBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    hook_trust_snapshot_digest: Digest,
    control_revision: u64,
    state: ReplicationSourceState,
    state_digest: Digest,
    retained_through: u64,
    catalog_entries: u64,
    catalog_physical_bytes: u64,
    pending_term_transitions: Vec<ReplicationTermTransition>,
    tail: Option<SourceTailAuthority>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catalog_root_boundary: Option<CatalogRootBoundary>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedSourceHead {
    body: SourceHeadBody,
    body_digest: Digest,
}

impl fmt::Debug for EncryptedSourceHead {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceHead")
            .field("control_revision", &self.body.control_revision)
            .field("exported_head", &self.body.state.exported_head)
            .field("retained_through", &self.body.retained_through)
            .field("catalog_entries", &self.body.catalog_entries)
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceHead {
    pub(crate) fn from_seed(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        hook_trust_snapshot_digest: Digest,
        state: ReplicationSourceState,
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        state.validate()?;
        if state.exported_head != state.seed.base_commit_seq
            || state.last_package_digest != state.seed.canonical_digest()
        {
            return Err(corrupt(
                "encrypted replication initial source head is not at its seed",
            ));
        }
        let body = SourceHeadBody {
            format_version: SOURCE_HEAD_FORMAT_VERSION,
            database_id,
            security_domain,
            hook_trust_snapshot_digest,
            control_revision: state.revision,
            retained_through: state.seed.base_commit_seq,
            state_digest: state.canonical_digest(),
            state,
            catalog_entries: 0,
            catalog_physical_bytes: 0,
            pending_term_transitions: Vec::new(),
            tail: None,
            catalog_root_boundary: None,
        };
        let head = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        head.validate(
            database_id,
            security_domain,
            &head.body.hook_trust_snapshot_digest,
            &[],
            config,
            true,
        )?;
        head.canonical_bytes(config)?;
        Ok(head)
    }

    pub(crate) fn install_catalog_entry(
        &self,
        entry: &AuthenticatedCatalogEntry,
        descriptor: ControlObjectDescriptor,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        self.validate(
            self.body.database_id,
            self.body.security_domain,
            &self.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        entry.validate(
            self.body.database_id,
            self.body.security_domain,
            allowed_key_ids,
            config,
        )?;
        descriptor.validate(
            self.body.database_id,
            self.body.security_domain,
            ObjectKind::Control,
            allowed_key_ids,
            config.max_catalog_entry_bytes,
            config,
        )?;
        let entry_before = entry.source_before()?;
        let expected_predecessor = match &self.body.tail {
            Some(tail) => &tail.source_state,
            None => {
                if entry.predecessor_source_state()
                    != &ReplicationSourceState::from_seed(self.body.state.seed.clone())?
                {
                    return Err(corrupt(
                        "encrypted replication first catalog predecessor state is invalid",
                    ));
                }
                entry.predecessor_source_state()
            }
        };
        if entry.source_state().revision <= self.body.state.revision
            || entry.body.hook_trust_snapshot_digest != self.body.hook_trust_snapshot_digest
            || entry.predecessor_source_state() != expected_predecessor
            || entry.term_transitions() != self.body.pending_term_transitions
            || entry_before != self.body.state
            || entry.reference().batch().first_commit_seq
                != self.body.state.exported_head.saturating_add(1)
            || entry.reference().batch().previous_package_digest
                != self.body.state.last_package_digest
            || entry.source_state().seed != self.body.state.seed
        {
            return Err(corrupt(
                "encrypted replication catalog entry does not advance source head",
            ));
        }
        if let Some(tail) = &self.body.tail {
            if entry.body.previous_entry_digest != tail.entry_digest
                || entry.body.previous_chain_digest != tail.chain_digest
                || entry.previous_descriptor() != Some(&tail.entry)
            {
                return Err(corrupt(
                    "encrypted replication catalog entry does not extend source tail",
                ));
            }
        } else if entry.previous_descriptor().is_some() {
            return Err(corrupt(
                "encrypted replication first catalog entry has a predecessor",
            ));
        }
        let catalog_entries = self
            .body
            .catalog_entries
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication catalog entry count overflows"))?;
        if catalog_entries > config.max_catalog_entries as u64 {
            return Err(limit(
                "encrypted replication catalog entry limit is exhausted",
            ));
        }
        let catalog_physical_bytes = self
            .body
            .catalog_physical_bytes
            .checked_add(descriptor.binding().physical_bytes)
            .ok_or_else(|| limit("encrypted replication catalog bytes overflow"))?;
        if catalog_physical_bytes > config.max_catalog_bytes {
            return Err(limit(
                "encrypted replication catalog byte limit is exhausted",
            ));
        }
        let state = entry.source_state().clone();
        let reference = entry.reference();
        let body = SourceHeadBody {
            format_version: SOURCE_HEAD_FORMAT_VERSION,
            database_id: self.body.database_id,
            security_domain: self.body.security_domain,
            hook_trust_snapshot_digest: self.body.hook_trust_snapshot_digest.clone(),
            control_revision: self
                .body
                .control_revision
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication control revision overflows"))?,
            state_digest: state.canonical_digest(),
            state,
            retained_through: self.body.retained_through,
            catalog_entries,
            catalog_physical_bytes,
            pending_term_transitions: Vec::new(),
            tail: Some(SourceTailAuthority {
                entry: descriptor,
                entry_digest: entry.entry_digest().clone(),
                chain_digest: entry.chain_digest().clone(),
                source_state: entry.source_state().clone(),
                source_state_digest: entry.source_state().canonical_digest(),
                reference_digest: reference.reference_digest().clone(),
                package_digest: reference.batch().package_digest.clone(),
                last_commit_seq: reference.batch().last_commit_seq,
            }),
            catalog_root_boundary: self.body.catalog_root_boundary.clone(),
        };
        let head = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        head.validate(
            head.body.database_id,
            head.body.security_domain,
            &head.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        head.canonical_bytes(config)?;
        Ok(head)
    }

    fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        expected_hook_trust_snapshot_digest: &Digest,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
        allow_empty_key_policy: bool,
    ) -> Result<()> {
        config.validate()?;
        if !allow_empty_key_policy || !allowed_key_ids.is_empty() {
            validate_allowed_key_policy(allowed_key_ids, config)?;
        }
        require_digest(&self.body.hook_trust_snapshot_digest, "Hook trust snapshot")?;
        require_digest(
            expected_hook_trust_snapshot_digest,
            "expected Hook trust snapshot",
        )?;
        require_digest(&self.body.state_digest, "source state")?;
        require_digest(&self.body_digest, "source head")?;
        self.body.state.validate()?;
        let supported_format = self.body.format_version == SOURCE_HEAD_FORMAT_VERSION
            || (self.body.format_version == SOURCE_HEAD_FORMAT_VERSION_LEGACY
                && self.body.catalog_root_boundary.is_none());
        if !supported_format
            || self.body.database_id != expected_database_id
            || self.body.security_domain != expected_security_domain
            || self.body.hook_trust_snapshot_digest != *expected_hook_trust_snapshot_digest
            || expected_database_id == [0; 16]
            || expected_security_domain == [0; 16]
            || self.body.control_revision < self.body.state.revision
            || self.body.state_digest != self.body.state.canonical_digest()
            || self.body.retained_through < self.body.state.seed.base_commit_seq
            || self.body.retained_through > self.body.state.exported_head
            || self.body.catalog_entries > config.max_catalog_entries as u64
            || self.body.catalog_physical_bytes > config.max_catalog_bytes
            || self.body.pending_term_transitions.len()
                > config.max_term_transitions_per_catalog_entry
            || self.body_digest != Digest::blake3(&encode(&self.body)?)
        {
            return Err(corrupt("encrypted replication source head is inconsistent"));
        }
        if let Some(boundary) = &self.body.catalog_root_boundary {
            boundary.validate(&self.body.state)?;
            if self.body.format_version != SOURCE_HEAD_FORMAT_VERSION
                || self.body.catalog_entries == 0
                || self.body.catalog_physical_bytes == 0
                || self.body.retained_through != boundary.available_after
                || self.body.tail.is_none()
            {
                return Err(corrupt(
                    "encrypted replication catalog restore root differs from source head",
                ));
            }
        }
        let mut proven_state = match &self.body.tail {
            None if self.body.state.exported_head == self.body.state.seed.base_commit_seq
                && self.body.state.last_package_digest
                    == self.body.state.seed.canonical_digest()
                && self.body.catalog_entries == 0
                && self.body.catalog_physical_bytes == 0 =>
            {
                ReplicationSourceState::from_seed(self.body.state.seed.clone())?
            }
            Some(tail)
                if self.body.state.exported_head > self.body.state.seed.base_commit_seq
                    && self.body.catalog_entries > 0
                    && self.body.catalog_physical_bytes > 0 =>
            {
                require_digest(&tail.entry_digest, "source tail entry")?;
                require_digest(&tail.chain_digest, "source tail chain")?;
                require_digest(&tail.source_state_digest, "source tail state")?;
                require_digest(&tail.reference_digest, "source tail reference")?;
                require_digest(&tail.package_digest, "source tail package")?;
                tail.source_state.validate()?;
                tail.entry.validate(
                    expected_database_id,
                    expected_security_domain,
                    ObjectKind::Control,
                    allowed_key_ids,
                    config.max_catalog_entry_bytes,
                    config,
                )?;
                if tail.source_state_digest != tail.source_state.canonical_digest()
                    || tail.source_state.seed != self.body.state.seed
                    || tail.last_commit_seq != tail.source_state.exported_head
                    || tail.package_digest != tail.source_state.last_package_digest
                    || tail.last_commit_seq != self.body.state.exported_head
                    || tail.package_digest != self.body.state.last_package_digest
                {
                    return Err(corrupt(
                        "encrypted replication source tail differs from logical state",
                    ));
                }
                tail.source_state.clone()
            }
            _ => {
                return Err(corrupt(
                    "encrypted replication source tail presence is inconsistent",
                ));
            }
        };
        for transition in &self.body.pending_term_transitions {
            proven_state.advance_term(transition)?;
        }
        if proven_state != self.body.state {
            return Err(corrupt(
                "encrypted replication source pending term proof is inconsistent",
            ));
        }
        Ok(())
    }

    pub(crate) fn canonical_bytes(&self, config: EncryptedReplicationConfig) -> Result<Vec<u8>> {
        encode_bounded(self, config.max_control_bytes, "source head")
    }

    pub(crate) fn decode_canonical(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        expected_hook_trust_snapshot_digest: &Digest,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let head: Self = decode_bounded(bytes, config.max_control_bytes, "source head")?;
        head.validate(
            expected_database_id,
            expected_security_domain,
            expected_hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        if head.canonical_bytes(config)? != bytes {
            return Err(corrupt(
                "encrypted replication source head is not canonical",
            ));
        }
        Ok(head)
    }

    pub(crate) fn state(&self) -> &ReplicationSourceState {
        &self.body.state
    }

    pub(crate) fn advance_term(
        &self,
        transition: &ReplicationTermTransition,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        self.validate(
            self.body.database_id,
            self.body.security_domain,
            &self.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        let mut state = self.body.state.clone();
        state.advance_term(transition)?;
        let mut pending_term_transitions = self.body.pending_term_transitions.clone();
        if pending_term_transitions.len() == config.max_term_transitions_per_catalog_entry {
            return Err(limit(
                "encrypted replication pending term transition limit is exhausted",
            ));
        }
        pending_term_transitions.push(transition.clone());
        let body = SourceHeadBody {
            format_version: SOURCE_HEAD_FORMAT_VERSION,
            database_id: self.body.database_id,
            security_domain: self.body.security_domain,
            hook_trust_snapshot_digest: self.body.hook_trust_snapshot_digest.clone(),
            control_revision: self
                .body
                .control_revision
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication control revision overflows"))?,
            state_digest: state.canonical_digest(),
            state,
            retained_through: self.body.retained_through,
            catalog_entries: self.body.catalog_entries,
            catalog_physical_bytes: self.body.catalog_physical_bytes,
            pending_term_transitions,
            tail: self.body.tail.clone(),
            catalog_root_boundary: self.body.catalog_root_boundary.clone(),
        };
        let head = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        head.validate(
            head.body.database_id,
            head.body.security_domain,
            &head.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        head.canonical_bytes(config)?;
        Ok(head)
    }

    pub(crate) fn body_digest(&self) -> &Digest {
        &self.body_digest
    }

    pub(crate) const fn catalog_entries(&self) -> u64 {
        self.body.catalog_entries
    }

    pub(crate) const fn catalog_physical_bytes(&self) -> u64 {
        self.body.catalog_physical_bytes
    }

    pub(crate) fn pending_term_transitions(&self) -> &[ReplicationTermTransition] {
        &self.body.pending_term_transitions
    }

    pub(crate) fn tail_descriptor(&self) -> Option<&ControlObjectDescriptor> {
        self.body.tail.as_ref().map(|tail| &tail.entry)
    }

    pub(crate) fn tail_entry_digest(&self) -> Option<&Digest> {
        self.body.tail.as_ref().map(|tail| &tail.entry_digest)
    }

    pub(crate) fn tail_chain_digest(&self) -> Option<&Digest> {
        self.body.tail.as_ref().map(|tail| &tail.chain_digest)
    }

    pub(crate) fn tail_reference_digest(&self) -> Option<&Digest> {
        self.body.tail.as_ref().map(|tail| &tail.reference_digest)
    }

    pub(crate) fn require_tail_entry(&self, entry: &AuthenticatedCatalogEntry) -> Result<()> {
        let tail = self
            .body
            .tail
            .as_ref()
            .ok_or_else(|| corrupt("encrypted replication source head has no catalog tail"))?;
        if entry.entry_digest() != &tail.entry_digest
            || entry.chain_digest() != &tail.chain_digest
            || entry.reference().reference_digest() != &tail.reference_digest
            || entry.reference().batch().package_digest != tail.package_digest
            || entry.reference().batch().last_commit_seq != tail.last_commit_seq
            || entry.source_state() != &tail.source_state
        {
            return Err(corrupt(
                "encrypted replication catalog tail differs from source head",
            ));
        }
        Ok(())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the restored root binds every independently authenticated receipt"
    )]
    pub(crate) fn restore_tail_from_backup(
        &self,
        entry: &AuthenticatedCatalogEntry,
        descriptor: &ControlObjectDescriptor,
        source_file: &BackupFileBinding,
        anchor: &EncryptedBackupAnchor,
        anchor_file_digest: Digest,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        self.validate(
            self.body.database_id,
            self.body.security_domain,
            &self.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        self.require_tail_entry(entry)?;
        source_file.validate()?;
        require_digest(&anchor_file_digest, "backup anchor file")?;
        if source_file.relative_path != "SOURCE.head.enc"
            || self.tail_descriptor() != Some(descriptor)
            || anchor.body.availability_mode != BackupAvailabilityMode::TailOnly
            || anchor.body.source_head_file != *source_file
            || anchor.body.source_head_digest != self.body_digest
        {
            return Err(corrupt(
                "encrypted replication restore receipt differs from backup authority",
            ));
        }
        let available_after = entry
            .reference()
            .batch()
            .first_commit_seq
            .checked_sub(1)
            .ok_or_else(|| corrupt("encrypted replication restore range underflows"))?;
        if anchor.body.available_after != available_after {
            return Err(corrupt(
                "encrypted replication restore floor differs from backup anchor",
            ));
        }
        let boundary = CatalogRootBoundary {
            format_version: CATALOG_ROOT_BOUNDARY_FORMAT_VERSION,
            available_after,
            predecessor: entry.previous_descriptor().cloned(),
            predecessor_entry_digest: entry.previous_entry_digest().clone(),
            predecessor_chain_digest: entry.previous_chain_digest().clone(),
            predecessor_source_state_digest: entry.predecessor_source_state().canonical_digest(),
            backup_anchor_body_digest: Some(anchor.body_digest().clone()),
            backup_anchor_file_digest: Some(anchor_file_digest),
            original_source_head_digest: Some(self.body_digest.clone()),
            original_source_file_digest: Some(source_file.digest.clone()),
            reclamation: None,
        };
        boundary.validate(self.state())?;
        let body = SourceHeadBody {
            format_version: SOURCE_HEAD_FORMAT_VERSION,
            database_id: self.body.database_id,
            security_domain: self.body.security_domain,
            hook_trust_snapshot_digest: self.body.hook_trust_snapshot_digest.clone(),
            control_revision: self
                .body
                .control_revision
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication control revision overflows"))?,
            state: self.body.state.clone(),
            state_digest: self.body.state_digest.clone(),
            retained_through: available_after,
            catalog_entries: 1,
            catalog_physical_bytes: descriptor.binding().physical_bytes,
            pending_term_transitions: self.body.pending_term_transitions.clone(),
            tail: self.body.tail.clone(),
            catalog_root_boundary: Some(boundary),
        };
        let restored = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        restored.validate(
            restored.body.database_id,
            restored.body.security_domain,
            &restored.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        restored.canonical_bytes(config)?;
        Ok(restored)
    }

    pub(crate) fn require_catalog_root(
        &self,
        predecessor: Option<&ControlObjectDescriptor>,
        predecessor_entry_digest: Option<&Digest>,
        predecessor_chain_digest: Option<&Digest>,
        first: Option<&AuthenticatedCatalogEntry>,
    ) -> Result<()> {
        match (&self.body.catalog_root_boundary, first) {
            (Some(boundary), Some(first)) => {
                let available_after = first
                    .reference()
                    .batch()
                    .first_commit_seq
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("encrypted replication catalog root underflows"))?;
                if predecessor != boundary.predecessor.as_ref()
                    || predecessor_entry_digest != Some(&boundary.predecessor_entry_digest)
                    || predecessor_chain_digest != Some(&boundary.predecessor_chain_digest)
                    || first.predecessor_source_state().canonical_digest()
                        != boundary.predecessor_source_state_digest
                    || first.previous_descriptor() != boundary.predecessor.as_ref()
                    || first.previous_entry_digest() != &boundary.predecessor_entry_digest
                    || first.previous_chain_digest() != &boundary.predecessor_chain_digest
                    || available_after != boundary.available_after
                {
                    return Err(corrupt(
                        "encrypted replication catalog differs from its restored root",
                    ));
                }
            }
            (None, Some(_)) if predecessor.is_none() => {}
            (None, None)
                if predecessor.is_none()
                    && predecessor_entry_digest.is_none()
                    && predecessor_chain_digest.is_none() => {}
            _ => {
                return Err(corrupt(
                    "encrypted replication catalog root presence is inconsistent",
                ));
            }
        }
        Ok(())
    }

    pub(crate) const fn retained_through(&self) -> u64 {
        self.body.retained_through
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the retained root, acknowledgement proof and prior physical authority stay explicit"
    )]
    pub(crate) fn reclaim_catalog_prefix(
        &self,
        first_retained: &AuthenticatedCatalogEntry,
        first_retained_descriptor: &ControlObjectDescriptor,
        remaining_entries: u64,
        remaining_catalog_bytes: u64,
        acknowledgement_floor: u64,
        retention_state_digest: Digest,
        previous_source_file_digest: Digest,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        self.validate(
            self.body.database_id,
            self.body.security_domain,
            &self.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        first_retained.validate(
            self.body.database_id,
            self.body.security_domain,
            allowed_key_ids,
            config,
        )?;
        first_retained_descriptor.validate(
            self.body.database_id,
            self.body.security_domain,
            ObjectKind::Control,
            allowed_key_ids,
            config.max_catalog_entry_bytes,
            config,
        )?;
        require_digest(&retention_state_digest, "retention reclamation state")?;
        require_digest(&previous_source_file_digest, "previous source file")?;
        let available_after = first_retained
            .reference()
            .batch()
            .first_commit_seq
            .checked_sub(1)
            .ok_or_else(|| corrupt("encrypted replication reclamation floor underflows"))?;
        if available_after <= self.body.retained_through
            || available_after > acknowledgement_floor
            || remaining_entries == 0
            || remaining_entries >= self.body.catalog_entries
            || remaining_catalog_bytes < first_retained_descriptor.binding().physical_bytes
            || remaining_catalog_bytes >= self.body.catalog_physical_bytes
            || first_retained.source_state().seed != self.body.state.seed
        {
            return Err(corrupt(
                "encrypted replication reclamation boundary does not remove an exact prefix",
            ));
        }
        let boundary = CatalogRootBoundary {
            format_version: CATALOG_ROOT_BOUNDARY_FORMAT_VERSION,
            available_after,
            predecessor: first_retained.previous_descriptor().cloned(),
            predecessor_entry_digest: first_retained.previous_entry_digest().clone(),
            predecessor_chain_digest: first_retained.previous_chain_digest().clone(),
            predecessor_source_state_digest: first_retained
                .predecessor_source_state()
                .canonical_digest(),
            backup_anchor_body_digest: None,
            backup_anchor_file_digest: None,
            original_source_head_digest: None,
            original_source_file_digest: None,
            reclamation: Some(CatalogReclamationBoundary {
                format_version: 1,
                previous_source_head_digest: self.body_digest.clone(),
                previous_source_file_digest,
                retention_state_digest,
                acknowledgement_floor,
            }),
        };
        boundary.validate(self.state())?;
        let body = SourceHeadBody {
            format_version: SOURCE_HEAD_FORMAT_VERSION,
            database_id: self.body.database_id,
            security_domain: self.body.security_domain,
            hook_trust_snapshot_digest: self.body.hook_trust_snapshot_digest.clone(),
            control_revision: self
                .body
                .control_revision
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication control revision overflows"))?,
            state: self.body.state.clone(),
            state_digest: self.body.state_digest.clone(),
            retained_through: available_after,
            catalog_entries: remaining_entries,
            catalog_physical_bytes: remaining_catalog_bytes,
            pending_term_transitions: self.body.pending_term_transitions.clone(),
            tail: self.body.tail.clone(),
            catalog_root_boundary: Some(boundary),
        };
        let reclaimed = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        reclaimed.validate(
            reclaimed.body.database_id,
            reclaimed.body.security_domain,
            &reclaimed.body.hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        reclaimed.canonical_bytes(config)?;
        Ok(reclaimed)
    }

    pub(crate) fn reclamation_floor(&self) -> Option<u64> {
        self.body
            .catalog_root_boundary
            .as_ref()
            .filter(|boundary| boundary.reclamation.is_some())
            .map(|boundary| boundary.available_after)
    }

    pub(crate) fn reclamation_prefix_tip(
        &self,
    ) -> Result<Option<(&ControlObjectDescriptor, &Digest, &Digest)>> {
        let Some(boundary) = self
            .body
            .catalog_root_boundary
            .as_ref()
            .filter(|boundary| boundary.reclamation.is_some())
        else {
            return Ok(None);
        };
        let predecessor = boundary.predecessor.as_ref().ok_or_else(|| {
            corrupt("encrypted replication catalog reclamation predecessor is absent")
        })?;
        Ok(Some((
            predecessor,
            &boundary.predecessor_entry_digest,
            &boundary.predecessor_chain_digest,
        )))
    }

    pub(crate) const fn has_catalog_root_boundary(&self) -> bool {
        self.body.catalog_root_boundary.is_some()
    }

    pub(crate) fn require_restore_receipt(
        &self,
        available_after: u64,
        anchor_body_digest: &Digest,
        anchor_file_digest: &Digest,
        source_head_digest: &Digest,
        source_file_digest: &Digest,
    ) -> Result<()> {
        let boundary =
            self.body.catalog_root_boundary.as_ref().ok_or_else(|| {
                corrupt("encrypted replication restored source receipt is absent")
            })?;
        if boundary.reclamation.is_some()
            || boundary.available_after != available_after
            || boundary.backup_anchor_body_digest.as_ref() != Some(anchor_body_digest)
            || boundary.backup_anchor_file_digest.as_ref() != Some(anchor_file_digest)
            || boundary.original_source_head_digest.as_ref() != Some(source_head_digest)
            || boundary.original_source_file_digest.as_ref() != Some(source_file_digest)
        {
            return Err(corrupt(
                "encrypted replication restored source receipt differs from backup",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionHeadBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    control_revision: u64,
    source_state_digest: Digest,
    retained_through: u64,
    state: ReplicationRetentionState,
    state_digest: Digest,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedRetentionHead {
    body: RetentionHeadBody,
    body_digest: Digest,
}

impl fmt::Debug for EncryptedRetentionHead {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedRetentionHead")
            .field("control_revision", &self.body.control_revision)
            .field("retained_through", &self.body.retained_through)
            .field("replicas", &self.body.state.replicas.len())
            .finish_non_exhaustive()
    }
}

impl EncryptedRetentionHead {
    pub(crate) fn initialize(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        source: &EncryptedSourceHead,
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        Self::from_state(
            database_id,
            security_domain,
            source,
            ReplicationRetentionState::new(source.state())?,
            1,
            config,
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "trusted identity and both logical authorities remain explicit"
    )]
    pub(crate) fn from_state(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        source: &EncryptedSourceHead,
        state: ReplicationRetentionState,
        control_revision: u64,
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let body = RetentionHeadBody {
            format_version: RETENTION_HEAD_FORMAT_VERSION,
            database_id,
            security_domain,
            control_revision,
            source_state_digest: source.state().canonical_digest(),
            retained_through: source.retained_through(),
            state_digest: state.canonical_digest(),
            state,
        };
        let head = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        head.validate(database_id, security_domain, source, config)?;
        head.canonical_bytes(config)?;
        Ok(head)
    }

    pub(crate) fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        source: &EncryptedSourceHead,
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        self.validate_unbound(expected_database_id, expected_security_domain, config)?;
        config.validate()?;
        let source_state = source.state();
        source_state.validate()?;
        let state = &self.body.state;
        if self.body.source_state_digest != source_state.canonical_digest()
            || state.lineage_id != source_state.seed.lineage_id
            || state.seed_digest != source_state.seed.canonical_digest()
            || state.source_id != source_state.source_id
            || state.term != source_state.term
            || source.retained_through() < source_state.seed.base_commit_seq
            || source.retained_through() > source_state.exported_head
            || self.body.retained_through != source.retained_through()
        {
            return Err(corrupt(
                "encrypted replication retention head differs from source authority",
            ));
        }
        match state.reclamation_floor()? {
            Some(floor) if self.body.retained_through <= floor => {}
            None => {}
            _ => {
                return Err(corrupt(
                    "encrypted replication retained floor exceeds acknowledgement proof",
                ));
            }
        }
        Ok(())
    }

    fn validate_unbound(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        config.validate()?;
        self.body.state.validate()?;
        require_digest(&self.body.source_state_digest, "retention source")?;
        require_digest(&self.body.state_digest, "retention state")?;
        require_digest(&self.body_digest, "retention head")?;
        if self.body.format_version != RETENTION_HEAD_FORMAT_VERSION
            || expected_database_id == [0; 16]
            || expected_security_domain == [0; 16]
            || self.body.database_id != expected_database_id
            || self.body.security_domain != expected_security_domain
            || self.body.control_revision == 0
            || self.body.state_digest != self.body.state.canonical_digest()
            || self.body_digest != Digest::blake3(&encode(&self.body)?)
        {
            return Err(corrupt(
                "encrypted replication retention head is structurally inconsistent",
            ));
        }
        Ok(())
    }

    pub(crate) fn canonical_bytes(&self, config: EncryptedReplicationConfig) -> Result<Vec<u8>> {
        encode_bounded(self, config.max_control_bytes, "retention head")
    }

    pub(crate) fn decode_canonical(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        source: &EncryptedSourceHead,
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let head: Self = decode_bounded(bytes, config.max_control_bytes, "retention head")?;
        head.validate(
            expected_database_id,
            expected_security_domain,
            source,
            config,
        )?;
        if head.canonical_bytes(config)? != bytes {
            return Err(corrupt(
                "encrypted replication retention head is not canonical",
            ));
        }
        Ok(head)
    }

    pub(crate) fn decode_canonical_unbound(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let head: Self = decode_bounded(bytes, config.max_control_bytes, "retention head")?;
        head.validate_unbound(expected_database_id, expected_security_domain, config)?;
        if head.canonical_bytes(config)? != bytes {
            return Err(corrupt(
                "encrypted replication retention head is not canonical",
            ));
        }
        Ok(head)
    }

    pub(crate) fn state(&self) -> &ReplicationRetentionState {
        &self.body.state
    }

    pub(crate) fn body_digest(&self) -> &Digest {
        &self.body_digest
    }

    pub(crate) fn source_state_digest(&self) -> &Digest {
        &self.body.source_state_digest
    }

    pub(crate) const fn retained_through(&self) -> u64 {
        self.body.retained_through
    }

    pub(crate) const fn control_revision(&self) -> u64 {
        self.body.control_revision
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupAvailabilityMode {
    TailOnly,
    RetainedInventory,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupFileBinding {
    relative_path: String,
    bytes: u64,
    digest: Digest,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetainedBackupEntry {
    catalog_file: BackupFileBinding,
    reference: EncryptedPackageReference,
    package_files: Vec<BackupFileBinding>,
}

impl fmt::Debug for RetainedBackupEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RetainedBackupEntry")
            .field("package_files", &self.package_files.len())
            .finish_non_exhaustive()
    }
}

impl RetainedBackupEntry {
    pub(crate) fn new(
        catalog_file: BackupFileBinding,
        reference: EncryptedPackageReference,
        package_files: Vec<BackupFileBinding>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let entry = Self {
            catalog_file,
            reference,
            package_files,
        };
        entry.validate(database_id, security_domain, allowed_key_ids, config)?;
        Ok(entry)
    }

    fn validate(
        &self,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        self.catalog_file.validate()?;
        self.reference
            .validate(database_id, security_domain, allowed_key_ids, config)?;
        if !self.catalog_file.relative_path.starts_with("catalog/c-")
            || !self.catalog_file.relative_path.ends_with(".enc")
            || self.catalog_file.relative_path[8..].contains('/')
        {
            return Err(corrupt(
                "encrypted replication retained catalog path is invalid",
            ));
        }
        validate_package_members(&self.reference, &self.package_files)
    }

    pub(crate) fn catalog_file(&self) -> &BackupFileBinding {
        &self.catalog_file
    }

    pub(crate) fn reference(&self) -> &EncryptedPackageReference {
        &self.reference
    }

    pub(crate) fn package_files(&self) -> &[BackupFileBinding] {
        &self.package_files
    }
}

impl fmt::Debug for BackupFileBinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BackupFileBinding")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl BackupFileBinding {
    pub(crate) fn new(relative_path: String, bytes: u64, digest: Digest) -> Result<Self> {
        let binding = Self {
            relative_path,
            bytes,
            digest,
        };
        binding.validate()?;
        Ok(binding)
    }

    fn validate(&self) -> Result<()> {
        require_digest(&self.digest, "backup member")?;
        if self.relative_path.is_empty()
            || self.relative_path.len() > 4096
            || self.bytes == 0
            || self.relative_path.starts_with('/')
            || self.relative_path.ends_with('/')
            || self
                .relative_path
                .split('/')
                .any(|part| part.is_empty() || matches!(part, "." | ".."))
            || !self.relative_path.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'-' | b'_')
            })
        {
            return Err(corrupt(
                "encrypted replication backup member binding is invalid",
            ));
        }
        Ok(())
    }

    pub(crate) fn digest(&self) -> &Digest {
        &self.digest
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupAnchorBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    hook_trust_snapshot_digest: Digest,
    key_policy_digest: Digest,
    source_state_digest: Digest,
    source_head_digest: Digest,
    retention_head_digest: Option<Digest>,
    availability_mode: BackupAvailabilityMode,
    available_after: u64,
    source_head_file: BackupFileBinding,
    retention_head_file: Option<BackupFileBinding>,
    tail_catalog_file: Option<BackupFileBinding>,
    tail_reference: Option<EncryptedPackageReference>,
    package_files: Vec<BackupFileBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retained_inventory: Vec<RetainedBackupEntry>,
    total_files: u64,
    total_bytes: u64,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedBackupAnchor {
    body: BackupAnchorBody,
    body_digest: Digest,
}

impl fmt::Debug for EncryptedBackupAnchor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedBackupAnchor")
            .field("availability_mode", &self.body.availability_mode)
            .field("available_after", &self.body.available_after)
            .field("total_files", &self.body.total_files)
            .field("total_bytes", &self.body.total_bytes)
            .finish_non_exhaustive()
    }
}

impl EncryptedBackupAnchor {
    #[expect(
        clippy::too_many_arguments,
        reason = "every frozen authority and physical member remains explicit"
    )]
    pub(crate) fn new(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        hook_trust_snapshot_digest: Digest,
        key_policy_digest: Digest,
        source: &EncryptedSourceHead,
        source_head_file: BackupFileBinding,
        retention: Option<(&EncryptedRetentionHead, BackupFileBinding)>,
        tail: Option<(&AuthenticatedCatalogEntry, BackupFileBinding)>,
        availability_mode: BackupAvailabilityMode,
        package_files: Vec<BackupFileBinding>,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        if availability_mode != BackupAvailabilityMode::TailOnly {
            return Err(corrupt(
                "encrypted replication retained backup requires an explicit inventory",
            ));
        }
        source.validate(
            database_id,
            security_domain,
            &hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        let retention_head = retention.as_ref().map(|(head, _)| *head);
        let retention_head_digest = match retention.as_ref() {
            Some((head, file)) => {
                head.validate(database_id, security_domain, source, config)?;
                file.validate()?;
                Some(head.body_digest().clone())
            }
            None => None,
        };
        let (tail_catalog_file, tail_reference, available_after) = match tail.as_ref() {
            Some((entry, file)) => {
                entry.validate(database_id, security_domain, allowed_key_ids, config)?;
                source.require_tail_entry(entry)?;
                file.validate()?;
                let after = match availability_mode {
                    BackupAvailabilityMode::TailOnly => entry
                        .reference()
                        .batch()
                        .first_commit_seq
                        .checked_sub(1)
                        .ok_or_else(|| corrupt("encrypted replication backup range underflows"))?,
                    BackupAvailabilityMode::RetainedInventory => source.body.retained_through,
                };
                (Some(file.clone()), Some(entry.reference().clone()), after)
            }
            None => {
                if source.state().exported_head != source.state().seed.base_commit_seq {
                    return Err(corrupt(
                        "encrypted replication backup omits its source catalog tail",
                    ));
                }
                (None, None, source.state().seed.base_commit_seq)
            }
        };
        let retention_head_file = retention.as_ref().map(|(_, file)| file.clone());
        let mut total_files = 1_u64;
        let mut total_bytes = source_head_file.bytes;
        for binding in retention_head_file
            .iter()
            .chain(tail_catalog_file.iter())
            .chain(package_files.iter())
        {
            binding.validate()?;
            total_files = total_files
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication backup file count overflows"))?;
            total_bytes = total_bytes
                .checked_add(binding.bytes)
                .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
        }
        if total_files > config.max_backup_files as u64 || total_bytes > config.max_backup_bytes {
            return Err(limit(
                "encrypted replication backup inventory exceeds its limit",
            ));
        }
        validate_backup_members(
            source,
            tail_reference.as_ref(),
            availability_mode,
            &package_files,
        )?;
        let body = BackupAnchorBody {
            format_version: BACKUP_ANCHOR_FORMAT_VERSION,
            database_id,
            security_domain,
            hook_trust_snapshot_digest,
            key_policy_digest,
            source_state_digest: source.state().canonical_digest(),
            source_head_digest: source.body_digest().clone(),
            retention_head_digest,
            availability_mode,
            available_after,
            source_head_file,
            retention_head_file,
            tail_catalog_file,
            tail_reference,
            package_files,
            retained_inventory: Vec::new(),
            total_files,
            total_bytes,
        };
        let anchor = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        anchor.validate(
            database_id,
            security_domain,
            source,
            retention_head,
            &anchor.body.hook_trust_snapshot_digest,
            &anchor.body.key_policy_digest,
            allowed_key_ids,
            config,
        )?;
        anchor.canonical_bytes(config)?;
        Ok(anchor)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "every retained authority and physical member remains explicit"
    )]
    pub(crate) fn new_retained(
        database_id: [u8; 16],
        security_domain: [u8; 16],
        hook_trust_snapshot_digest: Digest,
        key_policy_digest: Digest,
        source: &EncryptedSourceHead,
        source_head_file: BackupFileBinding,
        retention: Option<(&EncryptedRetentionHead, BackupFileBinding)>,
        inventory: Vec<RetainedBackupEntry>,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        source.validate(
            database_id,
            security_domain,
            &hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        source_head_file.validate()?;
        let retention_head = retention.as_ref().map(|(head, _)| *head);
        let retention_head_digest = match retention.as_ref() {
            Some((head, file)) => {
                head.validate(database_id, security_domain, source, config)?;
                file.validate()?;
                Some(head.body_digest().clone())
            }
            None => None,
        };
        let retention_head_file = retention.as_ref().map(|(_, file)| file.clone());
        for entry in &inventory {
            entry.validate(database_id, security_domain, allowed_key_ids, config)?;
        }
        let (tail_catalog_file, tail_reference) = inventory
            .last()
            .map(|entry| {
                (
                    Some(entry.catalog_file.clone()),
                    Some(entry.reference.clone()),
                )
            })
            .unwrap_or((None, None));
        let mut total_files = 1_u64;
        let mut total_bytes = source_head_file.bytes;
        if let Some(file) = &retention_head_file {
            total_files = total_files
                .checked_add(1)
                .ok_or_else(|| limit("encrypted replication backup file count overflows"))?;
            total_bytes = total_bytes
                .checked_add(file.bytes)
                .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
        }
        for entry in &inventory {
            for binding in std::iter::once(&entry.catalog_file).chain(entry.package_files.iter()) {
                total_files = total_files
                    .checked_add(1)
                    .ok_or_else(|| limit("encrypted replication backup file count overflows"))?;
                total_bytes = total_bytes
                    .checked_add(binding.bytes)
                    .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
            }
        }
        if total_files > config.max_backup_files as u64 || total_bytes > config.max_backup_bytes {
            return Err(limit(
                "encrypted replication backup inventory exceeds its limit",
            ));
        }
        let body = BackupAnchorBody {
            format_version: RETAINED_BACKUP_ANCHOR_FORMAT_VERSION,
            database_id,
            security_domain,
            hook_trust_snapshot_digest,
            key_policy_digest,
            source_state_digest: source.state().canonical_digest(),
            source_head_digest: source.body_digest().clone(),
            retention_head_digest,
            availability_mode: BackupAvailabilityMode::RetainedInventory,
            available_after: source.retained_through(),
            source_head_file,
            retention_head_file,
            tail_catalog_file,
            tail_reference,
            package_files: Vec::new(),
            retained_inventory: inventory,
            total_files,
            total_bytes,
        };
        let anchor = Self {
            body_digest: Digest::blake3(&encode(&body)?),
            body,
        };
        anchor.validate(
            database_id,
            security_domain,
            source,
            retention_head,
            &anchor.body.hook_trust_snapshot_digest,
            &anchor.body.key_policy_digest,
            allowed_key_ids,
            config,
        )?;
        anchor.canonical_bytes(config)?;
        Ok(anchor)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "restore supplies every independently authenticated authority"
    )]
    pub(crate) fn validate(
        &self,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        source: &EncryptedSourceHead,
        retention: Option<&EncryptedRetentionHead>,
        expected_hook_trust_snapshot_digest: &Digest,
        expected_key_policy_digest: &Digest,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<()> {
        config.validate()?;
        source.validate(
            expected_database_id,
            expected_security_domain,
            expected_hook_trust_snapshot_digest,
            allowed_key_ids,
            config,
            false,
        )?;
        for digest in [
            &self.body.hook_trust_snapshot_digest,
            &self.body.key_policy_digest,
            &self.body.source_state_digest,
            &self.body.source_head_digest,
            &self.body_digest,
        ] {
            require_digest(digest, "backup anchor")?;
        }
        require_digest(expected_key_policy_digest, "expected key policy")?;
        self.body.source_head_file.validate()?;
        if self.body.source_head_file.relative_path != "SOURCE.head.enc"
            || self
                .body
                .retention_head_file
                .as_ref()
                .is_some_and(|file| file.relative_path != "RETENTION.head.enc")
            || self.body.tail_catalog_file.as_ref().is_some_and(|file| {
                !file.relative_path.starts_with("catalog/c-")
                    || !file.relative_path.ends_with(".enc")
                    || file.relative_path[8..].contains('/')
            })
        {
            return Err(corrupt(
                "encrypted replication backup control member path is invalid",
            ));
        }
        let supported_format = matches!(
            (self.body.format_version, self.body.availability_mode),
            (
                BACKUP_ANCHOR_FORMAT_VERSION,
                BackupAvailabilityMode::TailOnly
            ) | (
                RETAINED_BACKUP_ANCHOR_FORMAT_VERSION,
                BackupAvailabilityMode::RetainedInventory
            )
        );
        if !supported_format
            || self.body.database_id != expected_database_id
            || self.body.security_domain != expected_security_domain
            || self.body.hook_trust_snapshot_digest != source.body.hook_trust_snapshot_digest
            || self.body.hook_trust_snapshot_digest != *expected_hook_trust_snapshot_digest
            || self.body.key_policy_digest != *expected_key_policy_digest
            || self.body.source_state_digest != source.state().canonical_digest()
            || self.body.source_head_digest != *source.body_digest()
            || self.body.total_files == 0
            || self.body.total_files > config.max_backup_files as u64
            || self.body.total_bytes > config.max_backup_bytes
            || self.body.body_file_count()? != self.body.total_files
            || self.body.body_byte_count()? != self.body.total_bytes
            || self.body_digest != Digest::blake3(&encode(&self.body)?)
        {
            return Err(corrupt(
                "encrypted replication backup anchor is inconsistent",
            ));
        }
        match (
            retention,
            &self.body.retention_head_digest,
            &self.body.retention_head_file,
        ) {
            (Some(head), Some(digest), Some(file)) => {
                head.validate(
                    expected_database_id,
                    expected_security_domain,
                    source,
                    config,
                )?;
                file.validate()?;
                if digest != head.body_digest() {
                    return Err(corrupt(
                        "encrypted replication backup retention binding differs",
                    ));
                }
            }
            (None, None, None) => {}
            _ => {
                return Err(corrupt(
                    "encrypted replication backup retention presence differs",
                ));
            }
        }
        match (&self.body.tail_reference, &self.body.tail_catalog_file) {
            (Some(reference), Some(file)) => {
                reference.validate(
                    expected_database_id,
                    expected_security_domain,
                    allowed_key_ids,
                    config,
                )?;
                file.validate()?;
                if reference.batch().last_commit_seq != source.state().exported_head
                    || reference.batch().package_digest != source.state().last_package_digest
                {
                    return Err(corrupt(
                        "encrypted replication backup tail differs from source state",
                    ));
                }
                let expected_after = match self.body.availability_mode {
                    BackupAvailabilityMode::TailOnly => reference
                        .batch()
                        .first_commit_seq
                        .checked_sub(1)
                        .ok_or_else(|| corrupt("encrypted replication backup range underflows"))?,
                    BackupAvailabilityMode::RetainedInventory => source.body.retained_through,
                };
                if self.body.available_after != expected_after {
                    return Err(corrupt(
                        "encrypted replication backup availability floor differs",
                    ));
                }
            }
            (None, None)
                if source.state().exported_head == source.state().seed.base_commit_seq
                    && self.body.available_after == source.state().seed.base_commit_seq => {}
            _ => {
                return Err(corrupt(
                    "encrypted replication backup tail presence differs",
                ));
            }
        }
        match self.body.availability_mode {
            BackupAvailabilityMode::TailOnly => {
                if !self.body.retained_inventory.is_empty() {
                    return Err(corrupt(
                        "encrypted replication tail backup contains a retained inventory",
                    ));
                }
                validate_backup_members(
                    source,
                    self.body.tail_reference.as_ref(),
                    self.body.availability_mode,
                    &self.body.package_files,
                )?;
            }
            BackupAvailabilityMode::RetainedInventory => {
                if !self.body.package_files.is_empty() {
                    return Err(corrupt(
                        "encrypted replication retained backup uses a flat package inventory",
                    ));
                }
                validate_retained_inventory(
                    source,
                    &self.body.retained_inventory,
                    expected_database_id,
                    expected_security_domain,
                    allowed_key_ids,
                    config,
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn canonical_bytes(&self, config: EncryptedReplicationConfig) -> Result<Vec<u8>> {
        encode_bounded(self, config.max_backup_anchor_bytes, "backup anchor")
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "restore supplies every independently authenticated authority"
    )]
    pub(crate) fn decode_canonical(
        bytes: &[u8],
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
        source: &EncryptedSourceHead,
        retention: Option<&EncryptedRetentionHead>,
        expected_hook_trust_snapshot_digest: &Digest,
        expected_key_policy_digest: &Digest,
        allowed_key_ids: &[&str],
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let anchor: Self = decode_bounded(bytes, config.max_backup_anchor_bytes, "backup anchor")?;
        anchor.validate(
            expected_database_id,
            expected_security_domain,
            source,
            retention,
            expected_hook_trust_snapshot_digest,
            expected_key_policy_digest,
            allowed_key_ids,
            config,
        )?;
        if anchor.canonical_bytes(config)? != bytes {
            return Err(corrupt(
                "encrypted replication backup anchor is not canonical",
            ));
        }
        Ok(anchor)
    }

    pub(crate) fn body_digest(&self) -> &Digest {
        &self.body_digest
    }

    pub(crate) const fn availability_mode(&self) -> BackupAvailabilityMode {
        self.body.availability_mode
    }

    pub(crate) const fn available_after(&self) -> u64 {
        self.body.available_after
    }

    pub(crate) fn require_exact_files(&self, files: &[BackupFileBinding]) -> Result<()> {
        let mut expected = Vec::new();
        let expected_files = usize::try_from(self.body.total_files)
            .map_err(|_| limit("encrypted replication backup file count exceeds address space"))?;
        expected
            .try_reserve_exact(expected_files)
            .map_err(|_| limit("encrypted replication backup file allocation failed"))?;
        expected.push(self.body.source_head_file.clone());
        expected.extend(self.body.retention_head_file.iter().cloned());
        match self.body.availability_mode {
            BackupAvailabilityMode::TailOnly => {
                expected.extend(self.body.tail_catalog_file.iter().cloned());
                expected.extend(self.body.package_files.iter().cloned());
            }
            BackupAvailabilityMode::RetainedInventory => {
                for entry in &self.body.retained_inventory {
                    expected.push(entry.catalog_file.clone());
                    expected.extend(entry.package_files.iter().cloned());
                }
            }
        }
        expected.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        let mut actual = files.to_vec();
        actual.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        if actual != expected {
            return Err(corrupt(
                "encrypted replication backup files differ from anchor inventory",
            ));
        }
        Ok(())
    }

    pub(crate) fn require_exact_files_without_retention(
        &self,
        files: &[BackupFileBinding],
    ) -> Result<()> {
        let mut expected = Vec::new();
        expected.push(self.body.source_head_file.clone());
        match self.body.availability_mode {
            BackupAvailabilityMode::TailOnly => {
                expected.extend(self.body.tail_catalog_file.iter().cloned());
                expected.extend(self.body.package_files.iter().cloned());
            }
            BackupAvailabilityMode::RetainedInventory => {
                for entry in &self.body.retained_inventory {
                    expected.push(entry.catalog_file.clone());
                    expected.extend(entry.package_files.iter().cloned());
                }
            }
        }
        expected.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        let mut actual = files.to_vec();
        actual.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        if actual != expected {
            return Err(corrupt(
                "encrypted replication backup non-retention files differ from anchor inventory",
            ));
        }
        Ok(())
    }

    pub(crate) fn require_retained_inventory(
        &self,
        inventory: &[RetainedBackupEntry],
    ) -> Result<()> {
        if self.body.availability_mode != BackupAvailabilityMode::RetainedInventory
            || self.body.retained_inventory != inventory
        {
            return Err(corrupt(
                "encrypted replication retained inventory differs from anchor",
            ));
        }
        Ok(())
    }
}

impl BackupAnchorBody {
    fn body_file_count(&self) -> Result<u64> {
        if self.availability_mode == BackupAvailabilityMode::RetainedInventory {
            return self.retained_inventory.iter().try_fold(
                1_u64 + u64::from(self.retention_head_file.is_some()),
                |total, entry| {
                    total
                        .checked_add(1)
                        .and_then(|value| value.checked_add(entry.package_files.len() as u64))
                        .ok_or_else(|| limit("encrypted replication backup file count overflows"))
                },
            );
        }
        let optional = u64::from(self.retention_head_file.is_some())
            .checked_add(u64::from(self.tail_catalog_file.is_some()))
            .ok_or_else(|| limit("encrypted replication backup file count overflows"))?;
        1_u64
            .checked_add(optional)
            .and_then(|value| value.checked_add(self.package_files.len() as u64))
            .ok_or_else(|| limit("encrypted replication backup file count overflows"))
    }

    fn body_byte_count(&self) -> Result<u64> {
        if self.availability_mode == BackupAvailabilityMode::RetainedInventory {
            let fixed = self.retention_head_file.iter().try_fold(
                self.source_head_file.bytes,
                |total, file| {
                    total
                        .checked_add(file.bytes)
                        .ok_or_else(|| limit("encrypted replication backup bytes overflow"))
                },
            )?;
            return self
                .retained_inventory
                .iter()
                .try_fold(fixed, |total, entry| {
                    std::iter::once(&entry.catalog_file)
                        .chain(entry.package_files.iter())
                        .try_fold(total, |sum, file| {
                            sum.checked_add(file.bytes)
                                .ok_or_else(|| limit("encrypted replication backup bytes overflow"))
                        })
                });
        }
        self.retention_head_file
            .iter()
            .chain(self.tail_catalog_file.iter())
            .chain(self.package_files.iter())
            .try_fold(self.source_head_file.bytes, |total, file| {
                total
                    .checked_add(file.bytes)
                    .ok_or_else(|| limit("encrypted replication backup bytes overflow"))
            })
    }
}

fn validate_backup_members(
    source: &EncryptedSourceHead,
    tail: Option<&EncryptedPackageReference>,
    mode: BackupAvailabilityMode,
    files: &[BackupFileBinding],
) -> Result<()> {
    for (index, file) in files.iter().enumerate() {
        file.validate()?;
        if files[..index]
            .iter()
            .any(|earlier| earlier.relative_path == file.relative_path)
        {
            return Err(corrupt("encrypted replication backup member is duplicated"));
        }
    }
    match tail {
        Some(reference) => {
            validate_package_members(reference, files)?;
            if mode == BackupAvailabilityMode::TailOnly && files.len() != 3 {
                return Err(corrupt(
                    "encrypted replication tail-only backup has extra package members",
                ));
            }
        }
        None if files.is_empty()
            && source.state().exported_head == source.state().seed.base_commit_seq => {}
        None => {
            return Err(corrupt(
                "encrypted replication backup package inventory lacks a tail",
            ));
        }
    }
    Ok(())
}

fn validate_package_members(
    reference: &EncryptedPackageReference,
    files: &[BackupFileBinding],
) -> Result<()> {
    if files.len() != 3 {
        return Err(corrupt(
            "encrypted replication backup package member count is invalid",
        ));
    }
    let directory = format!("packages/{}", reference.directory_name());
    for member in ["LOCATOR", "PHYSICAL-MANIFEST.enc", "PAYLOAD.enc"] {
        let path = format!("{directory}/{member}");
        if files
            .iter()
            .filter(|file| file.relative_path == path)
            .count()
            != 1
        {
            return Err(corrupt(
                "encrypted replication backup omits or duplicates a package member",
            ));
        }
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "retained inventory validation keeps the full trusted context explicit"
)]
fn validate_retained_inventory(
    source: &EncryptedSourceHead,
    inventory: &[RetainedBackupEntry],
    database_id: [u8; 16],
    security_domain: [u8; 16],
    allowed_key_ids: &[&str],
    config: EncryptedReplicationConfig,
) -> Result<()> {
    let expected = usize::try_from(source.catalog_entries())
        .map_err(|_| limit("encrypted replication retained count exceeds address space"))?;
    if inventory.len() != expected {
        return Err(corrupt(
            "encrypted replication retained inventory count differs from source",
        ));
    }
    if inventory.is_empty() {
        if source.state().exported_head != source.state().seed.base_commit_seq
            || source.catalog_physical_bytes() != 0
            || source.retained_through() != source.state().seed.base_commit_seq
        {
            return Err(corrupt(
                "encrypted replication empty retained inventory differs from source",
            ));
        }
        return Ok(());
    }
    let mut catalog_bytes = 0_u64;
    let mut all_paths: Vec<&str> = Vec::new();
    for entry in inventory {
        entry.validate(database_id, security_domain, allowed_key_ids, config)?;
        catalog_bytes = catalog_bytes
            .checked_add(entry.catalog_file.bytes)
            .ok_or_else(|| limit("encrypted replication retained catalog bytes overflow"))?;
        for file in std::iter::once(&entry.catalog_file).chain(entry.package_files.iter()) {
            if all_paths.contains(&file.relative_path.as_str()) {
                return Err(corrupt(
                    "encrypted replication retained inventory member is duplicated",
                ));
            }
            all_paths.push(&file.relative_path);
        }
    }
    if catalog_bytes != source.catalog_physical_bytes() {
        return Err(corrupt(
            "encrypted replication retained catalog bytes differ from source",
        ));
    }
    let first = inventory.first().expect("non-empty retained inventory");
    let available_after = first
        .reference
        .batch()
        .first_commit_seq
        .checked_sub(1)
        .ok_or_else(|| corrupt("encrypted replication retained range underflows"))?;
    if available_after != source.retained_through() {
        return Err(corrupt(
            "encrypted replication retained inventory starts after the wrong floor",
        ));
    }
    for pair in inventory.windows(2) {
        let previous = pair[0].reference.batch();
        let next = pair[1].reference.batch();
        if next.first_commit_seq != previous.last_commit_seq.saturating_add(1)
            || next.previous_package_digest != previous.package_digest
            || next.seed_digest != previous.seed_digest
        {
            return Err(corrupt(
                "encrypted replication retained package chain is discontinuous",
            ));
        }
    }
    let last = inventory.last().expect("non-empty retained inventory");
    if Some(last.reference.reference_digest()) != source.tail_reference_digest()
        || last.reference.batch().last_commit_seq != source.state().exported_head
        || last.reference.batch().package_digest != source.state().last_package_digest
    {
        return Err(corrupt(
            "encrypted replication retained inventory tail differs from source",
        ));
    }
    Ok(())
}

fn catalog_chain_digest(previous: &Digest, entry: &Digest) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CHAIN_DOMAIN);
    update_digest(&mut hasher, previous);
    update_digest(&mut hasher, entry);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}

fn require_digest(digest: &Digest, name: &str) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(corrupt(format!(
            "encrypted replication {name} digest is invalid"
        )));
    }
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| corrupt("encrypted replication control encoding failed"))
}

fn encode_bounded(value: &impl Serialize, maximum: u64, name: &str) -> Result<Vec<u8>> {
    let bytes = encode(value)?;
    if bytes.is_empty() || bytes.len() as u64 > maximum {
        return Err(limit(format!(
            "encrypted replication {name} exceeds its byte limit"
        )));
    }
    Ok(bytes)
}

fn decode_bounded<T: DeserializeOwned>(bytes: &[u8], maximum: u64, name: &str) -> Result<T> {
    if bytes.is_empty() || bytes.len() as u64 > maximum {
        return Err(limit(format!(
            "encrypted replication {name} exceeds its byte limit"
        )));
    }
    serde_json::from_slice(bytes)
        .map_err(|_| corrupt(format!("encrypted replication {name} is invalid")))
}

#[cfg(test)]
mod tests;
