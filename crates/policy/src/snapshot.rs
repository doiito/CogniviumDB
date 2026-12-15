use std::collections::BTreeMap;
use std::fmt;

use crate::{
    ObjectKind, PolicyError,
    model::{Configuration, valid_action, valid_identifier},
};

pub const MAXIMUM_POLICY_BYTES: usize = 1024 * 1024;
pub const MAXIMUM_RULES: usize = 256;
pub const MAXIMUM_POLICY_FIELD_NAMES: usize = 64;
pub(crate) const MAXIMUM_SELECTOR_VALUES: usize = MAXIMUM_POLICY_FIELD_NAMES;
pub(crate) const MAXIMUM_LABELS: usize = 32;

pub struct PolicySnapshot {
    pub(crate) configuration: Configuration,
    digest: [u8; 32],
}

/// Bounded metadata derived from one published policy and an authenticated
/// identity supplied by the caller. This value grants no mutation authority.
#[derive(Clone, PartialEq, Eq)]
pub struct CreatedLabelMetadata {
    owner: String,
    workspace: Option<String>,
    classification: String,
    source: String,
    labels: BTreeMap<String, String>,
}

/// Fixed-size authority binding for the published part of creation labels.
/// The authenticated owner and workspace are checked separately at write time.
pub fn creation_defaults_digest(
    classification: &str,
    source: &str,
    labels: &BTreeMap<String, String>,
) -> [u8; 32] {
    fn field(hasher: &mut blake3::Hasher, bytes: &[u8]) {
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.object-policy.create-defaults.v1\0");
    field(&mut hasher, classification.as_bytes());
    field(&mut hasher, source.as_bytes());
    hasher.update(&(labels.len() as u64).to_le_bytes());
    for (key, value) in labels {
        field(&mut hasher, key.as_bytes());
        field(&mut hasher, value.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

impl fmt::Debug for CreatedLabelMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CreatedLabelMetadata([REDACTED])")
    }
}

impl CreatedLabelMetadata {
    pub fn owner(&self) -> &str {
        &self.owner
    }
    pub fn workspace(&self) -> Option<&str> {
        self.workspace.as_deref()
    }
    pub fn classification(&self) -> &str {
        &self.classification
    }
    pub fn source(&self) -> &str {
        &self.source
    }
    pub fn labels(&self) -> &BTreeMap<String, String> {
        &self.labels
    }
}

impl fmt::Debug for PolicySnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PolicySnapshot")
            .field("generation", &self.generation())
            .field("rule_count", &self.configuration.rules.len())
            .finish_non_exhaustive()
    }
}

impl PolicySnapshot {
    pub fn tenant(&self) -> &str {
        &self.configuration.tenant
    }

    /// Parses exactly one bounded configuration. Duplicate object members,
    /// unknown fields and excessive structure are rejected before publication.
    pub fn from_json(bytes: &[u8]) -> Result<Self, PolicyError> {
        let value =
            cognivium_strict_json::parse_strict_json(bytes, MAXIMUM_POLICY_BYTES, 12, 65_536)
                .map_err(|_| PolicyError::InvalidPolicy)?;
        let mut configuration: Configuration =
            serde_json::from_value(value).map_err(|_| PolicyError::InvalidPolicy)?;
        validate(&configuration)?;
        configuration.rules.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        if configuration.rules.windows(2).any(|r| r[0].id == r[1].id) {
            return Err(PolicyError::InvalidPolicy);
        }
        let canonical =
            serde_json::to_vec(&configuration).map_err(|_| PolicyError::InvalidPolicy)?;
        if canonical.len() > MAXIMUM_POLICY_BYTES {
            return Err(PolicyError::InvalidPolicy);
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"cognivium.object-policy.v1\0");
        hash.update(&canonical);
        Ok(Self {
            configuration,
            digest: *hash.finalize().as_bytes(),
        })
    }

    pub fn generation(&self) -> u64 {
        self.configuration.generation
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn creation_defaults_digest(&self) -> Option<[u8; 32]> {
        self.configuration.create_defaults.as_ref().map(|defaults| {
            creation_defaults_digest(&defaults.classification, &defaults.source, &defaults.labels)
        })
    }

    /// The write coordinator must pass the subject and workspace captured by
    /// its original authenticated request, then pin this snapshot's digest in
    /// the durable application. Business attributes cannot enter this method.
    pub fn derive_create_labels(
        &self,
        subject: &str,
        workspace: Option<&str>,
    ) -> Result<CreatedLabelMetadata, PolicyError> {
        if !valid_identifier(subject) || workspace.is_some_and(|v| !valid_identifier(v)) {
            return Err(PolicyError::InvalidContext);
        }
        let defaults = self
            .configuration
            .create_defaults
            .as_ref()
            .ok_or(PolicyError::AccessDenied)?;
        Ok(CreatedLabelMetadata {
            owner: subject.to_owned(),
            workspace: workspace.map(str::to_owned),
            classification: defaults.classification.clone(),
            source: defaults.source.clone(),
            labels: defaults.labels.clone(),
        })
    }
}

fn validate(c: &Configuration) -> Result<(), PolicyError> {
    let invalid = || PolicyError::InvalidPolicy;
    if c.format != "cognivium.object-policy.v1"
        || !valid_identifier(&c.tenant)
        || c.generation == 0
        || c.rules.len() > MAXIMUM_RULES
    {
        return Err(invalid());
    }
    if c.create_defaults.as_ref().is_some_and(|defaults| {
        !valid_identifier(&defaults.classification)
            || !valid_identifier(&defaults.source)
            || defaults.labels.len() > MAXIMUM_LABELS
            || defaults
                .labels
                .iter()
                .any(|(key, value)| !valid_identifier(key) || !valid_identifier(value))
    }) {
        return Err(invalid());
    }
    for r in &c.rules {
        if !valid_identifier(&r.id)
            || r.actions.is_empty()
            || r.actions.len() > MAXIMUM_SELECTOR_VALUES
            || !r.actions.iter().all(|v| valid_action(v))
            || r.fields.all != r.fields.names.is_empty()
            || r.fields.names.len() > MAXIMUM_SELECTOR_VALUES
            || !r.fields.names.iter().all(|v| valid_identifier(v))
        {
            return Err(invalid());
        }
        let s = &r.selector;
        for set in [
            &s.ids,
            &s.subjects,
            &s.agents,
            &s.purposes,
            &s.workspaces,
            &s.classifications,
            &s.sources,
            &s.owners,
        ] {
            if set.len() > MAXIMUM_SELECTOR_VALUES || !set.iter().all(|v| valid_identifier(v)) {
                return Err(invalid());
            }
        }
        if s.labels.len() > MAXIMUM_LABELS
            || s.labels
                .iter()
                .any(|(k, v)| !valid_identifier(k) || !valid_identifier(v))
            || s.relationship_types.len() > MAXIMUM_SELECTOR_VALUES
            || !s.relationship_types.iter().all(|v| valid_identifier(v))
            || (!s.relationship_types.is_empty() || !s.relationship_directions.is_empty())
                && s.kinds.iter().any(|kind| *kind != ObjectKind::Relationship)
        {
            return Err(invalid());
        }
    }
    Ok(())
}
