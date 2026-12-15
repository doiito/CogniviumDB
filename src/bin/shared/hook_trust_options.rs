//! Immutable, operator-owned Hook verification roots for daemon and maintenance.
use std::{fmt, path::PathBuf};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use clap::Args;
use cognivium_common::{Result, StableError};
use cognivium_hook_ir::{
    HookTrustSnapshotV2, MAX_TRUST_ROOTS, TrustHead, TrustLineage, TrustedKey, TrustedKeys,
};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_FILE_BYTES: u64 = 64 * 1024;
const LABEL: &str = "Hook trust roots";

#[derive(Debug, Clone, Args)]
pub(crate) struct HookTrustOptions {
    /// Immutable private JSON file containing operator Hook verification roots.
    #[arg(long, env = "COGNIVIUM_HOOK_TRUST_FILE", global = true)]
    pub(crate) hook_trust_file: Option<PathBuf>,
}

#[derive(Deserialize)]
struct FormatProbe {
    format: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DocumentV1 {
    format: String,
    roots: Vec<Root>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DocumentV2 {
    format: String,
    roots: Vec<Root>,
    lineages: Vec<Lineage>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Root {
    tenant: String,
    key_id: String,
    public_key_base64: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Lineage {
    tenant: String,
    genesis_key_id: String,
    accepted_heads: Vec<Head>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Head {
    generation: u64,
    #[serde(default)]
    transition_digest_base64: Option<String>,
    active_key_id: String,
}

#[derive(Debug, Clone)]
pub(crate) enum ParsedHookTrust {
    V1(TrustedKeys),
    V2(HookTrustSnapshotV2),
}

impl ParsedHookTrust {
    pub(crate) fn apply_to(&self, config: &mut cogniviumdb::engine::DatabaseConfig) {
        match self {
            Self::V1(roots) => {
                config.hook_trust_roots = roots.clone();
                config.hook_trust_snapshot = None;
            }
            Self::V2(snapshot) => {
                config.hook_trust_roots = TrustedKeys::default();
                config.hook_trust_snapshot = Some(snapshot.clone());
            }
        }
    }

    pub(crate) fn semantic_digest(&self) -> Result<String> {
        let digest = match self {
            Self::V1(roots) => roots.canonical_digest(),
            Self::V2(snapshot) => snapshot.canonical_digest(),
        }
        .map_err(|_| invalid())?;
        Ok(digest.value)
    }

    pub(crate) fn legacy_roots(&self) -> Option<&TrustedKeys> {
        match self {
            Self::V1(roots) => Some(roots),
            Self::V2(_) => None,
        }
    }

    pub(crate) fn snapshot(&self) -> Option<&HookTrustSnapshotV2> {
        match self {
            Self::V1(_) => None,
            Self::V2(snapshot) => Some(snapshot),
        }
    }
}

pub(crate) struct LoadedHookTrust {
    path: PathBuf,
    bytes: Vec<u8>,
    identity: cognivium_private_file::PrivateFileIdentity,
    parsed: ParsedHookTrust,
}

impl LoadedHookTrust {
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    pub(crate) fn identity(&self) -> &cognivium_private_file::PrivateFileIdentity {
        &self.identity
    }

    pub(crate) fn parsed(&self) -> &ParsedHookTrust {
        &self.parsed
    }
}

impl fmt::Debug for LoadedHookTrust {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LoadedHookTrust")
            .field("path", &"[REDACTED]")
            .field("bytes", &self.bytes.len())
            .field("identity", &self.identity)
            .field("parsed", &self.parsed)
            .finish()
    }
}

fn invalid() -> StableError {
    StableError::new(
        "HOOK_TRUST_FILE",
        "Hook trust file is unavailable or invalid",
    )
}

pub(crate) fn decode(text: &str) -> Result<ParsedHookTrust> {
    let probe: FormatProbe = serde_json::from_str(text).map_err(|_| invalid())?;
    match probe.format.as_str() {
        "cognivium.hook-trust.v1" => decode_v1(text),
        "cognivium.hook-trust.v2" => decode_v2(text),
        _ => Err(invalid()),
    }
}

pub(crate) fn decode_bytes(bytes: &[u8]) -> Result<ParsedHookTrust> {
    let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    decode(text)
}

pub(crate) fn encode_v2(snapshot: &HookTrustSnapshotV2) -> Result<Vec<u8>> {
    let roots = snapshot
        .roots()
        .operator_roots()
        .map(|(tenant, key_id, public_key)| Root {
            tenant: tenant.to_owned(),
            key_id: key_id.to_owned(),
            public_key_base64: STANDARD_NO_PAD.encode(public_key),
        })
        .collect();
    let lineages = snapshot
        .lineages()
        .map(|(tenant, lineage)| Lineage {
            tenant: tenant.to_owned(),
            genesis_key_id: lineage.genesis_key_id().to_owned(),
            accepted_heads: lineage
                .accepted_heads()
                .iter()
                .map(|head| Head {
                    generation: head.generation(),
                    transition_digest_base64: head
                        .transition_digest()
                        .map(|digest| STANDARD_NO_PAD.encode(digest)),
                    active_key_id: head.active_key_id().to_owned(),
                })
                .collect(),
        })
        .collect();
    let mut encoded = serde_json::to_vec_pretty(&DocumentV2 {
        format: "cognivium.hook-trust.v2".into(),
        roots,
        lineages,
    })
    .map_err(|_| invalid())?;
    encoded.push(b'\n');
    if encoded.len() as u64 > MAX_FILE_BYTES {
        return Err(invalid());
    }
    Ok(encoded)
}

fn decode_v1(text: &str) -> Result<ParsedHookTrust> {
    let document: DocumentV1 = serde_json::from_str(text).map_err(|_| invalid())?;
    if document.format != "cognivium.hook-trust.v1" {
        return Err(invalid());
    }
    Ok(ParsedHookTrust::V1(decode_roots(document.roots)?))
}

fn decode_v2(text: &str) -> Result<ParsedHookTrust> {
    let document: DocumentV2 = serde_json::from_str(text).map_err(|_| invalid())?;
    if document.format != "cognivium.hook-trust.v2" || document.lineages.len() > MAX_TRUST_ROOTS {
        return Err(invalid());
    }
    let roots = decode_roots(document.roots)?;
    let mut lineages = Vec::with_capacity(document.lineages.len());
    for lineage in document.lineages {
        let mut heads = Vec::with_capacity(lineage.accepted_heads.len());
        for head in lineage.accepted_heads {
            let transition_digest = decode_transition_digest(
                head.generation,
                head.transition_digest_base64.as_deref(),
            )?;
            heads.push(match transition_digest {
                None => TrustHead::genesis(head.active_key_id),
                Some(digest) => {
                    TrustHead::from_transition(head.generation, digest, head.active_key_id)
                }
            });
        }
        lineages.push(
            TrustLineage::new(lineage.tenant, lineage.genesis_key_id, heads, &roots)
                .map_err(|_| invalid())?,
        );
    }
    Ok(ParsedHookTrust::V2(
        HookTrustSnapshotV2::new(roots, lineages).map_err(|_| invalid())?,
    ))
}

fn decode_roots(source: Vec<Root>) -> Result<TrustedKeys> {
    if source.len() > MAX_TRUST_ROOTS {
        return Err(invalid());
    }
    let mut roots = Vec::with_capacity(source.len());
    for root in source {
        roots.push(TrustedKey {
            tenant: root.tenant,
            key_id: root.key_id,
            public_key: decode_32(&root.public_key_base64)?,
        });
    }
    TrustedKeys::from_operator_roots(roots).map_err(|_| invalid())
}

fn decode_transition_digest(generation: u64, encoded: Option<&str>) -> Result<Option<[u8; 32]>> {
    match (generation, encoded) {
        (0, None) => Ok(None),
        (0, Some(_)) | (_, None) => Err(invalid()),
        (_, Some(value)) => {
            let digest = decode_32(value)?;
            if digest == [0; 32] {
                return Err(invalid());
            }
            Ok(Some(digest))
        }
    }
}

fn decode_32(encoded: &str) -> Result<[u8; 32]> {
    if encoded.len() != 43 || !encoded.is_ascii() {
        return Err(invalid());
    }
    let decoded = STANDARD_NO_PAD
        .decode(encoded.as_bytes())
        .map_err(|_| invalid())?;
    if STANDARD_NO_PAD.encode(&decoded) != encoded {
        return Err(invalid());
    }
    decoded.try_into().map_err(|_| invalid())
}

impl HookTrustOptions {
    pub(crate) fn load(&self) -> Result<ParsedHookTrust> {
        let Some(path) = &self.hook_trust_file else {
            return Ok(ParsedHookTrust::V1(TrustedKeys::default()));
        };
        let snapshot =
            crate::secret_file::read_private_json_configuration(path, LABEL, MAX_FILE_BYTES)
                .map_err(|_| invalid())?;
        decode(&snapshot.text)
    }

    pub(crate) fn load_exact(&self) -> Result<LoadedHookTrust> {
        let path = self.hook_trust_file.as_ref().ok_or_else(invalid)?;
        let snapshot = cognivium_private_file::read_private_bytes(path, LABEL, MAX_FILE_BYTES)
            .map_err(|_| invalid())?;
        let parsed = decode_bytes(&snapshot.bytes)?;
        Ok(LoadedHookTrust {
            path: path.clone(),
            bytes: snapshot.bytes,
            identity: snapshot.identity,
            parsed,
        })
    }
}
