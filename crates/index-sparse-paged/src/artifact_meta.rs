//! Canonical metadata binding every binary file in a sparse generation.

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{FormatVersion, sparse::SparseModelIdentity};
use cognivium_types::CommitSeq;
use serde::{Deserialize, Serialize};

/// Only current sparse generation/meta format; binary posting layouts are independent.
pub const PAGED_SPARSE_FORMAT: FormatVersion = FormatVersion { major: 1, minor: 1 };

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseArtifactMetaLimits {
    pub maximum_meta_bytes: u32,
    pub maximum_documents: u64,
    pub maximum_terms: u64,
    pub maximum_postings: u64,
    pub maximum_pages: u64,
    pub maximum_binary_file_bytes: u64,
}

impl SparseArtifactMetaLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_meta_bytes == 0
            || self.maximum_meta_bytes > 4 * 1024 * 1024
            || self.maximum_documents == 0
            || self.maximum_terms == 0
            || self.maximum_postings == 0
            || self.maximum_pages == 0
            || self.maximum_binary_file_bytes == 0
        {
            return Err(limit("sparse artifact meta limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseArtifactFile {
    pub length: u64,
    pub digest: Digest,
}

impl SparseArtifactFile {
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self {
            length: bytes.len() as u64,
            digest: Digest::blake3(bytes),
        }
    }

    pub fn verify(&self, bytes: &[u8], name: &str, maximum_bytes: u64) -> Result<()> {
        validate_digest(&self.digest)?;
        if self.length > maximum_bytes
            || self.length != bytes.len() as u64
            || self.digest != Digest::blake3(bytes)
        {
            return Err(corrupt(format!("sparse artifact {name} binding mismatch")));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseArtifactMeta {
    pub format: FormatVersion,
    pub model: SparseModelIdentity,
    pub config_digest: Digest,
    pub base_watermark: CommitSeq,
    pub document_count: u64,
    pub term_count: u64,
    pub posting_count: u64,
    pub page_count: u64,
    pub total_sparse_entries: u64,
    pub terms: SparseArtifactFile,
    pub postings: SparseArtifactFile,
    pub documents: SparseArtifactFile,
}

impl SparseArtifactMeta {
    pub fn validate(&self, limits: SparseArtifactMetaLimits) -> Result<()> {
        let limits = limits.validate()?;
        self.model.validate()?;
        validate_digest(&self.config_digest)?;
        if self.format != PAGED_SPARSE_FORMAT
            || self.document_count > limits.maximum_documents
            || self.term_count > limits.maximum_terms
            || self.posting_count > limits.maximum_postings
            || self.page_count > limits.maximum_pages
            || self.total_sparse_entries != self.posting_count
            || (self.term_count == 0) != (self.posting_count == 0)
            || (self.posting_count == 0) != (self.page_count == 0)
        {
            return Err(limit("sparse artifact meta shape is invalid"));
        }
        for file in [&self.terms, &self.postings, &self.documents] {
            validate_digest(&file.digest)?;
            if file.length > limits.maximum_binary_file_bytes {
                return Err(limit("sparse artifact binary length exceeds its limit"));
            }
        }
        Ok(())
    }

    pub fn verify_files(
        &self,
        terms: &[u8],
        postings: &[u8],
        documents: &[u8],
        limits: SparseArtifactMetaLimits,
    ) -> Result<()> {
        self.validate(limits)?;
        self.terms
            .verify(terms, "terms", limits.maximum_binary_file_bytes)?;
        self.postings
            .verify(postings, "postings", limits.maximum_binary_file_bytes)?;
        self.documents
            .verify(documents, "documents", limits.maximum_binary_file_bytes)
    }
}

pub fn encode_sparse_artifact_meta(
    meta: &SparseArtifactMeta,
    limits: SparseArtifactMetaLimits,
) -> Result<Vec<u8>> {
    meta.validate(limits)?;
    let bytes = serde_json::to_vec(meta).map_err(json_error)?;
    if bytes.len() > limits.maximum_meta_bytes as usize {
        return Err(limit("sparse artifact meta exceeds its byte limit"));
    }
    Ok(bytes)
}

pub fn decode_sparse_artifact_meta(
    bytes: &[u8],
    limits: SparseArtifactMetaLimits,
) -> Result<SparseArtifactMeta> {
    let limits = limits.validate()?;
    if bytes.is_empty() || bytes.len() > limits.maximum_meta_bytes as usize {
        return Err(limit("sparse artifact meta length is invalid"));
    }
    let meta: SparseArtifactMeta = serde_json::from_slice(bytes).map_err(json_error)?;
    meta.validate(limits)?;
    if serde_json::to_vec(&meta).map_err(json_error)? != bytes {
        return Err(corrupt("sparse artifact meta is not canonical JSON"));
    }
    Ok(meta)
}

pub(crate) fn current_meta_format() -> FormatVersion {
    PAGED_SPARSE_FORMAT
}

pub(crate) fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(limit("sparse artifact digest is not canonical BLAKE3"));
    }
    Ok(())
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("PAGED_SPARSE_META_JSON", error.to_string())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_index_api::sparse::SparseOutputTransform;
    use cognivium_types::ProviderId;

    use super::*;

    fn limits() -> SparseArtifactMetaLimits {
        SparseArtifactMetaLimits {
            maximum_meta_bytes: 16 * 1024,
            maximum_documents: 100,
            maximum_terms: 100,
            maximum_postings: 1_000,
            maximum_pages: 1_000,
            maximum_binary_file_bytes: 1024 * 1024,
        }
    }

    fn model() -> SparseModelIdentity {
        SparseModelIdentity {
            provider_id: ProviderId::parse("sparse-test").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 100,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        }
    }

    fn meta() -> SparseArtifactMeta {
        let terms = b"terms";
        let postings = b"postings";
        let documents = b"documents";
        SparseArtifactMeta {
            format: current_meta_format(),
            model: model(),
            config_digest: Digest::blake3(b"config"),
            base_watermark: CommitSeq(11),
            document_count: 2,
            term_count: 2,
            posting_count: 3,
            page_count: 2,
            total_sparse_entries: 3,
            terms: SparseArtifactFile::from_bytes(terms),
            postings: SparseArtifactFile::from_bytes(postings),
            documents: SparseArtifactFile::from_bytes(documents),
        }
    }

    #[test]
    fn canonical_round_trip_binds_all_files() {
        let meta = meta();
        let encoded = encode_sparse_artifact_meta(&meta, limits()).unwrap();
        assert_eq!(
            decode_sparse_artifact_meta(&encoded, limits()).unwrap(),
            meta
        );
        meta.verify_files(b"terms", b"postings", b"documents", limits())
            .unwrap();
        assert!(
            meta.verify_files(b"termz", b"postings", b"documents", limits())
                .is_err()
        );
    }

    #[test]
    fn noncanonical_unknown_invalid_digest_and_bad_shape_fail_closed() {
        let encoded = encode_sparse_artifact_meta(&meta(), limits()).unwrap();
        let mut spaced = Vec::with_capacity(encoded.len() + 1);
        spaced.push(b' ');
        spaced.extend_from_slice(&encoded);
        assert!(decode_sparse_artifact_meta(&spaced, limits()).is_err());

        let mut value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        value["unknown"] = serde_json::Value::Bool(true);
        assert!(
            decode_sparse_artifact_meta(&serde_json::to_vec(&value).unwrap(), limits()).is_err()
        );

        let mut bad = meta();
        bad.config_digest.value.make_ascii_uppercase();
        assert!(encode_sparse_artifact_meta(&bad, limits()).is_err());
        let mut bad = meta();
        bad.total_sparse_entries += 1;
        assert!(encode_sparse_artifact_meta(&bad, limits()).is_err());
        let mut old = meta();
        old.format = FormatVersion { major: 1, minor: 0 };
        assert!(encode_sparse_artifact_meta(&old, limits()).is_err());
        assert!(decode_sparse_artifact_meta(&serde_json::to_vec(&old).unwrap(), limits()).is_err());
        let mut missing = serde_json::to_value(meta()).unwrap();
        missing["model"]
            .as_object_mut()
            .unwrap()
            .remove("pipeline_digest");
        assert!(
            decode_sparse_artifact_meta(&serde_json::to_vec(&missing).unwrap(), limits()).is_err()
        );
    }
}
