//! Bounded, deterministic four-file sparse artifact builder.

use std::collections::BTreeMap;
use std::io::Write;

use cognivium_common::{Digest, Result, StableError, stream_io::DigestWriter};
use cognivium_index_api::sparse::SparseModelIdentity;
use cognivium_index_sparse_core::SparseDocument;
use cognivium_types::CommitSeq;
use serde::{Deserialize, Serialize};

use crate::artifact_build::{
    BufferedPostingArtifact, PostingArtifactBuildLimits, TermPostingList,
    build_buffered_posting_artifact,
};
use crate::artifact_meta::{
    SparseArtifactFile, SparseArtifactMeta, SparseArtifactMetaLimits, current_meta_format,
    encode_sparse_artifact_meta, validate_digest,
};
use crate::document_directory::{
    DocumentDirectoryEntry, DocumentDirectoryLimits, build_document_directory,
};
use crate::posting_page::PagedWeightedPosting;
use crate::term_directory::TermKey;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BufferedSparseArtifactLimits {
    pub postings: PostingArtifactBuildLimits,
    pub documents: DocumentDirectoryLimits,
    pub meta: SparseArtifactMetaLimits,
    pub maximum_entries_per_document: u32,
}

impl BufferedSparseArtifactLimits {
    pub fn validate(self) -> Result<Self> {
        self.postings.validate()?;
        self.documents.validate()?;
        self.meta.validate()?;
        if self.maximum_entries_per_document == 0
            || u64::from(self.maximum_entries_per_document)
                > self.documents.maximum_total_sparse_entries
            || self.documents.maximum_entries > self.meta.maximum_documents
            || self.postings.maximum_terms > self.meta.maximum_terms
            || self.postings.maximum_total_postings > self.meta.maximum_postings
        {
            return Err(limit("buffered sparse artifact limits are inconsistent"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferedSparseArtifact {
    pub meta: Vec<u8>,
    pub term_directory: Vec<u8>,
    pub postings: Vec<u8>,
    pub documents: Vec<u8>,
    pub descriptor: SparseArtifactMeta,
}

pub fn build_buffered_sparse_artifact(
    identity: &SparseModelIdentity,
    config_digest: Digest,
    base_watermark: CommitSeq,
    documents: &[SparseDocument],
    limits: BufferedSparseArtifactLimits,
) -> Result<BufferedSparseArtifact> {
    let limits = limits.validate()?;
    identity.validate()?;
    validate_digest(&config_digest)?;
    if documents.len() as u64 > limits.documents.maximum_entries {
        return Err(limit("buffered sparse document count exceeds its limit"));
    }

    let mut document_entries = Vec::new();
    document_entries
        .try_reserve_exact(documents.len())
        .map_err(|_| limit("buffered sparse document allocation failed"))?;
    let mut by_term: BTreeMap<TermKey, Vec<PagedWeightedPosting>> = BTreeMap::new();
    let mut previous_key = None;
    let mut total_entries = 0_u64;
    for document in documents {
        if previous_key.is_some_and(|key| key >= &document.key)
            || document.source_commit > base_watermark
            || &document.embedding.identity != identity
            || document.embedding.entries.len() > limits.maximum_entries_per_document as usize
            || document.embedding.usage.output_non_zero as usize != document.embedding.entries.len()
        {
            return Err(limit("buffered sparse documents are not canonical"));
        }
        validate_embedding_entries(document, identity.vocabulary_size)?;
        total_entries = total_entries
            .checked_add(document.embedding.entries.len() as u64)
            .ok_or_else(|| limit("buffered sparse entry count overflows"))?;
        if total_entries > limits.documents.maximum_total_sparse_entries
            || total_entries > limits.postings.maximum_total_postings
        {
            return Err(limit("buffered sparse entry count exceeds its limit"));
        }
        document_entries.push(DocumentDirectoryEntry {
            key: document.key.clone(),
            source_commit: document.source_commit,
            sparse_entry_count: document.embedding.entries.len() as u32,
            sparse_digest: canonical_sparse_embedding_digest(document),
        });
        for entry in &document.embedding.entries {
            by_term
                .entry(TermKey {
                    tenant: document.key.tenant.clone(),
                    term_id: entry.term_id,
                })
                .or_default()
                .push(PagedWeightedPosting {
                    resource_id: document.key.resource_id.clone(),
                    source_commit: document.source_commit,
                    weight: entry.weight,
                });
        }
        previous_key = Some(&document.key);
    }

    let lists: Vec<_> = by_term
        .into_iter()
        .map(|(key, postings)| TermPostingList { key, postings })
        .collect();
    let posting_artifact = build_buffered_posting_artifact(&lists, limits.postings)?;
    let document_file = build_document_directory(&document_entries, limits.documents)?;
    finish_artifact(
        identity,
        config_digest,
        base_watermark,
        documents.len() as u64,
        total_entries,
        posting_artifact,
        document_file,
        limits.meta,
    )
}

/// Digests only the canonical sparse value sequence. Model identity is bound by
/// the generation metadata, while the document key and commit live in the
/// document directory entry.
pub fn canonical_sparse_embedding_digest(document: &SparseDocument) -> Digest {
    let mut writer = DigestWriter::default();
    for entry in &document.embedding.entries {
        writer
            .write_all(&entry.term_id.to_le_bytes())
            .expect("hash-only writer accepts a bounded u32");
        writer
            .write_all(&entry.weight.to_bits().to_le_bytes())
            .expect("hash-only writer accepts a bounded f32 bit pattern");
    }
    let (digest, _) = writer.finish();
    Digest::from_blake3_bytes(digest)
}

fn validate_embedding_entries(document: &SparseDocument, vocabulary_size: u32) -> Result<()> {
    let mut previous = None;
    for entry in &document.embedding.entries {
        if entry.term_id >= vocabulary_size
            || !entry.weight.is_finite()
            || entry.weight <= 0.0
            || previous.is_some_and(|term_id| term_id >= entry.term_id)
        {
            return Err(limit("buffered sparse embedding entries are not canonical"));
        }
        previous = Some(entry.term_id);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn finish_artifact(
    identity: &SparseModelIdentity,
    config_digest: Digest,
    base_watermark: CommitSeq,
    document_count: u64,
    total_entries: u64,
    posting_artifact: BufferedPostingArtifact,
    documents: Vec<u8>,
    limits: SparseArtifactMetaLimits,
) -> Result<BufferedSparseArtifact> {
    let descriptor = SparseArtifactMeta {
        format: current_meta_format(),
        model: identity.clone(),
        config_digest,
        base_watermark,
        document_count,
        term_count: posting_artifact.term_count,
        posting_count: posting_artifact.posting_count,
        page_count: posting_artifact.page_count,
        total_sparse_entries: total_entries,
        terms: SparseArtifactFile::from_bytes(&posting_artifact.term_directory),
        postings: SparseArtifactFile::from_bytes(&posting_artifact.postings),
        documents: SparseArtifactFile::from_bytes(&documents),
    };
    let meta = encode_sparse_artifact_meta(&descriptor, limits)?;
    descriptor.verify_files(
        &posting_artifact.term_directory,
        &posting_artifact.postings,
        &documents,
        limits,
    )?;
    Ok(BufferedSparseArtifact {
        meta,
        term_directory: posting_artifact.term_directory,
        postings: posting_artifact.postings,
        documents,
        descriptor,
    })
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::{
        ArtifactByteSource, FormatVersion,
        sparse::{
            SparseEmbedding, SparseInferenceUsage, SparseModelIdentity, SparseOutputTransform,
        },
    };
    use cognivium_types::{ProviderId, ResourceId, TenantId};

    use super::*;
    use crate::{
        DocumentDirectory, PagedSparseReadBudget, PostingPageLimits, TermDirectoryLimits,
        decode_sparse_artifact_meta,
    };

    #[derive(Debug)]
    struct Bytes(Vec<u8>);
    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }
        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            output.copy_from_slice(
                self.0
                    .get(start..start + output.len())
                    .ok_or(io::ErrorKind::UnexpectedEof)?,
            );
            Ok(())
        }
    }

    fn identity() -> SparseModelIdentity {
        SparseModelIdentity {
            provider_id: ProviderId::parse("test-sparse").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 128,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        }
    }

    fn limits() -> BufferedSparseArtifactLimits {
        let directory = TermDirectoryLimits {
            leaf_page_bytes: 256,
            maximum_root_bytes: 16 * 1024,
            maximum_entries: 100,
            maximum_leaves: 100,
            maximum_tenant_bytes: 32,
            maximum_resource_id_bytes: 64,
            maximum_directory_bytes: 1024 * 1024,
        };
        BufferedSparseArtifactLimits {
            postings: PostingArtifactBuildLimits {
                page: PostingPageLimits {
                    maximum_page_bytes: 256,
                    maximum_records: 2,
                    maximum_tenant_bytes: 32,
                    maximum_resource_id_bytes: 64,
                },
                directory,
                maximum_terms: 100,
                maximum_total_postings: 1_000,
                maximum_postings_bytes: 1024 * 1024,
            },
            documents: DocumentDirectoryLimits {
                leaf_page_bytes: 256,
                maximum_root_bytes: 16 * 1024,
                maximum_entries: 100,
                maximum_leaves: 100,
                maximum_tenant_bytes: 32,
                maximum_resource_id_bytes: 64,
                maximum_directory_bytes: 1024 * 1024,
                maximum_total_sparse_entries: 1_000,
            },
            meta: SparseArtifactMetaLimits {
                maximum_meta_bytes: 16 * 1024,
                maximum_documents: 100,
                maximum_terms: 100,
                maximum_postings: 1_000,
                maximum_pages: 1_000,
                maximum_binary_file_bytes: 1024 * 1024,
            },
            maximum_entries_per_document: 32,
        }
    }

    fn document(tenant: &str, id: &str, values: &[(u32, f32)]) -> SparseDocument {
        SparseDocument {
            key: cognivium_index_sparse_core::SparseDocumentKey {
                tenant: TenantId::parse(tenant).unwrap(),
                resource_id: ResourceId::parse(id).unwrap(),
            },
            source_commit: CommitSeq(9),
            embedding: SparseEmbedding {
                identity: identity(),
                entries: values
                    .iter()
                    .map(
                        |(term_id, weight)| cognivium_index_api::sparse::SparseEntry {
                            term_id: *term_id,
                            weight: *weight,
                        },
                    )
                    .collect(),
                usage: SparseInferenceUsage {
                    input_bytes: 10,
                    token_count: 3,
                    output_non_zero: values.len() as u32,
                },
            },
        }
    }

    #[test]
    fn documents_transpose_into_a_bound_four_file_artifact() {
        let documents = [
            document("a", "doc-1", &[(1, 0.5), (7, 2.0)]),
            document("a", "doc-2", &[]),
            document("b", "doc-1", &[(1, 3.0)]),
        ];
        let artifact = build_buffered_sparse_artifact(
            &identity(),
            Digest::blake3(b"config"),
            CommitSeq(10),
            &documents,
            limits(),
        )
        .unwrap();
        let decoded = decode_sparse_artifact_meta(&artifact.meta, limits().meta).unwrap();
        assert_eq!(decoded, artifact.descriptor);
        assert_eq!(decoded.document_count, 3);
        assert_eq!(decoded.term_count, 3);
        assert_eq!(decoded.posting_count, 3);
        decoded
            .verify_files(
                &artifact.term_directory,
                &artifact.postings,
                &artifact.documents,
                limits().meta,
            )
            .unwrap();

        let mut caller =
            ResourceBudget::new(10, 1024 * 1024, Deadline::after(Duration::from_secs(2)));
        let mut budget = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let directory = DocumentDirectory::open(
            Arc::new(Bytes(artifact.documents)),
            limits().documents,
            &mut budget,
        )
        .unwrap();
        assert_eq!(directory.entry_count(), 3);
        let empty = directory
            .lookup(&documents[1].key, &mut budget)
            .unwrap()
            .unwrap();
        assert_eq!(empty.sparse_entry_count, 0);
        assert_eq!(empty.sparse_digest, Digest::blake3(b""));
    }

    #[test]
    fn ordering_identity_commit_entries_and_caps_fail_before_output() {
        let one = document("a", "doc-1", &[(1, 1.0)]);
        let mut duplicate = [one.clone(), one.clone()];
        assert!(
            build_buffered_sparse_artifact(
                &identity(),
                Digest::blake3(b"config"),
                CommitSeq(10),
                &duplicate,
                limits()
            )
            .is_err()
        );
        duplicate[1].key.resource_id = ResourceId::parse("doc-2").unwrap();
        duplicate.swap(0, 1);
        assert!(
            build_buffered_sparse_artifact(
                &identity(),
                Digest::blake3(b"config"),
                CommitSeq(10),
                &duplicate,
                limits()
            )
            .is_err()
        );
        let mut future = one.clone();
        future.source_commit = CommitSeq(11);
        assert!(
            build_buffered_sparse_artifact(
                &identity(),
                Digest::blake3(b"config"),
                CommitSeq(10),
                &[future],
                limits()
            )
            .is_err()
        );
        let mut mismatch = one.clone();
        mismatch.embedding.identity.revision = "other".into();
        assert!(
            build_buffered_sparse_artifact(
                &identity(),
                Digest::blake3(b"config"),
                CommitSeq(10),
                &[mismatch],
                limits()
            )
            .is_err()
        );
        let mut noncanonical = one;
        noncanonical.embedding.entries[0].weight = f32::NAN;
        assert!(
            build_buffered_sparse_artifact(
                &identity(),
                Digest::blake3(b"config"),
                CommitSeq(10),
                &[noncanonical],
                limits()
            )
            .is_err()
        );
    }
}
