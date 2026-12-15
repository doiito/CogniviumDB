//! One borrowed logical identity predicate for restore, audit and backup.
use cognivium_common::Digest;
use cognivium_index_api::ArtifactManifestBody;
use cognivium_types::{CommitSeq, Generation, ProviderId};

pub(in crate::engine::initialization::encrypted_bootstrap) struct Identity<'a> {
    pub generation: Generation,
    pub provider: &'a ProviderId,
    pub major: u16,
    pub minor: u16,
    pub descriptor_digest: &'a Digest,
    pub config_digest: &'a Digest,
    pub manifest_digest: &'a Digest,
    pub target: CommitSeq,
    pub total_bytes: u64,
}

impl Identity<'_> {
    pub fn matches(&self, body: &ArtifactManifestBody, digest: &Digest) -> bool {
        let seed = &body.seed;
        digest == self.manifest_digest
            && body.total_bytes == self.total_bytes
            && seed.key.index_id.as_str()
                == crate::engine::retention_runtime::RETENTION_ARTIFACT_INDEX_ID
            && seed.key.generation == self.generation
            && &seed.provider == self.provider
            && seed.format.major == self.major
            && seed.format.minor == self.minor
            && &seed.descriptor_digest == self.descriptor_digest
            && &seed.config_digest == self.config_digest
            && seed.watermark.base_seq == self.target
            && seed.watermark.delta_seq == self.target
    }
}
