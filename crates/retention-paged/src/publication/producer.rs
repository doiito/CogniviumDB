use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_external_sort::ScratchRoot;
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactManifestSeed, ArtifactWorkspaceBuildOutput,
    ArtifactWorkspacePlan, ArtifactWorkspaceProducer, ArtifactWorkspaceVerification,
};

use crate::build::{
    RetentionBuildResources, RetentionExternalGenerationBuildReceipt,
    RetentionExternalGenerationBuildRequest, build_external_retention_generation,
};
use crate::generation::{
    RetentionGenerationScrubConfig, RetentionGenerationScrubReport, RetentionScrubResources,
    scrub_retention_workspace,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionAuthorityBinding {
    pub head: u64,
    pub source_digest: Digest,
}

impl RetentionAuthorityBinding {
    pub fn validate(&self) -> Result<()> {
        if self.head == 0
            || self.source_digest.algorithm != "blake3"
            || self.source_digest.value.len() != 64
            || !self
                .source_digest
                .value
                .bytes()
                .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
        {
            return Err(contract("retention authority binding is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionGenerationPublicationReceipt {
    pub authority: RetentionAuthorityBinding,
    pub build: RetentionExternalGenerationBuildReceipt,
    pub scrub: RetentionGenerationScrubReport,
    pub publication_digest: Digest,
}

#[derive(Debug, Clone)]
pub struct RetentionGenerationWorkspaceProducer {
    seed: ArtifactManifestSeed,
    authority: RetentionAuthorityBinding,
    request: RetentionExternalGenerationBuildRequest,
    build_resources: RetentionBuildResources,
    scratch: ScratchRoot,
    scrub_resources: RetentionScrubResources,
    scrub_config: RetentionGenerationScrubConfig,
    verification_budget: ResourceBudget,
}

impl RetentionGenerationWorkspaceProducer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        seed: ArtifactManifestSeed,
        authority: RetentionAuthorityBinding,
        request: RetentionExternalGenerationBuildRequest,
        build_resources: RetentionBuildResources,
        scratch: ScratchRoot,
        scrub_resources: RetentionScrubResources,
        scrub_config: RetentionGenerationScrubConfig,
        verification_budget: ResourceBudget,
    ) -> Result<Self> {
        authority.validate()?;
        request.expected.generation.workspace_plan().validate()?;
        scrub_config.validate()?;
        if request.config != scrub_config.generation
            || authority.head != request.expected.generation.base_seq
            || seed.key.generation.0 != request.expected.generation.generation
            || seed.watermark.base_seq.0 != authority.head
            || seed.watermark.delta_seq.0 != authority.head
            || !build_resources
                .memory()
                .shares_account(scrub_resources.memory())
        {
            return Err(contract(
                "retention publication identity, watermark, or memory account is inconsistent",
            ));
        }
        Ok(Self {
            seed,
            authority,
            request,
            build_resources,
            scratch,
            scrub_resources,
            scrub_config,
            verification_budget,
        })
    }
}

impl ArtifactWorkspaceProducer for RetentionGenerationWorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.request.expected.generation.workspace_plan()
    }

    fn validate_seed(&self, seed: &ArtifactManifestSeed) -> Result<()> {
        if seed != &self.seed {
            return Err(contract(
                "retention workspace producer is bound to another manifest seed",
            ));
        }
        Ok(())
    }

    fn produce(
        mut self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let plan = self.request.expected.generation.workspace_plan();
        let build = build_external_retention_generation(
            self.request,
            &self.build_resources,
            &self.scratch,
            workspace,
        )?;
        let scrub = scrub_retention_workspace(
            workspace,
            &self.scrub_resources,
            self.scrub_config,
            &mut self.verification_budget,
        )?;
        if !scrub.full_artifact
            || scrub.checked_files != plan.final_file_count
            || scrub.checked_records != build.generation.records
        {
            return Err(contract(
                "retention build and final-staging scrub receipts disagree",
            ));
        }
        let checked_bytes = scrub
            .sequential_read_bytes
            .checked_add(scrub.relationship_read_bytes)
            .ok_or_else(|| limit("retention verification byte count overflow"))?;
        let publication_digest = publication_digest(&self.seed, &self.authority, &build, &scrub);
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: scrub.checked_files,
                checked_entries: scrub.checked_records,
                checked_pages: scrub.checked_pages,
                checked_bytes,
                full_artifact: true,
                verification_digest: publication_digest.clone(),
            },
            RetentionGenerationPublicationReceipt {
                authority: self.authority,
                build,
                scrub,
                publication_digest,
            },
        ))
    }
}

fn publication_digest(
    seed: &ArtifactManifestSeed,
    authority: &RetentionAuthorityBinding,
    build: &RetentionExternalGenerationBuildReceipt,
    scrub: &RetentionGenerationScrubReport,
) -> Digest {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium-retention-publication-v1\0");
    digest.update(&seed.format.major.to_be_bytes());
    digest.update(&seed.format.minor.to_be_bytes());
    update_string(&mut digest, seed.key.index_id.as_str());
    digest.update(&seed.key.generation.0.to_be_bytes());
    update_string(&mut digest, seed.provider.as_str());
    update_digest(&mut digest, &seed.descriptor_digest);
    update_digest(&mut digest, &seed.config_digest);
    for value in [
        seed.watermark.base_seq.0,
        seed.watermark.delta_seq.0,
        seed.watermark.schema_generation.0,
        seed.watermark.policy_generation.0,
    ] {
        digest.update(&value.to_be_bytes());
    }
    digest.update(&authority.head.to_be_bytes());
    update_digest(&mut digest, &authority.source_digest);
    update_digest(&mut digest, &build.run_chain_digest);
    for value in [
        u64::from(scrub.checked_files),
        scrub.checked_artifacts,
        scrub.checked_dependencies,
        scrub.checked_records,
        scrub.checked_pages,
        scrub.checked_nodes,
        scrub.sequential_read_bytes,
        scrub.relationship_read_bytes,
    ] {
        digest.update(&value.to_be_bytes());
    }
    digest.update(&[u8::from(scrub.full_artifact)]);
    Digest::from_blake3_bytes(*digest.finalize().as_bytes())
}

fn update_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PUBLICATION_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PUBLICATION_LIMIT", message)
}
