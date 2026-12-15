//! Registered, fixed-Storage-source encrypted builds; physical work leaves Engine.
use super::retention_publication::{ReadyRetentionRequest, RetentionPublicationFault};
use super::*;
use cognivium_index_api::{
    ArtifactManifest, ArtifactManifestSeed, ArtifactWorkspacePublishedArtifacts, FormatVersion,
    IndexWatermark,
};
use cognivium_index_artifact_local::{
    EncryptedLocalArtifactStore, EncryptedWorkspaceResourceLimits,
    PreparedEncryptedArtifactPublication,
};
use cognivium_resource_governor::DeviceIoOperationLimits;
use cognivium_retention_api::RetentionWatermark;
use cognivium_retention_catalog::{RetentionArtifactBinding, RetentionArtifactEncryption};
use cognivium_retention_control_api::{RetentionBuildRequest, RetentionLifecycleState};
use cognivium_retention_runtime::{
    RetentionBuildLimits, RetentionPublicationOwner, RetentionPublicationResources,
    RetentionWorkspacePublication, VerifiedRetentionBuild,
};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

#[cfg(test)]
mod admission_probe;
mod context;
mod recovery;
mod services;
#[cfg(test)]
mod test_probe;
#[cfg(test)]
mod tests;

type Publication<'a> = RetentionPublicationOwner<PreparedEncryptedArtifactPublication<'a>>;

pub(in crate::engine) struct BuildRequest<'a> {
    pub authorization: Option<&'a dyn crate::QueryIdentityVerifier>,
    pub generation: u64,
    pub key: &'a str,
    pub subject: &'a str,
    pub digest: &'a str,
    pub limits: RetentionBuildRequest,
    pub deadline: Deadline,
}

pub(in crate::engine) struct BuildReceipt {
    pub response: ManagedWriteResponse,
    pub progress: crate::engine::retention_control::RetentionBuildProgress,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum BuildFault {
    None,
    #[cfg(test)]
    AfterPublish,
    #[cfg(test)]
    BeforeReady,
    #[cfg(test)]
    LeaveInterrupted,
}

impl EncryptedDatabaseRuntime {
    /// Observe the actual first admitted M/W/C quote outside Engine. The
    /// production execution still repeats its original account preflight.
    #[cfg(test)]
    pub(in crate::engine) fn test_at_retention_admission<T>(
        &self,
        mut hook: impl FnMut(u64, u64, u64) + 'static,
        run: impl FnOnce() -> T,
    ) -> T {
        let source = self.test_retention_artifact_store().unwrap();
        admission_probe::with(
            Box::new(move |context, quote| {
                assert!(Arc::ptr_eq(&source, &context.store));
                hook(
                    quote.maximum_operation_memory_bytes(),
                    quote.resources().maximum_workspace_bytes,
                    quote.maximum_combined_device_bytes(),
                );
            }),
            run,
        )
    }

    /// Observe only this runtime's actual guarded, fully verified publication.
    /// The hook cannot manufacture a publication, source or Ready ticket.
    #[cfg(test)]
    pub(in crate::engine) fn test_at_retention_publication<T>(
        &self,
        mut hook: impl FnMut() + 'static,
        run: impl FnOnce() -> T,
    ) -> T {
        let source = self.test_retention_artifact_store().unwrap();
        test_probe::with(
            Box::new(move |context, _, _| {
                assert!(Arc::ptr_eq(&source, &context.store));
                hook();
            }),
            run,
        )
    }

    pub(in crate::engine) fn build_ready_retention_generation(
        &self,
        request: BuildRequest<'_>,
        fault: BuildFault,
    ) -> Result<BuildReceipt> {
        self.build_ready_retention_generation_observed(request, fault, &mut Default::default())
    }

    pub(in crate::engine) fn build_ready_retention_generation_observed(
        &self,
        request: BuildRequest<'_>,
        fault: BuildFault,
        progress: &mut crate::engine::retention_control::RetentionBuildProgress,
    ) -> Result<BuildReceipt> {
        *progress = Default::default();
        crate::engine::resources::validate_integration_identity("system", request.key)?;
        if request.subject.is_empty()
            || request.subject.len() > 128
            || request.subject.trim() != request.subject
            || request.subject.bytes().any(|b| b.is_ascii_control())
            || request.generation == 0
            || request.key.trim() != request.key
            || request.key.bytes().any(|b| b.is_ascii_control())
            || request.digest.len() != 64
            || !request
                .digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::InvalidInput(
                "invalid encrypted Retention build identity".into(),
            ));
        }
        // A committed logical receipt needs no new source, permit, pool or
        // clock. The caller has already supplied its exact request digest.
        if let Some(authorization) = request.authorization {
            authorization.verify(request.deadline)?;
        }
        if let Some(response) = self.retention_build_replay(&request)? {
            return Ok(BuildReceipt {
                response,
                progress: Default::default(),
            });
        }
        let _build = self
            .retention_operations
            .try_acquire_with_message("encrypted Retention build is busy")?;
        let context = self.capture_retention_build(&request)?;
        let io = context
            .governor
            .observe_scoped_operation(
                &context.memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: request.limits.maximum_device_io_bytes,
                    maximum_metadata_operations: request.limits.maximum_metadata_operations,
                },
                context.deadline,
            )
            .map_err(retention_runtime::runtime_error)?;
        let work = SharedResourceBudget::new(
            ResourceBudget::new(
                context.candidates,
                request.limits.maximum_logical_io_bytes,
                context.deadline,
            ),
            &context.memory,
        )
        .map_err(retention_runtime::runtime_error)?;
        let mut publication = None;
        let mut verified = None;
        let mut observation = None;
        let mut recovery = recovery::Recovery::default();
        // The serializer contains no mutable product state. Catch the entire
        // operation and drop its guard normally before propagating a provider
        // panic, so a compensated build does not poison future admission.
        let execution = catch_unwind(AssertUnwindSafe(|| {
            retention_runtime::run_operation(&io, || {
                let outcome = catch_unwind(AssertUnwindSafe(|| {
                    self.execute_retention_build(
                        &context,
                        &request,
                        &work,
                        &mut publication,
                        &mut verified,
                        &mut observation,
                        &mut recovery,
                        fault,
                    )
                }));
                // Actual final-file pins leave before any compensating rename.
                drop(verified.take());
                match outcome {
                    Ok(result) => self.finish_retention_build(publication.take(), result),
                    Err(panic) => {
                        let _ = self.finish_retention_build(
                            publication.take(),
                            Err(Error::Conflict("encrypted Retention build unwound".into())),
                        );
                        resume_unwind(panic)
                    }
                }
            })
        }));
        // No new build may enter between uncertain physical mutation and the
        // fence. The original panic is still propagated after normal unlock.
        if recovery.uncertain() {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .coordinator
                .fence_after_maintenance_failure();
        }
        drop(_build);
        let remaining = work.snapshot().ok();
        *progress = crate::engine::retention_control::RetentionBuildProgress {
            io: io.receipt().ok(),
            remaining_candidates: remaining.map(|w| w.remaining_candidates as u64),
            remaining_logical_io_bytes: remaining.map(|w| w.remaining_io_bytes),
            physical_observation: observation,
            recovered_publication_bytes: recovery.moved.map_or(0, |r| r.moved_bytes),
        };
        let response = match execution {
            Ok(result) => {
                if recovery.uncertain() {
                    return Err(Error::RecoveryRequired {
                        code: "ENCRYPTED_RETENTION_RECOVERY_UNCERTAIN".into(),
                        message: format!(
                            "interrupted recovery moved ciphertext but its durability is uncertain: {result:?}"
                        ),
                    });
                }
                result?
            }
            Err(panic) => resume_unwind(panic),
        };
        Ok(BuildReceipt {
            response,
            progress: *progress,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_retention_build<'a>(
        &self,
        context: &'a context::Context,
        request: &BuildRequest<'_>,
        work: &SharedResourceBudget,
        publication: &mut Option<Publication<'a>>,
        verified: &mut Option<VerifiedRetentionBuild>,
        observation: &mut Option<cognivium_retention_runtime::RetentionBuildPhysicalObservation>,
        recovery: &mut recovery::Recovery,
        fault: BuildFault,
    ) -> Result<ManagedWriteResponse> {
        let registry = context.registry()?;
        let source =
            crate::engine::retention_projection::capture::capture_authority_retention_source(
                context.source.as_ref(),
                context.building.target_seq.0,
                &context.memory,
                context.deadline,
                work.clone(),
            )
            .map_err(retention_runtime::runtime_error)?;
        let descriptor = &context.building.descriptor;
        let seed = ArtifactManifestSeed {
            key: cognivium_index_api::ArtifactKey {
                index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID)
                    .map_err(retention_runtime::runtime_error)?,
                generation: descriptor.generation,
            },
            format: FormatVersion {
                major: descriptor.format.major,
                minor: descriptor.format.minor,
            },
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor.canonical_digest(),
            config_digest: descriptor.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: context.building.target_seq,
                delta_seq: context.building.target_seq,
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        };
        let prepared = registry
            .prepare_build(
                cognivium_retention_runtime::RetentionBuildRequest {
                    descriptor,
                    provider_config: &context.building.provider_config,
                    seed: &seed,
                    source: source.clone(),
                    delta: context.config.delta(),
                    deadline: context.deadline,
                    limits: RetentionBuildLimits {
                        maximum_workspace_bytes: request.limits.maximum_workspace_bytes,
                        maximum_external_scratch_bytes: request
                            .limits
                            .maximum_external_scratch_bytes,
                        maximum_combined_device_bytes: request.limits.maximum_combined_device_bytes,
                        maximum_operation_memory_bytes: request
                            .limits
                            .maximum_operation_memory_bytes,
                    },
                },
                work.clone(),
            )
            .map_err(retention_runtime::runtime_error)?;
        let workspace = prepared.plan().workspace;
        let physical = context
            .store
            .prepare_workspace_publication(
                &seed,
                workspace,
                EncryptedWorkspaceResourceLimits {
                    maximum_live_readers: workspace.final_file_count as usize
                        + workspace.maximum_scratch_entries as usize,
                    maximum_rewrite_lag_bytes: 0,
                    maximum_pinned_scratch_bytes: 0,
                },
                context
                    .config
                    .build_sync_participants
                    .map(|n| (&context.memory, n)),
                context.deadline,
            )
            .map_err(retention_runtime::runtime_error)?;
        let admission = prepared
            .admit_publication_resources(
                RetentionPublicationResources {
                    maximum_workspace_bytes: physical.quote().maximum_workspace_bytes(),
                    additional_memory_bytes: physical.quote().maximum_additional_memory_bytes(),
                },
                || physical.preflight(),
            )
            .map_err(retention_runtime::runtime_error)?;
        #[cfg(test)]
        admission_probe::admitted(context, &admission);
        self.recover_retention_build(
            context,
            &prepared,
            &physical,
            recovery,
            request.authorization,
        )?;
        *verified = Some(
            prepared
                .publish_and_open_with_resource_admission(
                    &admission,
                    || physical.preflight(),
                    publication,
                    |actual, producer| {
                        if actual != physical.seed() {
                            return Err(cognivium_common::StableError::new(
                                "RETENTION_OPEN_CONTRACT",
                                "physical seed changed",
                            ));
                        }
                        let (publication, output, workspace) =
                            physical.publish_for_catalog(producer)?.into_catalog_parts();
                        let artifacts = ArtifactWorkspacePublishedArtifacts {
                            manifest: ArtifactManifest {
                                body: publication.receipt().logical_body().clone(),
                                manifest_digest: publication
                                    .receipt()
                                    .logical_manifest_digest()
                                    .clone(),
                            },
                            output,
                            workspace,
                        };
                        Ok(RetentionWorkspacePublication::new(publication, artifacts))
                    },
                    |publication, key, digest, work| {
                        physical.open_range(publication, key, digest, work.deadline())
                    },
                )
                .map_err(retention_runtime::runtime_error)?,
        );
        let built = verified.as_ref().expect("verified actual build");
        *observation = built.proof().physical_observation;
        #[cfg(test)]
        test_probe::published(
            context,
            publication
                .as_ref()
                .expect("real publication")
                .publication()
                .receipt(),
            work,
        );
        #[cfg(test)]
        if fault == BuildFault::LeaveInterrupted {
            // Actual AEAD publication/verification completed; simulate lost
            // pre-Catalog ownership without seeding a fabricated artifact.
            let (artifact, _planning) = publication.take().expect("real publication").into_parts();
            artifact.begin_catalog_commit();
            return Err(Error::Conflict(
                "injected interrupted encrypted publication".into(),
            ));
        }
        #[cfg(test)]
        if fault == BuildFault::AfterPublish {
            return Err(Error::Conflict("injected after encrypted build".into()));
        }
        #[cfg(not(test))]
        let _ = fault;
        let receipt = publication
            .as_ref()
            .expect("actual original publication")
            .publication()
            .receipt();
        let mut generation = context.building.clone();
        generation.state = RetentionLifecycleState::Ready;
        generation.watermark = RetentionWatermark {
            base_seq: generation.target_seq,
            delta_seq: generation.target_seq,
        };
        generation.artifact = Some(RetentionArtifactBinding {
            encryption: Some(Box::new(RetentionArtifactEncryption {
                format_version: receipt.format_version(),
                encrypted_manifest_digest: receipt.encrypted_manifest_digest().clone(),
            })),
            manifest_digest: built.manifest().manifest_digest.clone(),
            total_bytes: built.manifest().body.total_bytes,
            authority: built.proof().authority.clone(),
            verification: built.proof().verification,
            publication_digest: built.proof().publication_digest.clone(),
        });
        if source.authority() != &built.proof().authority {
            return Err(Error::Conflict(
                "fixed encrypted Storage source changed".into(),
            ));
        }
        drop(verified.take());
        self.require_build_current(context)?;
        #[cfg(test)]
        if fault == BuildFault::BeforeReady {
            return Err(Error::Conflict("injected before encrypted Ready".into()));
        }
        if let Some(authorization) = request.authorization {
            authorization.verify(context.deadline)?;
        }
        let root = self.capture_root_upgrade(context.deadline)?.complete()?;
        self.require_build_current(context)?;
        let (publication, _planning) = publication
            .take()
            .expect("original build owner")
            .into_parts();
        self.publish_ready_retention_generation_with_work(
            ReadyRetentionRequest {
                authorization: request.authorization,
                subject: request.subject,
                source: &context.store,
                generation: &generation,
                key: request.key,
                digest: request.digest,
                deadline: context.deadline,
            },
            Some(publication),
            Some(root),
            RetentionPublicationFault::None,
            work,
        )
    }

    fn retention_build_replay(
        &self,
        request: &BuildRequest<'_>,
    ) -> Result<Option<ManagedWriteResponse>> {
        let inner = self.root_upgrade_guard()?;
        inner.coordinator.require_healthy()?;
        inner.coordinator.replay_for_request(
            &inner.replayed.state,
            "system",
            request.key,
            request.digest,
        )
    }

    fn finish_retention_build(
        &self,
        publication: Option<Publication<'_>>,
        result: Result<ManagedWriteResponse>,
    ) -> Result<ManagedWriteResponse> {
        if let Some(owner) = publication {
            let (artifact, _planning) = owner.into_parts();
            if let Err(cleanup) = artifact.quarantine("encrypted build refused before Some Ready") {
                self.inner
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .coordinator
                    .fence_after_maintenance_failure();
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_RETENTION_BUILD_PENDING".into(),
                    message: format!(
                        "encrypted build compensation requires authenticated reopen: result={result:?}, cleanup={cleanup}"
                    ),
                });
            }
        }
        result
    }
}
