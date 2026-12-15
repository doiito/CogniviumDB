//! External publication guards outlive every Engine guard and temporary reader.
use super::*;
use crate::engine::indexes::{
    artifact_open::prepare_publication_artifact_open,
    encrypted_build::{PlannedPublication, ReadyEncryptedExternalGeneration},
};
use cognivium_index_api::IndexRegistry;
use cognivium_index_artifact_local::EncryptedLocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
#[cfg(test)]
mod probes;

struct PublicationRequest<'a> {
    tenant: &'a str,
    key: &'a str,
    digest: &'a str,
    artifact_store: &'a Arc<EncryptedLocalArtifactStore>,
    registry: &'a Arc<IndexRegistry>,
    index_memory: &'a IndexMemoryRuntime,
    fault: PublicationFault,
}

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_publication_fenced_even_if_engine_poisoned(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .coordinator
            .is_fenced()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn publish_built_generation(
        &self,
        tenant: &str,
        key: &str,
        digest: &str,
        ready: ReadyEncryptedExternalGeneration<'_>,
        artifact_store: &Arc<EncryptedLocalArtifactStore>,
        registry: &Arc<IndexRegistry>,
        index_memory: &IndexMemoryRuntime,
        fault: PublicationFault,
    ) -> Result<ManagedWriteResponse> {
        // Declaration/capture order is deliberate. Neither candidate enters
        // an Engine-owned closure; errors/unwind drop Engine and readers first.
        let mut ready = Some(ready);
        let mut publication = None;
        let request = PublicationRequest {
            tenant,
            key,
            digest,
            artifact_store,
            registry,
            index_memory,
            fault,
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            self.prepare_built_publication(request, &mut ready, &mut publication)
        }));
        match outcome {
            Ok(result) => self.finish_build_publication(ready, publication, result),
            Err(payload) => {
                // Engine and temporary readers were local to the unwound
                // helper. Explicit cleanup can now report debt by fencing,
                // even though the original provider panic must be preserved.
                let _cleanup = self.finish_build_publication(
                    ready,
                    publication,
                    Err(Error::Conflict(
                        "encrypted publication unwound before its response".into(),
                    )),
                );
                resume_unwind(payload)
            }
        }
    }

    fn prepare_built_publication<'a>(
        &self,
        request: PublicationRequest<'_>,
        ready: &mut Option<ReadyEncryptedExternalGeneration<'a>>,
        publication: &mut Option<PlannedPublication<'a>>,
    ) -> Result<ManagedWriteResponse> {
        let PublicationRequest {
            tenant,
            key,
            digest,
            artifact_store,
            registry,
            index_memory,
            fault,
        } = request;
        let original = ready.as_ref().expect("original Ready");
        let opened = prepare_publication_artifact_open(
            registry,
            artifact_store,
            index_memory,
            original.generation(),
            original.publication(),
            None,
        )
        .map_err(|failure| failure.into_error())?;

        let mut replay_ownership_uncertain = false;
        let validated = (|| {
            let mut inner = self.lock()?;
            if let Some(response) =
                inner
                    .coordinator
                    .replay_for_request(&inner.replayed.state, tenant, key, digest)?
            {
                let owned = match original.catalog_owns_publication(&inner.replayed.state) {
                    Ok(owned) => owned,
                    Err(error) => {
                        replay_ownership_uncertain = true;
                        inner.coordinator.fence_after_maintenance_failure();
                        return Err(Error::RecoveryRequired {
                            code: "ENCRYPTED_INDEX_REPLAY_OWNERSHIP".into(),
                            message: format!(
                                "cached build ownership requires authenticated reopen: {error}"
                            ),
                        });
                    }
                };
                return Ok(ControlFlow::Break((response, owned)));
            }
            require_commit_owners(&inner)?;
            common_ready_head_locked(&inner)?;
            if !Arc::ptr_eq(&inner.replayed.artifact_store, artifact_store)
                || !Arc::ptr_eq(inner.active.registry(), registry)
            {
                return Err(Error::Conflict(
                    "encrypted build owners changed while opening".into(),
                ));
            }
            original.validate_current(&inner.replayed.state, &inner.transaction_memory)?;
            let opened = original.finish_opened(&inner.replayed.state, opened)?;
            Ok(ControlFlow::Continue((inner, opened)))
        })();
        let (inner, opened) = match validated {
            Ok(ControlFlow::Break((response, owned))) => {
                if owned {
                    ready.take().expect("replayed Ready").begin_catalog_commit();
                }
                return Ok(response);
            }
            Err(error) => {
                if replay_ownership_uncertain {
                    ready
                        .take()
                        .expect("uncertain Ready")
                        .begin_catalog_commit();
                }
                return Err(error);
            }
            Ok(ControlFlow::Continue(continuation)) => continuation,
        };

        (|| {
            let envelope = ready
                .as_mut()
                .expect("admitted Ready")
                .admit_publication_commit(
                    &inner.replayed.state,
                    &inner.transaction_memory,
                    tenant,
                    key,
                    opened,
                )?;
            let (parts, candidate) = ready
                .take()
                .expect("admitted Ready")
                .into_publication_parts();
            *publication = Some(candidate);
            let publication = publication.as_mut().expect("external publication owner");
            let record = parts.into_record(tenant, key);
            #[cfg(test)]
            let record = match fault {
                PublicationFault::WrongOperation | PublicationFault::WrongReceipt => {
                    let mut record = record;
                    let DurableRecord::Integration(integration) = &mut record else {
                        unreachable!("native build integration")
                    };
                    let IntegrationOperation::PublishIndexGeneration { generation } =
                        &mut integration.operation
                    else {
                        unreachable!("native build publication")
                    };
                    if fault == PublicationFault::WrongOperation {
                        integration.operation = IntegrationOperation::ReclaimIndexGenerations {
                            reclamation: cognivium_index_catalog::Reclamation {
                                index_id: generation.descriptor.id.clone(),
                                generations: Vec::new(),
                                commit_seq: CommitSeq(integration.commit_seq),
                            },
                        };
                    } else {
                        let value = &mut generation
                            .artifact
                            .as_mut()
                            .expect("native artifact")
                            .encryption
                            .as_mut()
                            .expect("native encryption")
                            .encrypted_manifest_digest
                            .value;
                        let replacement = if value.starts_with('0') { "1" } else { "0" };
                        value.replace_range(..1, replacement);
                    }
                    record
                }
                _ => record,
            };
            let prepared = inner.coordinator.prepare_index_publication_commit(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                publication,
                record,
                envelope,
            )?;
            #[cfg(test)]
            if fault == PublicationFault::ReplayOriginalTicket {
                return self.test_replay_original_publication_ticket(inner, prepared, publication);
            }
            let resumed = self.resume_index_plan_with_replay(inner, prepared, |inner| {
                inner
                    .coordinator
                    .resolve_index_publication_replay(&inner.replayed.state, publication)
            })?;
            let (inner, prepared) = match resumed {
                ControlFlow::Break(response) => return Ok(response),
                ControlFlow::Continue(continuation) => continuation,
            };
            if !Arc::ptr_eq(&inner.replayed.artifact_store, artifact_store)
                || !Arc::ptr_eq(inner.active.registry(), registry)
            {
                drop(inner);
                drop(prepared);
                return Err(Error::Backpressure {
                    code: "ENCRYPTED_INDEX_PUBLICATION_OWNERS_CHANGED".into(),
                    message: "encrypted publication owners changed during WAL preparation".into(),
                });
            }
            self.finish_storage_commit(inner, |inner| {
                let Inner {
                    active,
                    coordinator,
                    transaction_memory,
                    replayed,
                    ..
                } = inner;
                coordinator.commit_index_publication_ticket(
                    &mut *replayed.wal.access()?,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    transaction_memory,
                    publication,
                    prepared,
                    fault,
                )
            })
        })()
    }

    fn finish_build_publication(
        &self,
        ready: Option<ReadyEncryptedExternalGeneration<'_>>,
        mut publication: Option<PlannedPublication<'_>>,
        result: Result<ManagedWriteResponse>,
    ) -> Result<ManagedWriteResponse> {
        // No Engine guard or candidate reader can reach this cleanup boundary.
        let cleanup = match ready {
            Some(ready) => ready.quarantine_publication("encrypted build rejected before WAL"),
            None => match publication.as_mut() {
                Some(publication) => {
                    publication.quarantine("encrypted publication rejected before WAL")
                }
                None => Ok(()),
            },
        };
        if let Err(error) = cleanup {
            if let Ok(mut inner) = self.lock() {
                inner.coordinator.fence_after_maintenance_failure();
            }
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_COMPENSATION_FAILED".into(),
                message: format!(
                    "encrypted publication cleanup failed: {error}; original outcome: {result:?}"
                ),
            });
        }
        result
    }
}
