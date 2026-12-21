//! Bounded Resource point reads; identities and missing/deleted slots stay aligned.
use super::indexed_candidates::{candidate_error, read_before};
use super::*;
use serde::{Deserialize, Serialize};

const MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourcePointReadRequest {
    pub ids: Vec<String>,
    pub snapshot_seq: Option<u64>,
    pub deadline_ms: u64,
    /// Initial authority row payload bytes, not physical I/O or closure bytes.
    pub max_payload_bytes: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResourcePointReadResponse {
    pub snapshot_seq: u64,
    pub requested_ids: usize,
    pub resolved_resources: usize,
    pub authority_payload_bytes: usize,
    pub tenant_identity_checked: bool,
    pub resources: Vec<Option<ResourceObject>>,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _result_memory: Vec<QueryResultLease>,
}

/// Owned metadata view independent of a Claim-index build. The captured
/// authority retains its storage/file view through concurrent updates/reclaim.
pub struct FrozenResourceSnapshot {
    db: Arc<Database>,
    tenant: String,
    snapshot: u64,
    authority: authority::LocalAuthoritySnapshot,
    _memory: QueryResultLease,
}
impl std::fmt::Debug for FrozenResourceSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrozenResourceSnapshot")
            .field("tenant", &self.tenant)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}
impl FrozenResourceSnapshot {
    /// Bounded authority lookup for promoted Claims which inherit their source
    /// document scalar from the original pending observation.
    pub fn claim_points(
        &self,
        request: &ClaimPointReadRequest,
        max_payload_bytes: usize,
    ) -> Result<ClaimPointReadResponse> {
        self.db.read_claim_points(
            &self.tenant,
            request,
            Some((self.snapshot, &self.authority)),
            Some(max_payload_bytes),
        )
    }
    pub fn snapshot_seq(&self) -> u64 {
        self.snapshot
    }
    pub fn tenant_id(&self) -> &str {
        &self.tenant
    }
    pub fn belongs_to(&self, db: &Arc<Database>) -> bool {
        Arc::ptr_eq(&self.db, db)
    }
    pub fn resource_points(
        &self,
        request: &ResourcePointReadRequest,
    ) -> Result<ResourcePointReadResponse> {
        self.db.read_resource_points(
            &self.tenant,
            request,
            Some((self.snapshot, &self.authority)),
        )
    }
}

impl Database {
    /// Keep the caller's absolute deadline, including storage/lock admission.
    /// No index generation, Claim scan or model work is needed for metadata.
    pub fn frozen_resource_snapshot(
        self: &Arc<Self>,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<FrozenResourceSnapshot> {
        TenantId::parse(tenant).map_err(candidate_error)?;
        deadline.check().map_err(candidate_error)?;
        let memory = self.query_result_memory.retain_bytes(4096)?;
        let state = read_before(&self.state, deadline)?;
        let snapshot = state.commit_seq;
        let authority = authority::LocalAuthoritySnapshot::capture_before(
            &self.storage,
            state.commit_seq,
            snapshot,
            deadline,
        )?;
        drop(state);
        deadline.check().map_err(candidate_error)?;
        Ok(FrozenResourceSnapshot {
            db: Arc::clone(self),
            tenant: tenant.into(),
            snapshot,
            authority,
            _memory: memory,
        })
    }

    pub fn resource_points_at(
        &self,
        tenant: &str,
        request: &ResourcePointReadRequest,
    ) -> Result<ResourcePointReadResponse> {
        self.read_resource_points(tenant, request, None)
    }

    pub(super) fn read_resource_points(
        &self,
        tenant: &str,
        request: &ResourcePointReadRequest,
        frozen: Option<(u64, &authority::LocalAuthoritySnapshot)>,
    ) -> Result<ResourcePointReadResponse> {
        let started = Instant::now();
        TenantId::parse(tenant).map_err(candidate_error)?;
        if request.ids.is_empty()
            || request.ids.len() > 256
            || !(1..=1000).contains(&request.deadline_ms)
            || !(1..=MAX_PAYLOAD_BYTES).contains(&request.max_payload_bytes)
            || request
                .ids
                .iter()
                .any(|id| id.trim().is_empty() || id.len() > 4096)
        {
            return Err(Error::InvalidInput("Resource point read requires 1..256 bounded IDs, deadline 1..1000ms, payload 1..64MiB".into()));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let container =
            request.ids.len() * (std::mem::size_of::<Option<ResourceObject>>() + 256) + 256;
        let header_memory = self.query_result_memory.retain_bytes(container)?;
        let owned_authority;
        let (snapshot, authority) = if let Some((snapshot, authority)) = frozen {
            if request.snapshot_seq.is_some_and(|value| value != snapshot) {
                return Err(Error::CodedConflict {
                    code: "FROZEN_RESOURCE_SNAPSHOT".into(),
                    message: "Resource request differs from frozen authority snapshot".into(),
                });
            }
            (snapshot, authority)
        } else {
            let state = read_before(&self.state, deadline)?;
            let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
            owned_authority = authority::LocalAuthoritySnapshot::capture_before(
                &self.storage,
                state.commit_seq,
                snapshot,
                deadline,
            )?;
            drop(state);
            (snapshot, &owned_authority)
        };
        let rows = authority.resource_point_rows(tenant, &request.ids, deadline)?;
        if rows.len() != request.ids.len() {
            return Err(Error::Corruption {
                offset: 0,
                reason: "Resource point batch lost alignment".into(),
            });
        }
        let payload = rows
            .iter()
            .flatten()
            .try_fold(0usize, |sum, row| sum.checked_add(row.payload.len()))
            .ok_or_else(|| Error::InvalidInput("Resource point payload size overflow".into()))?;
        if payload > request.max_payload_bytes {
            return Err(Error::Backpressure {
                code: "RESOURCE_POINT_BYTES".into(),
                message: "Resource point authority payload exceeds request limit".into(),
            });
        }
        let payload_memory = self.query_result_memory.retain_encoded_payload(payload)?;
        let mut resources = Vec::new();
        resources
            .try_reserve_exact(rows.len())
            .map_err(|_| Error::Backpressure {
                code: "QUERY_RESULT_MEMORY".into(),
                message: "Resource point container allocation failed".into(),
            })?;
        for (row, id) in rows.into_iter().zip(&request.ids) {
            deadline.check().map_err(candidate_error)?;
            resources.push(
                row.map(|row| authority.decode_resource_point(&row, tenant, id, deadline))
                    .transpose()?
                    .filter(|value| !value.deleted),
            );
        }
        deadline.check().map_err(candidate_error)?;
        let resolved = resources.iter().flatten().count();
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(ResourcePointReadResponse {
            snapshot_seq: snapshot,
            requested_ids: request.ids.len(),
            resolved_resources: resolved,
            authority_payload_bytes: payload,
            tenant_identity_checked: true,
            resources,
            elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            _result_memory: vec![header_memory, payload_memory],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn frozen_resource_points_reuse_retained_view_without_engine_lock() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
        let mut value = ResourceWriteRequest {
            id: Some("source".into()),
            payload: ResourcePayload::Resource {
                iri: "urn:source".into(),
                types: vec![],
                scope: "fixture".into(),
            },
            attributes: BTreeMap::from([("value".into(), serde_json::json!("old"))]),
            expected_version: None,
        };
        db.upsert_resource("tenant-a", "create", &value).unwrap();
        db.ingest(
            "tenant-a",
            "chunk",
            ObservationInput {
                subject: "urn:chunk".into(),
                predicate: "value".into(),
                object: TypedValue::String("value".into()),
                valid_from: 0,
                valid_to: None,
                confidence: 1.0,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: "fixture://source".into(),
                    content_hash: "hash".into(),
                    locator: "page=1".into(),
                    trust: 1.0,
                },
                text: "body".into(),
                embedding: vec![],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )
        .unwrap();
        let built = db
            .build_index_generation(
                "system",
                "freeze-build",
                &IndexBuildRequest {
                    index_id: "claim-fulltext".into(),
                    provider: "builtin.bm25".into(),
                    config: serde_json::json!({}),
                },
            )
            .unwrap();
        let frozen = db
            .frozen_claim_index("tenant-a", "claim-fulltext", built.version)
            .unwrap();
        value.expected_version = Some(1);
        value
            .attributes
            .insert("value".into(), serde_json::json!("new"));
        db.upsert_resource("tenant-a", "update", &value).unwrap();
        db.checkpoint().unwrap();
        let guard = db.state.write().unwrap();
        let request = ResourcePointReadRequest {
            ids: vec!["source".into()],
            snapshot_seq: None,
            deadline_ms: 1000,
            max_payload_bytes: 64 * 1024,
        };
        let response = frozen.resource_points(&request).unwrap();
        assert_eq!(response.snapshot_seq, frozen.snapshot_seq());
        assert_eq!(
            response.resources[0].as_ref().unwrap().attributes["value"],
            "old"
        );
        assert!(matches!(
            db.resource_points_at(
                "tenant-a",
                &ResourcePointReadRequest {
                    deadline_ms: 1,
                    ..request.clone()
                }
            ),
            Err(Error::DeadlineExceeded)
        ));
        assert!(
            matches!(frozen.resource_points(&ResourcePointReadRequest { snapshot_seq: Some(frozen.snapshot_seq()+1), ..request }), Err(Error::CodedConflict { code, .. }) if code=="FROZEN_RESOURCE_SNAPSHOT")
        );
        drop(guard);
    }
    #[test]
    fn state_lock_wait_is_deadline_bounded_and_result_memory_is_released() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
        let initial = db.metrics().unwrap().query_result_memory.used;
        let guard = db.state.write().unwrap();
        let request = ResourcePointReadRequest {
            ids: vec!["missing".into()],
            snapshot_seq: None,
            deadline_ms: 1,
            max_payload_bytes: 1024,
        };
        assert!(matches!(
            db.resource_points_at("tenant-a", &request),
            Err(Error::DeadlineExceeded)
        ));
        drop(guard);
        assert_eq!(db.metrics().unwrap().query_result_memory.used, initial);
        let response = db
            .resource_points_at(
                "tenant-a",
                &ResourcePointReadRequest {
                    deadline_ms: 1000,
                    ..request
                },
            )
            .unwrap();
        assert_eq!(response.resources.len(), 1);
        assert!(response.resources[0].is_none());
    }
}
