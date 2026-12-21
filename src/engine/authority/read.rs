use super::*;

mod evidence;
mod evidence_batch;
mod evidence_point;
#[cfg(test)]
mod evidence_probe;
#[cfg(test)]
pub(in crate::engine) use evidence_probe::{
    attempts as evidence_payload_read_attempts, with_hook as with_evidence_read_hook,
};
mod observation;
#[cfg(test)]
mod point_budget_tests;
mod retention_point;

pub(in crate::engine) struct LocalAuthoritySnapshot {
    pub(super) requested: u64,
    pub(super) observed_head: u64,
    pub(super) objects: Box<dyn SnapshotReader>,
    closures: Option<Box<dyn SnapshotReader>>,
}

impl LocalAuthoritySnapshot {
    pub(in crate::engine) fn capture(
        storage: &LocalStorage,
        head: u64,
        requested: u64,
    ) -> Result<Self> {
        if requested > head {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        if storage.head().map_err(storage_error)?.0 < head {
            return Err(Error::Conflict(
                "authority storage is behind durable head; recovery required".into(),
            ));
        }
        Ok(Self {
            requested,
            observed_head: head,
            objects: storage
                .snapshot(CommitSeq(requested))
                .map_err(storage_error)?,
            closures: (requested != head)
                .then(|| storage.snapshot(CommitSeq(head)))
                .transpose()
                .map_err(storage_error)?,
        })
    }

    /// Capture both authority views with deadline-aware storage lock admission.
    pub(in crate::engine) fn capture_before(
        storage: &LocalStorage,
        head: u64,
        requested: u64,
        deadline: Deadline,
    ) -> Result<Self> {
        if requested > head {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        let pair = storage
            .snapshot_pair_before(CommitSeq(requested), CommitSeq(head), deadline)
            .map_err(|error| {
                if error.code == "SNAPSHOT_TOO_NEW" {
                    Error::Conflict(
                        "authority storage is behind durable head; recovery required".into(),
                    )
                } else {
                    authority_read_error(error)
                }
            })?;
        Ok(Self {
            requested,
            observed_head: head,
            objects: pair.earlier,
            closures: pair.later,
        })
    }

    pub(in crate::engine) fn requires_closure_lookup(&self) -> bool {
        self.closures.is_some()
    }

    fn read_resource(&self, tenant: &str, id: &str) -> Result<ResourceObject> {
        let object: ResourceObject = self.get(tenant, id)?.ok_or(Error::NotFound)?;
        if object.deleted {
            return Err(Error::NotFound);
        }
        Ok(object)
    }

    fn read_resources(
        &self,
        tenant: &str,
        limit: usize,
        keep: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>> {
        self.scan(tenant, limit, |object: &ResourceObject| {
            !object.deleted && keep(object)
        })
    }

    fn read_claims(
        &self,
        tenant: &str,
        valid_time: TimestampMillis,
        limit: usize,
    ) -> Result<Vec<Claim>> {
        self.scan(tenant, limit, |object: &Claim| {
            object.visible_at(self.requested, valid_time)
        })
    }

    fn read_objects_by_ids<T: AuthorityObject>(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<T>>> {
        const MAX_BATCH_ROWS: usize = 256;
        if ids.len() > MAX_BATCH_ROWS {
            return Err(Error::InvalidInput(
                "authority object batch exceeds 256 rows".into(),
            ));
        }
        deadline.check().map_err(authority_read_error)?;
        let mut keys = Vec::new();
        keys.try_reserve_exact(ids.len())
            .map_err(|_| Error::Backpressure {
                code: "AUTHORITY_LIMIT".into(),
                message: "authority object key batch allocation failed".into(),
            })?;
        keys.extend(ids.iter().map(|id| object_key::<T>(tenant, id)));
        let rows = self
            .objects
            .get_rows_with_options(
                &keys,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(authority_read_error)?;
        if rows.len() != keys.len() {
            return Err(corrupt_message("authority object batch lost key alignment"));
        }
        let mut objects = rows
            .into_iter()
            .zip(ids.iter().zip(&keys))
            .map(|(row, (id, key))| {
                row.map(|row| self.decode_keyed::<T>(&row, tenant, id, key))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let Some(closures) = &self.closures else {
            return Ok(objects);
        };
        let mut closure_keys = Vec::new();
        closure_keys
            .try_reserve_exact(objects.iter().flatten().count())
            .map_err(|_| Error::Backpressure {
                code: "AUTHORITY_LIMIT".into(),
                message: "authority closure key batch allocation failed".into(),
            })?;
        closure_keys.extend(objects.iter().flatten().map(closure_key));
        let closure_rows = closures
            .get_rows_with_options(
                &closure_keys,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(authority_read_error)?;
        let mut closure_rows = closure_rows.into_iter();
        for object in &mut objects {
            let Some(value) = object.take() else {
                continue;
            };
            let closure = closure_rows.next().ok_or_else(|| {
                corrupt_message("authority closure batch lost caller-order alignment")
            })?;
            *object = Some(self.apply_closure(value, closure.as_ref())?);
        }
        if closure_rows.next().is_some() {
            return Err(corrupt_message(
                "authority closure batch exceeded caller-order alignment",
            ));
        }
        Ok(objects)
    }

    fn get<T: AuthorityObject>(&self, tenant: &str, id: &str) -> Result<Option<T>> {
        let key = object_key::<T>(tenant, id);
        self.objects
            .get_row(&key)
            .map_err(storage_error)?
            .map(|row| {
                self.decode_keyed::<T>(&row, tenant, id, &key)
                    .and_then(|value| self.close(value))
            })
            .transpose()
    }

    fn decode_requested<T: AuthorityObject>(
        &self,
        row: &cognivium_storage_api::SnapshotRow,
        tenant: &str,
        id: &str,
    ) -> Result<T> {
        let object = self.decode::<T>(row)?;
        if object.tenant() != tenant || object.id() != id {
            return Err(corrupt_message(
                "authority object does not match requested identity",
            ));
        }
        Ok(object)
    }

    pub(in crate::engine) fn decode_typed_resource_candidate(
        &self,
        row: &cognivium_storage_api::SnapshotRow,
        tenant: &str,
        deadline: Deadline,
        observer: cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<ResourceObject> {
        self.decode_typed_candidate(row, tenant, deadline, observer)
    }

    pub(in crate::engine) fn decode_typed_claim_candidate(
        &self,
        row: &cognivium_storage_api::SnapshotRow,
        tenant: &str,
        deadline: Deadline,
        observer: cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<Claim> {
        self.decode_typed_candidate(row, tenant, deadline, observer)
    }

    fn decode_typed_candidate<T: AuthorityObject>(
        &self,
        row: &cognivium_storage_api::SnapshotRow,
        tenant: &str,
        deadline: Deadline,
        observer: cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<T> {
        let object = self.decode::<T>(row)?;
        if object.tenant() != tenant {
            return Err(corrupt_message(
                "typed authority candidate violates its tenant predicate",
            ));
        }
        self.close_with_options(object, deadline, observer)
    }

    fn decode<T: AuthorityObject>(&self, row: &cognivium_storage_api::SnapshotRow) -> Result<T> {
        let object = self.decode_envelope::<T>(row)?;
        if row.resource_id != object_key::<T>(object.tenant(), object.id()) {
            return Err(corrupt_message(
                "authority object identity, format or version is invalid",
            ));
        }
        Ok(object)
    }

    // key is the actual request key computed from this tenant and ID, at
    // the same input position. Check both identities before exposing a row.
    fn decode_keyed<T: AuthorityObject>(
        &self,
        row: &cognivium_storage_api::SnapshotRow,
        tenant: &str,
        id: &str,
        key: &ResourceId,
    ) -> Result<T> {
        let object = self.decode_envelope::<T>(row)?;
        if &row.resource_id != key || object.tenant() != tenant || object.id() != id {
            return Err(corrupt_message(
                "authority object does not match requested identity",
            ));
        }
        Ok(object)
    }

    fn decode_envelope<T: AuthorityObject>(
        &self,
        row: &cognivium_storage_api::SnapshotRow,
    ) -> Result<T> {
        #[cfg(test)]
        if T::TYPE_URL == Observation::TYPE_URL {
            OBSERVATION_DECODE_CALLS.with(|calls| calls.set(calls.get() + 1));
        }
        let stored: StoredObject<T> = paired::decode(&row.payload)?;
        let object = stored.object;
        if stored.version != 1
            || object.system_from() == 0
            || object.system_from() > self.requested
            || object.system_to().is_some()
            || row.commit_seq.0 != object.system_from()
            || row.schema_version != 1
            || row.type_url != T::TYPE_URL
        {
            return Err(corrupt_message(
                "authority object identity, format or version is invalid",
            ));
        }
        Ok(object)
    }

    fn close<T: AuthorityObject>(&self, object: T) -> Result<T> {
        let row = self
            .closures
            .as_ref()
            .map(|closures| closures.get_row(&closure_key(&object)))
            .transpose()
            .map_err(storage_error)?
            .flatten();
        self.apply_closure(object, row.as_ref())
    }

    fn close_with_options<T: AuthorityObject>(
        &self,
        object: T,
        deadline: Deadline,
        observer: cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<T> {
        deadline.check().map_err(authority_read_error)?;
        let row = if let Some(closures) = &self.closures {
            closures
                .get_rows_with_options(
                    std::slice::from_ref(&closure_key(&object)),
                    PointBatchOptions {
                        deadline: Some(deadline),
                        observer: Some(observer),
                    },
                )
                .map_err(authority_read_error)?
                .into_iter()
                .next()
                .flatten()
        } else {
            None
        };
        self.apply_closure(object, row.as_ref())
    }

    fn apply_closure<T: AuthorityObject>(
        &self,
        mut object: T,
        row: Option<&cognivium_storage_api::SnapshotRow>,
    ) -> Result<T> {
        if let Some(row) = row {
            let closure: Closure = serde_json::from_slice(&row.payload).map_err(json_corruption)?;
            if closure.version != 1
                || closure.domain != T::DOMAIN
                || closure.tenant != object.tenant()
                || closure.id != object.id()
                || closure.system_from != object.system_from()
                || closure.system_to <= object.system_from()
                || closure.system_to <= self.requested
                || closure.system_to > self.observed_head
                || row.commit_seq.0 != closure.system_to
                || row.schema_version != 1
                || row.type_url != "cognivium.object.closure.v1"
            {
                return Err(corrupt_message(
                    "authority closure identity or interval is invalid",
                ));
            }
            object.set_system_to(Some(closure.system_to));
        }
        Ok(object)
    }

    fn scan<T: AuthorityObject>(
        &self,
        tenant: &str,
        limit: usize,
        mut keep: impl FnMut(&T) -> bool,
    ) -> Result<Vec<T>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        // Physical hash order is not public logical-ID order. Retain only the
        // smallest requested IDs, never all matching object payloads.
        let mut output = BTreeMap::new();
        let mut error = None;
        self.objects
            .scan_type_batches(T::TYPE_URL, 256, &mut |batch| {
                for row in batch {
                    let result = (|| {
                        let object = self.decode::<T>(row)?;
                        if object.tenant() == tenant
                            && keep(&object)
                            && (output.len() < limit
                                || output.last_key_value().is_some_and(
                                    |(last, _): (&String, &T)| object.id() < last.as_str(),
                                ))
                        {
                            output.insert(object.id().to_owned(), object);
                            if output.len() > limit {
                                output.pop_last();
                            }
                        }
                        Ok(())
                    })();
                    if let Err(cause) = result {
                        error = Some(cause);
                        return Ok(false);
                    }
                }
                Ok(true)
            })
            .map_err(storage_error)?;
        if let Some(error) = error {
            return Err(error);
        }
        output
            .into_values()
            .map(|object| self.close(object))
            .collect()
    }

    fn visit_current<T: AuthorityObject>(
        &self,
        deadline: Deadline,
        options: Option<&cognivium_storage_api::TypeScanOptions>,
        visitor: &mut dyn FnMut(&T) -> Result<bool>,
    ) -> Result<()> {
        const BATCH_ROWS: usize = 256;
        if self.requested != self.observed_head {
            return Err(Error::Conflict(
                "current authority stream requires the durable head snapshot".into(),
            ));
        }
        deadline.check().map_err(authority_read_error)?;
        let mut error = None;
        let mut visit = |batch: &[cognivium_storage_api::SnapshotRow]| {
            for row in batch {
                let result = (|| {
                    deadline.check().map_err(authority_read_error)?;
                    let object = self.decode::<T>(row)?;
                    visitor(&object)
                })();
                match result {
                    Ok(true) => {}
                    Ok(false) => return Ok(false),
                    Err(cause) => {
                        error = Some(cause);
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        };
        match options {
            Some(options) => self.objects.scan_type_batches_with_options(
                T::TYPE_URL,
                BATCH_ROWS,
                options,
                &mut visit,
            ),
            None => self
                .objects
                .scan_type_batches(T::TYPE_URL, BATCH_ROWS, &mut visit),
        }
        .map_err(authority_read_error)?;
        if let Some(error) = error {
            return Err(error);
        }
        Ok(())
    }

    fn visit_index_objects<T: AuthorityObject>(
        &self,
        options: Option<&cognivium_storage_api::TypeScanOptions>,
        memory: &SharedMemoryBudget,
        visitor: &mut dyn FnMut(T, cognivium_common::MemoryReservation) -> Result<bool>,
    ) -> Result<()> {
        const BATCH_ROWS: usize = 256;
        if self.requested != self.observed_head {
            return Err(Error::Conflict(
                "index source requires the current durable authority head".into(),
            ));
        }
        let check_deadline = || {
            options.map_or(Ok(()), |options| {
                options.deadline.check().map_err(authority_read_error)
            })
        };
        check_deadline()?;
        let mut error = None;
        let mut visit = |batch: &[cognivium_storage_api::SnapshotRow]| {
            for row in batch {
                let result = (|| {
                    check_deadline()?;
                    if let Some(options) = options {
                        consume_retrieval_payload(&options.work, row.payload.len())?;
                    }
                    let reservation = reserve_retrieval_decoder(memory, row.payload.len())?;
                    let object = self.decode::<T>(row)?;
                    if object.system_from() > self.requested {
                        return Err(corrupt_message(
                            "index source object escaped its authority snapshot",
                        ));
                    }
                    visitor(object, reservation)
                })();
                match result {
                    Ok(true) => {}
                    Ok(false) => return Ok(false),
                    Err(cause) => {
                        error = Some(cause);
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        };
        match options {
            Some(options) => self.objects.scan_type_batches_with_options(
                T::TYPE_URL,
                BATCH_ROWS,
                options,
                &mut visit,
            ),
            None => self
                .objects
                .scan_type_batches(T::TYPE_URL, BATCH_ROWS, &mut visit),
        }
        .map_err(authority_read_error)?;
        if let Some(error) = error {
            return Err(error);
        }
        check_deadline()
    }
}

impl AuthorityReadSnapshot for LocalAuthoritySnapshot {
    fn query_audit_duplicate(
        &self,
        tenant: &str,
        execution_id: &str,
        page_ordinal: u32,
    ) -> Result<bool> {
        if self.requested != self.observed_head {
            return Err(Error::Conflict(
                "Query audit deduplication requires current head".into(),
            ));
        }
        super::query_audit::read_dedup(
            self.objects.as_ref(),
            tenant,
            execution_id,
            page_ordinal,
            None,
        )
        .map(|locator| locator.is_some())
    }

    fn query_audit_locators(
        &self,
        tenant: &str,
        after_seq: u64,
        through_seq: u64,
        max_rows: usize,
        max_bytes: usize,
        deadline: Deadline,
    ) -> Result<super::query_audit::LocatorPage> {
        super::query_audit::read_page(
            self,
            tenant,
            after_seq,
            through_seq,
            max_rows,
            max_bytes,
            deadline,
        )
    }
    fn object_identity_at_verified_history(
        &self,
        tenant: &str,
        kind: cognivium_policy::ObjectKind,
        id: &str,
        prefix_source: [u8; 32],
        deadline: Deadline,
    ) -> Result<ObjectIdentity> {
        self.read_identity_at(tenant, kind, id, deadline, true, Some(prefix_source))
    }
    fn object_identity(
        &self,
        tenant: &str,
        kind: cognivium_policy::ObjectKind,
        id: &str,
        deadline: Deadline,
    ) -> Result<ObjectIdentity> {
        self.read_object_identity(tenant, kind, id, deadline)
    }

    fn visit_durable_record_bytes(
        &self,
        seq: CommitSeq,
        maximum_payload_bytes: usize,
        deadline: Deadline,
        visitor: &mut AuthorityDurableBytesVisitor<'_>,
    ) -> Result<()> {
        self.visit_record_bytes(seq, maximum_payload_bytes, deadline, visitor)
    }
    fn security_history_link(
        &self,
        tenant: &str,
        generation: u64,
        deadline: Deadline,
    ) -> Result<Option<SecurityHistoryLink>> {
        self.history_link(tenant, generation, deadline)
    }

    fn projection_source(&self) -> Result<ProjectionSourceDigest> {
        if self.requested == 0 {
            return Ok(ProjectionSourceDigest::empty());
        }
        let row = self
            .objects
            .get_row_with_payload_limit(
                &coverage_v2_key(self.requested),
                88,
                PointBatchOptions::default(),
            )
            .map_err(storage_error)?
            .ok_or_else(|| corrupt_message("authority snapshot has no epoch-2 coverage"))?;
        let coverage = validate_coverage_row(&row, self.requested)?;
        let v3 = self
            .objects
            .get_row_with_payload_limit(
                &coverage_v3_key(self.requested),
                88,
                PointBatchOptions::default(),
            )
            .map_err(storage_error)?
            .ok_or_else(|| corrupt_message("authority snapshot has no epoch-3 coverage"))?;
        let v3 = validate_coverage_v3_row(&v3, self.requested)?;
        if v3.source_digest != coverage.source_digest {
            return Err(corrupt_message(
                "epoch-3 and epoch-2 authority coverage sources differ",
            ));
        }
        Ok(ProjectionSourceDigest::resume(
            coverage.head,
            coverage.source_digest,
        ))
    }

    fn review_directory_prefix(
        &self,
        source: ProjectionSourceDigest,
    ) -> Result<Option<VerifiedReviewDirectoryPrefix>> {
        if self.requested != self.observed_head || source.head() != self.requested {
            return Err(corrupt_message(
                "review directory requires a fixed current prefix",
            ));
        }
        VerifiedReviewDirectoryPrefix::load(
            self.objects.as_ref(),
            source,
            PointBatchOptions::default(),
        )
    }

    fn open_review_directory(
        &self,
        request: &ReviewDirectoryRequest<'_>,
    ) -> Result<ReviewDirectoryCursor> {
        review_directory::stream::open(
            self.objects.as_ref(),
            self.requested,
            self.observed_head,
            request,
        )
    }

    fn visit_current_resources(
        &self,
        deadline: Deadline,
        visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        self.visit_current(deadline, None, visitor)
    }

    fn visit_current_claims(
        &self,
        deadline: Deadline,
        visitor: &mut AuthorityClaimVisitor<'_>,
    ) -> Result<()> {
        self.visit_current(deadline, None, visitor)
    }

    fn visit_current_resources_with_budget(
        &self,
        options: &cognivium_storage_api::TypeScanOptions,
        visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        self.visit_current(options.deadline, Some(options), visitor)
    }

    fn visit_current_evidence_with_budget(
        &self,
        options: &cognivium_storage_api::TypeScanOptions,
        visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<()> {
        self.visit_current(options.deadline, Some(options), visitor)
    }

    fn visit_current_claims_with_budget(
        &self,
        options: &cognivium_storage_api::TypeScanOptions,
        visitor: &mut AuthorityClaimVisitor<'_>,
    ) -> Result<()> {
        self.visit_current(options.deadline, Some(options), visitor)
    }

    fn visit_index_claims(
        &self,
        options: Option<&cognivium_storage_api::TypeScanOptions>,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityIndexClaimVisitor<'_>,
    ) -> Result<()> {
        self.visit_index_objects(options, memory, visitor)
    }

    fn visit_index_resources(
        &self,
        options: Option<&cognivium_storage_api::TypeScanOptions>,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityIndexResourceVisitor<'_>,
    ) -> Result<()> {
        self.visit_index_objects(options, memory, visitor)
    }

    fn visit_index_memories(
        &self,
        options: Option<&cognivium_storage_api::TypeScanOptions>,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityIndexMemoryVisitor<'_>,
    ) -> Result<()> {
        let _ = self.projection_source()?;
        self.visit_index_objects(options, memory, visitor)
    }

    fn visit_retrieval_claims(
        &self,
        tenant: &str,
        valid_time: TimestampMillis,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityRetrievalClaimVisitor<'_>,
    ) -> Result<()> {
        const BATCH_ROWS: usize = 256;
        const MAXIMUM_CLOSURE_BYTES: usize = 4 * 1024;
        options.deadline.check().map_err(authority_read_error)?;
        let mut error = None;
        self.objects
            .scan_type_batches_with_options(Claim::TYPE_URL, BATCH_ROWS, options, &mut |batch| {
                for row in batch {
                    let result = (|| {
                        options.deadline.check().map_err(authority_read_error)?;
                        consume_retrieval_payload(&options.work, row.payload.len())?;
                        let reservation = reserve_retrieval_decoder(memory, row.payload.len())?;
                        let mut claim = self.decode::<Claim>(row)?;
                        if claim.tenant_id != tenant
                            || !claim.visible_at(self.requested, valid_time)
                        {
                            return Ok(true);
                        }
                        if let Some(closures) = &self.closures {
                            options
                                .work
                                .with_budget(|work| work.consume_candidates(1))
                                .map_err(authority_read_error)?;
                            let closure = closures
                                .get_row_with_payload_limit(
                                    &closure_key(&claim),
                                    MAXIMUM_CLOSURE_BYTES,
                                    PointBatchOptions {
                                        deadline: Some(options.deadline),
                                        observer: None,
                                    },
                                )
                                .map_err(authority_read_error)?;
                            if let Some(row) = &closure {
                                consume_retrieval_payload(&options.work, row.payload.len())?;
                            }
                            claim = self.apply_closure(claim, closure.as_ref())?;
                        }
                        visitor(claim, reservation)
                    })();
                    match result {
                        Ok(true) => {}
                        Ok(false) => return Ok(false),
                        Err(cause) => {
                            error = Some(cause);
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            })
            .map_err(authority_read_error)?;
        if let Some(error) = error {
            return Err(error);
        }
        Ok(())
    }

    fn visit_current_claim_keys(
        &self,
        tenant: &str,
        ids: &[String],
        valid_time: TimestampMillis,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityRetrievalClaimVisitor<'_>,
    ) -> Result<bool> {
        if self.requested != self.observed_head || self.closures.is_some() {
            return Ok(false);
        }
        // The original cumulative byte balance is enforced at each point.
        self.read_retrieval_points::<Claim>(
            tenant,
            ids,
            usize::MAX,
            options,
            memory,
            &mut |claim, owner| {
                let owned = (claim, owner);
                if !owned.0.visible_at(self.requested, valid_time) {
                    return Ok(true);
                }
                visitor(owned.0, owned.1)
            },
        )?;
        Ok(true)
    }

    fn visit_retrieval_contradictions(
        &self,
        tenant: &str,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityRetrievalContradictionVisitor<'_>,
    ) -> Result<()> {
        const BATCH_ROWS: usize = 256;
        options.deadline.check().map_err(authority_read_error)?;
        let kind = crate::engine::contradiction::format::RELATION_TYPE_URL;
        if self.objects.definitely_excludes_type(kind) {
            return Ok(());
        }
        let mut error = None;
        self.objects
            .scan_type_batches_with_options(kind, BATCH_ROWS, options, &mut |batch| {
                for row in batch {
                    let result = (|| {
                        options.deadline.check().map_err(authority_read_error)?;
                        consume_retrieval_payload(&options.work, row.payload.len())?;
                        let reservation = reserve_retrieval_decoder(memory, row.payload.len())?;
                        let relation =
                            crate::engine::contradiction::format::decode_relation_row(row)?;
                        if relation.system_from > self.requested {
                            return Err(corrupt_message(
                                "contradiction escaped its retrieval snapshot",
                            ));
                        }
                        if relation.tenant_id != tenant {
                            return Ok(true);
                        }
                        visitor(relation, reservation)
                    })();
                    match result {
                        Ok(true) => {}
                        Ok(false) => return Ok(false),
                        Err(cause) => {
                            error = Some(cause);
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            })
            .map_err(authority_read_error)?;
        if let Some(error) = error {
            return Err(error);
        }
        Ok(())
    }

    fn visit_retrieval_evidence(
        &self,
        tenant: &str,
        ids: &[String],
        maximum_payload_bytes: usize,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityRetrievalEvidenceVisitor<'_>,
    ) -> Result<()> {
        self.read_retrieval_evidence(tenant, ids, maximum_payload_bytes, options, memory, visitor)
    }

    fn visit_evidence_batch_bounded(
        &self,
        tenant: &str,
        ids: &[String],
        maximum_payload_bytes: usize,
        options: &cognivium_storage_api::TypeScanOptions,
        memory: &SharedMemoryBudget,
        visitor: &mut AuthorityEvidenceBatchVisitor<'_>,
    ) -> Result<()> {
        self.read_evidence_batch(tenant, ids, maximum_payload_bytes, options, memory, visitor)
    }

    fn visit_durable_records(
        &self,
        after: CommitSeq,
        through: CommitSeq,
        batch_rows: usize,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
        visitor: &mut AuthorityDurableRecordVisitor<'_>,
    ) -> Result<()> {
        self.visit_records(after, through, batch_rows, memory, deadline, visitor)
    }

    fn observation(&self, tenant: &str, id: &str) -> Result<Observation> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn observation_bounded(
        &self,
        tenant: &str,
        id: &str,
        maximum_payload_bytes: usize,
        work: &mut ResourceBudget,
        memory: &SharedMemoryBudget,
    ) -> Result<(Observation, cognivium_common::MemoryReservation)> {
        self.read_admitted_observation(
            tenant,
            id,
            maximum_payload_bytes,
            work,
            &mut |bytes| {
                memory.reserve(bytes).map_err(|error| Error::Backpressure {
                    code: "AUTHORITY_RETRIEVAL_MEMORY".into(),
                    message: error.message,
                })
            },
            authority_read_error,
        )
    }

    fn observation_admitted(
        &self,
        tenant: &str,
        id: &str,
        maximum_payload_bytes: usize,
        work: &mut ResourceBudget,
        admit: &mut dyn FnMut(usize) -> Result<cognivium_common::MemoryReservation>,
    ) -> Result<(Observation, cognivium_common::MemoryReservation)> {
        self.read_admitted_observation(tenant, id, maximum_payload_bytes, work, admit, |error| {
            if error.code == "STORAGE_LIMIT" {
                Error::Backpressure {
                    code: error.code,
                    message: error.message,
                }
            } else {
                authority_read_error(error)
            }
        })
    }

    fn visit_evidence_point_bounded(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<bool> {
        self.read_evidence_point(tenant, id, read, visitor)
    }

    #[cfg(test)]
    fn evidence(&self, tenant: &str, id: &str) -> Result<Evidence> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn claim(&self, tenant: &str, id: &str) -> Result<Claim> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn visit_retention_claim_bounded(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut dyn FnMut(&Claim, usize) -> Result<bool>,
    ) -> Result<bool> {
        self.read_retention_point(tenant, id, read, visitor)
    }

    fn visit_retention_resource_bounded(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut dyn FnMut(&ResourceObject, usize) -> Result<bool>,
    ) -> Result<bool> {
        self.read_retention_point(tenant, id, read, visitor)
    }

    fn claims_by_ids(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<Claim>>> {
        self.read_objects_by_ids(tenant, ids, deadline)
    }

    fn contradiction_relation(&self, tenant: &str, id: &str) -> Result<ContradictionRelation> {
        self.objects
            .get_row(&contradiction::format::relation_key(tenant, id))
            .map_err(storage_error)?
            .map(|row| contradiction::format::decode_relation(&row, tenant, id))
            .transpose()?
            .ok_or(Error::NotFound)
    }

    fn resource(&self, tenant: &str, id: &str) -> Result<ResourceObject> {
        self.read_resource(tenant, id)
    }
    fn resource_bounded(
        &self,
        tenant: &str,
        id: &str,
        maximum_payload_bytes: usize,
        work: &mut ResourceBudget,
        memory: &SharedMemoryBudget,
    ) -> Result<(ResourceObject, cognivium_common::MemoryReservation)> {
        let row = cognivium_storage_api::read_point_with_budget(
            self.objects.as_ref(),
            &object_key::<ResourceObject>(tenant, id),
            maximum_payload_bytes,
            work,
        )
        .map_err(authority_read_error)?
        .ok_or(Error::NotFound)?;
        // Reserve before recursive JSON materialization. The conservative
        // bound covers container allocations, owned keys/values and closure.
        let bytes = row
            .payload
            .len()
            .checked_mul(256)
            .and_then(|n| n.checked_add(16 * 1024))
            .ok_or_else(|| Error::InvalidInput("resource decoder bound overflows".into()))?;
        let owner = memory.reserve(bytes).map_err(|_| Error::Backpressure {
            code: "AUTHORITY_DECODE_MEMORY".into(),
            message: "resource decoder memory unavailable".into(),
        })?;
        let object = self.decode_requested::<ResourceObject>(&row, tenant, id)?;
        let closure = if let Some(closures) = &self.closures {
            cognivium_storage_api::read_point_with_budget(
                closures.as_ref(),
                &closure_key(&object),
                4096,
                work,
            )
            .map_err(authority_read_error)?
        } else {
            None
        };
        let object = self.apply_closure(object, closure.as_ref())?;
        if object.deleted {
            return Err(Error::NotFound);
        }
        work.check_deadline().map_err(authority_read_error)?;
        Ok((object, owner))
    }

    fn resources_by_ids(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<ResourceObject>>> {
        Ok(self
            .read_objects_by_ids::<ResourceObject>(tenant, ids, deadline)?
            .into_iter()
            .map(|resource| resource.filter(|resource| !resource.deleted))
            .collect())
    }

    fn resource_version(&self, tenant: &str, id: &str) -> Result<ResourceObject> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn memory_version(&self, tenant: &str, id: &str) -> Result<MemoryRecord> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn memory_bounded(
        &self,
        tenant: &str,
        id: &str,
        maximum_payload_bytes: usize,
        work: &mut ResourceBudget,
        memory: &SharedMemoryBudget,
    ) -> Result<(MemoryRecord, cognivium_common::MemoryReservation)> {
        let row = cognivium_storage_api::read_point_with_budget(
            self.objects.as_ref(),
            &object_key::<MemoryRecord>(tenant, id),
            maximum_payload_bytes,
            work,
        )
        .map_err(authority_read_error)?
        .ok_or(Error::NotFound)?;
        // Reserve before recursive JSON materialization. The conservative
        // bound covers strings, recursive content, provenance and closure.
        let bytes = row
            .payload
            .len()
            .checked_mul(256)
            .and_then(|n| n.checked_add(16 * 1024))
            .ok_or_else(|| Error::InvalidInput("Memory decoder bound overflows".into()))?;
        let owner = memory.reserve(bytes).map_err(|_| Error::Backpressure {
            code: "AUTHORITY_DECODE_MEMORY".into(),
            message: "Memory decoder memory unavailable".into(),
        })?;
        let object = self.decode_requested::<MemoryRecord>(&row, tenant, id)?;
        let closure = if let Some(closures) = &self.closures {
            cognivium_storage_api::read_point_with_budget(
                closures.as_ref(),
                &closure_key(&object),
                4096,
                work,
            )
            .map_err(authority_read_error)?
        } else {
            None
        };
        let object = self.apply_closure(object, closure.as_ref())?;
        work.check_deadline().map_err(authority_read_error)?;
        Ok((object, owner))
    }

    fn deletion_record(&self, tenant: &str, id: &str) -> Result<DeletionRecord> {
        let row = self
            .objects
            .get_row(&super::super::deletion_ledger::format::key(tenant, id))
            .map_err(storage_error)?
            .ok_or(Error::NotFound)?;
        super::super::deletion_ledger::format::decode(&row, tenant, id)
    }

    fn deletion_retry(
        &self,
        tenant: &str,
        id: &str,
        domain: cognivium_deletion_api::DeletionDomain,
    ) -> Result<Option<super::super::deletion_ledger::retry::DeletionRetryState>> {
        self.objects
            .get_row(&super::super::deletion_ledger::retry::key(
                tenant, id, domain,
            )?)
            .map_err(storage_error)?
            .map(|row| super::super::deletion_ledger::retry::decode(&row, tenant, id, domain))
            .transpose()
    }

    fn resources(
        &self,
        tenant: &str,
        limit: usize,
        keep: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>> {
        self.read_resources(tenant, limit, keep)
    }

    fn claims(
        &self,
        tenant: &str,
        valid_time: TimestampMillis,
        limit: usize,
    ) -> Result<Vec<Claim>> {
        self.read_claims(tenant, valid_time, limit)
    }
}

#[allow(dead_code)] // exercised by contract tests before epoch-2 cutover
pub(in crate::engine) fn authority_read_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.code == "BUDGET_EXCEEDED" {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if matches!(
        error.code.as_str(),
        "UNSUPPORTED_STORAGE_OPERATION" | "SCAN_BUDGET_CONTRACT" | "POINT_BUDGET_CONTRACT"
    ) {
        Error::Conflict(format!("{}: {}", error.code, error.message))
    } else {
        storage_error(error)
    }
}

fn consume_retrieval_payload(
    work: &cognivium_common::SharedResourceBudget,
    bytes: usize,
) -> Result<()> {
    let bytes = u64::try_from(bytes)
        .map_err(|_| Error::InvalidInput("authority payload size exceeds u64".into()))?;
    work.with_budget(|budget| budget.consume_io(bytes))
        .map_err(authority_read_error)
}

fn reserve_retrieval_decoder(
    memory: &SharedMemoryBudget,
    payload_bytes: usize,
) -> Result<cognivium_common::MemoryReservation> {
    let bytes = retrieval_decoder_bytes(payload_bytes)?;
    memory.reserve(bytes).map_err(|error| Error::Backpressure {
        code: "AUTHORITY_RETRIEVAL_MEMORY".into(),
        message: error.message,
    })
}

const RETRIEVAL_DECODER_FACTOR: usize = 256;
const RETRIEVAL_DECODER_FIXED: usize = 16 * 1024;

pub(super) fn retrieval_decoder_bytes(payload_bytes: usize) -> Result<usize> {
    payload_bytes
        .checked_mul(RETRIEVAL_DECODER_FACTOR)
        .and_then(|bytes| bytes.checked_add(RETRIEVAL_DECODER_FIXED))
        .ok_or_else(|| Error::Backpressure {
            code: "AUTHORITY_RETRIEVAL_MEMORY".into(),
            message: "authority retrieval decoder bound overflows".into(),
        })
}

#[cfg(test)]
thread_local! {static OBSERVATION_POINT_CALLS:std::cell::Cell<usize>=const {std::cell::Cell::new(0)};}
#[cfg(test)]
pub(in crate::engine) fn observation_point_calls() -> usize {
    OBSERVATION_POINT_CALLS.with(std::cell::Cell::get)
}

#[cfg(test)]
thread_local! {static OBSERVATION_DECODE_CALLS:std::cell::Cell<usize>=const {std::cell::Cell::new(0)};}
#[cfg(test)]
pub(in crate::engine) fn observation_decode_calls() -> usize {
    OBSERVATION_DECODE_CALLS.with(std::cell::Cell::get)
}
