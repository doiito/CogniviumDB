use super::*;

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
        let mut objects = rows
            .into_iter()
            .zip(ids)
            .map(|(row, id)| {
                row.map(|row| self.decode_requested::<T>(&row, tenant, id))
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
                self.decode_requested::<T>(&row, tenant, id)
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

    #[allow(dead_code)] // exercised by contract tests before epoch-2 cutover
    fn read_evidences(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<Evidence>>> {
        const MAX_BATCH_ROWS: usize = 256;
        if ids.len() > MAX_BATCH_ROWS {
            return Err(Error::InvalidInput(
                "authority evidence batch exceeds 256 rows".into(),
            ));
        }
        deadline.check().map_err(authority_read_error)?;
        let mut keys = Vec::new();
        keys.try_reserve_exact(ids.len())
            .map_err(|_| Error::Backpressure {
                code: "AUTHORITY_LIMIT".into(),
                message: "authority evidence key batch allocation failed".into(),
            })?;
        keys.extend(ids.iter().map(|id| object_key::<Evidence>(tenant, id)));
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
        rows.into_iter()
            .zip(ids)
            .map(|(row, id)| {
                row.map(|row| self.decode_requested::<Evidence>(&row, tenant, id))
                    .transpose()
            })
            .collect()
    }

    fn decode<T: AuthorityObject>(&self, row: &cognivium_storage_api::SnapshotRow) -> Result<T> {
        let stored: StoredObject<T> =
            serde_json::from_slice(&row.payload).map_err(json_corruption)?;
        let object = stored.object;
        if stored.version != 1
            || object.system_from() == 0
            || object.system_from() > self.requested
            || object.system_to().is_some()
            || row.resource_id != object_key::<T>(object.tenant(), object.id())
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
}

impl AuthorityReadSnapshot for LocalAuthoritySnapshot {
    fn visit_durable_record_bytes(
        &self,
        seq: CommitSeq,
        maximum_payload_bytes: usize,
        deadline: Deadline,
        visitor: &mut AuthorityDurableBytesVisitor<'_>,
    ) -> Result<()> {
        self.visit_record_bytes(seq, maximum_payload_bytes, deadline, visitor)
    }

    fn projection_source(&self) -> Result<ProjectionSourceDigest> {
        if self.requested == 0 {
            return Ok(ProjectionSourceDigest::empty());
        }
        let row = self
            .objects
            .get_row(&coverage_v2_key(self.requested))
            .map_err(storage_error)?
            .ok_or_else(|| corrupt_message("authority snapshot has no epoch-2 coverage"))?;
        let coverage = validate_coverage_row(&row, self.requested)?;
        Ok(ProjectionSourceDigest::resume(
            coverage.head,
            coverage.source_digest,
        ))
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

    fn visit_durable_records(
        &self,
        after: CommitSeq,
        through: CommitSeq,
        batch_rows: usize,
        deadline: Deadline,
        visitor: &mut AuthorityDurableRecordVisitor<'_>,
    ) -> Result<()> {
        self.visit_records(after, through, batch_rows, deadline, visitor)
    }

    fn observation(&self, tenant: &str, id: &str) -> Result<Observation> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn evidence(&self, tenant: &str, id: &str) -> Result<Evidence> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn evidences(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<Evidence>>> {
        self.read_evidences(tenant, ids, deadline)
    }

    fn claim(&self, tenant: &str, id: &str) -> Result<Claim> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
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
pub(super) fn authority_read_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.code == "BUDGET_EXCEEDED" {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if matches!(
        error.code.as_str(),
        "UNSUPPORTED_STORAGE_OPERATION" | "SCAN_BUDGET_CONTRACT"
    ) {
        Error::Conflict(format!("{}: {}", error.code, error.message))
    } else {
        storage_error(error)
    }
}
