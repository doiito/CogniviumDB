use super::*;

pub(in crate::engine) struct LocalAuthoritySnapshot {
    requested: u64,
    observed_head: u64,
    objects: Box<dyn SnapshotReader>,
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

    fn get<T: AuthorityObject>(&self, tenant: &str, id: &str) -> Result<Option<T>> {
        let key = object_key::<T>(tenant, id);
        self.objects
            .get_row(&key)
            .map_err(storage_error)?
            .map(|row| {
                let object = self.decode::<T>(&row)?;
                if object.tenant() != tenant || object.id() != id {
                    return Err(corrupt_message(
                        "authority object does not match requested identity",
                    ));
                }
                self.close(object)
            })
            .transpose()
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

    fn close<T: AuthorityObject>(&self, mut object: T) -> Result<T> {
        if let Some(closures) = &self.closures
            && let Some(row) = closures
                .get_row(&closure_key(&object))
                .map_err(storage_error)?
        {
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
}

impl AuthorityReadSnapshot for LocalAuthoritySnapshot {
    fn observation(&self, tenant: &str, id: &str) -> Result<Observation> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn claim(&self, tenant: &str, id: &str) -> Result<Claim> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
    }

    fn resource(&self, tenant: &str, id: &str) -> Result<ResourceObject> {
        self.read_resource(tenant, id)
    }

    fn resource_version(&self, tenant: &str, id: &str) -> Result<ResourceObject> {
        self.get(tenant, id)?.ok_or(Error::NotFound)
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
