use super::*;

pub(in crate::engine) fn needs_migration(storage: &LocalStorage, head: u64) -> Result<bool> {
    if head == 0 {
        return Ok(false);
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    if let Some(row) = snapshot
        .get_row(&coverage_v2_key(head))
        .map_err(storage_error)?
    {
        let coverage = decode_coverage_v2(&row.payload)?;
        if coverage.head != head
            || row.commit_seq.0 != head
            || row.schema_version != 1
            || row.type_url != "cognivium.object.coverage.v2"
        {
            return Err(corrupt_message(
                "epoch-2 object projection coverage metadata is invalid",
            ));
        }
        return Ok(false);
    }
    let Some(row) = snapshot
        .get_row(&coverage_key(head))
        .map_err(storage_error)?
    else {
        return Ok(true);
    };
    let coverage: Coverage = serde_json::from_slice(&row.payload).map_err(json_corruption)?;
    if coverage.version != 1
        || coverage.head == 0
        || coverage.head != head
        || row.commit_seq.0 != coverage.head
        || row.schema_version != 1
        || row.type_url != "cognivium.object.coverage.v1"
    {
        return Err(corrupt_message(
            "object projection coverage is incompatible or ahead of head",
        ));
    }
    Ok(false)
}

enum Entry<'a> {
    Resource(&'a ResourceObject),
    Claim(&'a Claim),
    ResourceClosure(&'a ResourceObject, u64),
    ClaimClosure(&'a Claim, u64),
    Coverage(u64),
}

impl Entry<'_> {
    fn mutation(self) -> Result<Mutation> {
        match self {
            Self::Resource(object) => object_mutation(object),
            Self::Claim(object) => object_mutation(object),
            Self::ResourceClosure(object, end) => closure_mutation(object, end),
            Self::ClaimClosure(object, end) => closure_mutation(object, end),
            Self::Coverage(head) => coverage_mutation(head),
        }
    }
}

pub(in crate::engine) fn migrate(storage: &LocalStorage, state: &State) -> Result<()> {
    if state.commit_seq == 0 {
        return Ok(());
    }
    // Only keys and borrowed references are sorted. Serialization occurs one
    // row at a time inside the storage writer. Full State recovery remains a
    // separate, explicitly unfinished global-memory-governor requirement.
    let mut entries = BTreeMap::new();
    for object in &state.resource.resource_versions {
        insert(
            &mut entries,
            object_key::<ResourceObject>(&object.tenant_id, &object.id),
            object.system_from,
            Entry::Resource(object),
        )?;
        if let Some(end) = object.system_to {
            insert(
                &mut entries,
                closure_key(object),
                end,
                Entry::ResourceClosure(object, end),
            )?;
        }
    }
    for object in &state.knowledge.claim_versions {
        insert(
            &mut entries,
            object_key::<Claim>(&object.tenant_id, &object.id),
            object.system_from,
            Entry::Claim(object),
        )?;
        if let Some(end) = object.system_to {
            insert(
                &mut entries,
                closure_key(object),
                end,
                Entry::ClaimClosure(object, end),
            )?;
        }
    }
    insert(
        &mut entries,
        coverage_key(state.commit_seq),
        state.commit_seq,
        Entry::Coverage(state.commit_seq),
    )?;
    storage
        .augment_history(
            CommitSeq(state.commit_seq),
            entries.into_iter().map(|((_, seq), entry)| {
                entry
                    .mutation()
                    .map(|mutation| HistoryMutation {
                        commit_seq: CommitSeq(seq),
                        mutation,
                    })
                    .map_err(|error| {
                        cognivium_common::StableError::new(
                            "PROJECTION_MIGRATION",
                            error.to_string(),
                        )
                    })
            }),
        )
        .map_err(storage_error)?;
    Ok(())
}

fn insert<'a>(
    entries: &mut BTreeMap<(ResourceId, u64), Entry<'a>>,
    key: ResourceId,
    seq: u64,
    entry: Entry<'a>,
) -> Result<()> {
    if entries.insert((key, seq), entry).is_some() {
        return Err(corrupt_message(
            "duplicate object history during projection migration",
        ));
    }
    Ok(())
}
