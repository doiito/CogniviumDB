use super::*;

pub(super) fn create(path: &Path, case: &str) -> io::Result<()> {
    let db = Database::open(config(path, case, "immediate")?).map_err(error)?;
    let groups = case_groups(case)?;
    if groups == 0 {
        db.upsert_resource("tenant", "non-retained", &resource("non-retained", false))
            .map_err(error)?;
    }
    for ordinal in 0..groups {
        let id = format!("artifact-{ordinal:04}");
        let artifact = db
            .upsert_resource("tenant", &format!("create-{id}"), &resource(&id, true))
            .map_err(error)?;
        let chunk = ResourceWriteRequest {
            id: Some(format!("chunk-{ordinal:04}")),
            payload: ResourcePayload::Chunk {
                artifact_id: artifact.id.clone(),
                locator: "line:1".into(),
                text: format!("deterministic linked record {ordinal}"),
                content_digest: Some(format!("sha256:chunk-{ordinal:016}")),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        };
        db.upsert_resource("tenant", &format!("chunk-{ordinal:04}"), &chunk)
            .map_err(error)?;
        let mut observation = crate::engine::tests::input();
        observation.subject = format!("entity:subject-{ordinal:04}");
        observation.evidence.artifact_id = Some(artifact.id);
        observation.evidence.artifact_uri = format!("urn:{id}");
        observation.evidence.content_hash = format!("sha256:{id}00000000");
        db.ingest("tenant", &format!("ingest-{ordinal:04}"), observation)
            .map_err(error)?;
    }
    let register: RetentionRegisterRequest = serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
    )?;
    drop(
        db.register_retention_generation(
            "system",
            "registered",
            &register,
            &scope(),
            Deadline::unbounded(),
        )
        .map_err(error)?,
    );
    db.checkpoint().map_err(error)?;
    db.verify().map_err(error)?;
    drop(db);
    Ok(())
}

/// Controlled test trees only. Settle copy writes outside the measured build.
pub(super) fn durable_copy(source: &Path, destination: &Path) -> io::Result<()> {
    fs::create_dir(destination)?;
    cognivium_testkit::process::copy_tree(source, destination)?;
    sync_tree(destination)
}

fn sync_tree(path: &Path) -> io::Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_tree(&entry.path())?;
        } else {
            fs::File::open(entry.path())?.sync_all()?;
        }
    }
    fs::File::open(path)?.sync_all()
}
