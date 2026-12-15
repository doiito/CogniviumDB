use super::*;

pub(super) fn assert_schema_revision(db: &Database, expected: u64) {
    assert_eq!(
        db.state.read().unwrap().semantic.schema_catalog_revision(),
        expected
    );
}

pub(super) fn assert_schema_revision_and(db: &Database, expected: u64, condition: bool) {
    assert!(condition);
    assert_schema_revision(db, expected);
}

pub(super) fn assert_context_list_response_owned_and_bounded(db: &Database) {
    let retained = db.resource_governor.retained_memory().clone();
    let before_list = retained.usage().used;
    let contexts = db.contexts("t").unwrap();
    let response_bytes = contexts.memory_bytes();
    assert_eq!(contexts.len(), 1);
    assert!(response_bytes > 0);
    assert_eq!(retained.usage().used, before_list + response_bytes);

    let other_tenant = db.contexts("other").unwrap();
    assert!(other_tenant.is_empty());
    assert_eq!(other_tenant.memory_bytes(), 0);
    assert_eq!(retained.usage().used, before_list + response_bytes);
    drop(other_tenant);
    drop(contexts);
    assert_eq!(retained.usage().used, before_list);

    let usage = retained.usage();
    let pressure = retained
        .reserve(usage.limit - usage.used - response_bytes + 1)
        .unwrap();
    assert!(matches!(
        db.contexts("t"),
        Err(Error::Backpressure { ref code, .. }) if code == "SCHEMA_RESPONSE_MEMORY"
    ));
    assert_eq!(retained.usage().used, usage.limit - response_bytes + 1);
    drop(pressure);
    assert_eq!(retained.usage().used, before_list);
}
