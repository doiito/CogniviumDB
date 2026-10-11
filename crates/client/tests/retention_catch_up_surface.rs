use cognivium_client::{Endpoint, RetentionCatchUpSessionId};

#[test]
fn seven_public_fixed_endpoints_and_redacted_wire_locator_exist() {
    let endpoints = [
        Endpoint::catch_up_retention_generation(),
        Endpoint::retention_catch_up_status(),
        Endpoint::advance_retention_catch_up_session(),
        Endpoint::activate_retention_catch_up_session(),
        Endpoint::rollback_retention_catch_up_session(),
        Endpoint::refresh_retention_catch_up_session(),
        Endpoint::cancel_retention_catch_up_session(),
    ];
    assert_eq!(endpoints.len(), 7);
    let id: RetentionCatchUpSessionId =
        serde_json::from_str(&format!("\"{}\"", "a".repeat(32))).unwrap();
    assert!(!format!("{id:?}").contains(&"a".repeat(32)));
}
