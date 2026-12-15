use cognivium_mcp::CapabilityCatalog;

#[test]
fn seven_explicit_catch_up_tools_are_registered() {
    let enabled = [
        "cognivium_retention_catch_up",
        "cognivium_retention_catch_up_status",
        "cognivium_retention_catch_up_advance",
        "cognivium_retention_catch_up_activate",
        "cognivium_retention_catch_up_rollback",
        "cognivium_retention_catch_up_refresh",
        "cognivium_retention_catch_up_cancel",
    ]
    .map(str::to_string)
    .into_iter()
    .collect();
    assert_eq!(CapabilityCatalog::new(&enabled).tools().len(), 7);
}
