use cognivium_mcp::CapabilityCatalog;

#[test]
fn three_explicit_reclamation_tools_are_registered() {
    let enabled = [
        "cognivium_retention_reclamation_plan",
        "cognivium_retention_reclaim",
        "cognivium_retention_discard_failed",
    ]
    .map(str::to_string)
    .into_iter()
    .collect();
    assert_eq!(CapabilityCatalog::new(&enabled).tools().len(), 3);
}
