use cognivium_client::Endpoint;

#[test]
fn three_fixed_public_reclamation_endpoints_exist() {
    let _ = Endpoint::plan_retention_reclamation();
    let _ = Endpoint::reclaim_retention_generations();
    let _ = Endpoint::discard_failed_retention_generations();
}
