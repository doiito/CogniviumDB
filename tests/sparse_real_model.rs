#[path = "sparse_real_model/admission.rs"]
mod admission;
#[path = "sparse_real_model/assets.rs"]
mod assets;
#[path = "sparse_real_model/inference.rs"]
mod inference;
#[path = "sparse_real_model/lifecycle.rs"]
mod lifecycle;

#[test]
#[ignore = "requires explicitly provisioned pinned offline model and persistent test root"]
fn real_offline_sparse_model_acceptance() {
    let fixture = assets::Fixture::prepare();
    inference::verify(&fixture);
    lifecycle::verify(&fixture);
}
