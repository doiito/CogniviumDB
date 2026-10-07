#[path = "sparse_real_model/admission.rs"]
mod admission;
#[path = "sparse_real_model/assets.rs"]
mod assets;
#[path = "sparse_real_model/cancellation.rs"]
mod cancellation;
#[path = "sparse_real_model/document_reuse.rs"]
mod document_reuse;
#[path = "sparse_real_model/fixture_config.rs"]
mod fixture_config;
#[path = "sparse_real_model/http.rs"]
mod http;
#[path = "sparse_real_model/http_process.rs"]
mod http_process;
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

#[test]
#[ignore = "requires pinned offline model and persistent root; exercises native cancellation"]
fn real_offline_sparse_cancellation_acceptance() {
    let fixture = assets::Fixture::prepare();
    cancellation::verify(&fixture);
}

#[test]
#[ignore = "requires pinned offline model and persistent test root; no downloads"]
fn real_offline_sparse_document_reuse_acceptance() {
    let fixture = assets::Fixture::prepare();
    document_reuse::verify(&fixture);
    lifecycle::verify_reuse(&fixture);
}

#[test]
#[ignore = "requires pinned offline model, persistent storage and native daemon loopback"]
fn real_offline_sparse_daemon_http_acceptance() {
    http::verify();
}
