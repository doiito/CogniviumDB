#[path = "inbound_tls_support/daemon.rs"]
mod daemon;
#[path = "inbound_tls_support/private_file.rs"]
mod private_file;

#[path = "inbound_tls_support/tls_certificates.rs"]
mod certificates;
#[path = "inbound_tls_rotation/evidence.rs"]
mod evidence;
#[allow(dead_code)]
#[path = "inbound_tls_support/h2_client.rs"]
mod h2_client;
#[path = "inbound_tls_rotation/state_machine.rs"]
mod state_machine;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_crl_http2_and_joint_rotation() {
    state_machine::run().await;
}
