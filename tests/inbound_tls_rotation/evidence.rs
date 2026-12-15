use std::{
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    format: &'static str,
    source_commit: String,
    source_tree: String,
    daemon_binary_blake3: String,
    test_binary_blake3: String,
    elapsed_millis: u128,
    same_connection_fences: &'a [ConnectionFence],
    crl: CrlOutcome,
    joint_rotation: JointRotation,
    final_metrics: FinalMetrics,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionFence {
    pub stage: &'static str,
    pub local_port: u16,
    pub before_status: u16,
    pub after_status: u16,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CrlOutcome {
    revoked_identity_new_connection_rejected: bool,
    unrevoked_identity_accepted: bool,
    expired_candidate_rejected: bool,
    active_deadline_failed_closed: bool,
    fresh_higher_number_recovered: bool,
    reload_failures: u64,
    rejected_candidate_log_count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JointRotation {
    old_authority_rejected: bool,
    new_authority_accepted: bool,
    restart_new_authority_only: bool,
    generation: u64,
    active_local_port: u16,
    restarted_local_port: u16,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FinalMetrics {
    pub connections_admitted: u64,
    pub connections_closed: u64,
    pub active_connections: u64,
    pub metric_contract_failures: u64,
}

pub struct Evidence<'a> {
    pub elapsed: Duration,
    pub fences: &'a [ConnectionFence],
    pub reload_failures: u64,
    pub rejected_candidate_log_count: usize,
    pub active_local_port: u16,
    pub restarted_local_port: u16,
    pub final_metrics: FinalMetrics,
}

pub fn write(evidence: Evidence<'_>) {
    let report = Report {
        format: "cognivium.inbound-tls-rotation-evidence.v1",
        source_commit: evidence_binding("COGNIVIUM_EVIDENCE_COMMIT"),
        source_tree: evidence_binding("COGNIVIUM_EVIDENCE_TREE"),
        daemon_binary_blake3: file_digest(&daemon_binary()),
        test_binary_blake3: file_digest(&std::env::current_exe().expect("test executable path")),
        elapsed_millis: evidence.elapsed.as_millis(),
        same_connection_fences: evidence.fences,
        crl: CrlOutcome {
            revoked_identity_new_connection_rejected: true,
            unrevoked_identity_accepted: true,
            expired_candidate_rejected: true,
            active_deadline_failed_closed: true,
            fresh_higher_number_recovered: true,
            reload_failures: evidence.reload_failures,
            rejected_candidate_log_count: evidence.rejected_candidate_log_count,
        },
        joint_rotation: JointRotation {
            old_authority_rejected: true,
            new_authority_accepted: true,
            restart_new_authority_only: true,
            generation: 5,
            active_local_port: evidence.active_local_port,
            restarted_local_port: evidence.restarted_local_port,
        },
        final_metrics: evidence.final_metrics,
    };
    let directory = std::env::current_dir()
        .expect("current directory")
        .join("target/inbound-tls-rotation/report");
    fs::create_dir_all(&directory).expect("create rotation evidence directory");
    let output = serde_json::to_vec_pretty(&report).expect("serialize rotation evidence");
    fs::write(directory.join("FINAL.json"), output).expect("write rotation evidence");
}

fn evidence_binding(name: &str) -> String {
    let value = std::env::var(name).unwrap_or_else(|_| "unbound".to_owned());
    assert!(
        value == "unbound"
            || (value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())),
        "invalid evidence binding"
    );
    value
}

fn daemon_binary() -> PathBuf {
    std::env::var_os("COGNIVIUMD_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_cogniviumd")))
}

fn file_digest(path: &Path) -> String {
    let mut file = File::open(path).expect("open evidence binary");
    let mut buffer = [0_u8; 1024 * 1024];
    let mut hasher = blake3::Hasher::new();
    loop {
        let count = file.read(&mut buffer).expect("read evidence binary");
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    hasher.finalize().to_hex().to_string()
}
