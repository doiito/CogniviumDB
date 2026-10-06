#![cfg(target_os = "linux")]

use std::process::Command;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_learned_sparse_fastembed::initialize_onnx_runtime;

const CHILD: &str = "COGNIVIUM_NATIVE_PRIVACY_CHILD";
const OPT_OUT: &str = "ORT_DISABLE_TELEMETRY";

#[test]
fn native_privacy_precedes_runtime_loading() {
    if std::env::var_os(CHILD).is_some() {
        let path = std::env::current_dir().unwrap().join(format!(
            ".cognivium-nonexistent-native-privacy-{}.so",
            std::process::id()
        ));
        assert!(!path.exists());
        let mut budget = ResourceBudget::new(17, 32_768, Deadline::after(Duration::from_secs(30)));
        let error =
            initialize_onnx_runtime(&path, &Digest::blake3(b"privacy-test"), 32_768, &mut budget)
                .unwrap_err();
        if std::env::var_os(OPT_OUT).as_deref() == Some(std::ffi::OsStr::new("1")) {
            assert_eq!(error.code, "SPARSE_RUNTIME_IO");
        } else {
            assert_eq!(error.code, "SPARSE_NATIVE_PRIVACY");
            assert!(error.message.contains("ORT_DISABLE_TELEMETRY=1"));
        }
        assert_eq!(budget.remaining_candidates(), 17);
        assert_eq!(budget.remaining_io_bytes(), 32_768);
        assert!(!path.exists());
        return;
    }
    // Never mutate the multithreaded test harness's process environment.
    // A nonexistent library also ensures that the old failing implementation cannot emit telemetry.
    for value in [None, Some("0"), Some("true"), Some("1")] {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "native_privacy_precedes_runtime_loading",
                "--nocapture",
            ])
            .env(CHILD, "1");
        if let Some(value) = value {
            command.env(OPT_OUT, value);
        } else {
            command.env_remove(OPT_OUT);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "privacy child {value:?} failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
