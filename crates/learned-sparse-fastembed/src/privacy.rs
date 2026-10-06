use std::ffi::OsStr;

use cognivium_common::{Result, StableError};

/// Must be set before process startup; the adapter never mutates the host environment.
pub const NATIVE_TELEMETRY_OPT_OUT: &str = "ORT_DISABLE_TELEMETRY";

/// Fail before dynamic loading, including native process-global constructors.
pub fn require_native_privacy() -> Result<()> {
    validate_opt_out(std::env::var_os(NATIVE_TELEMETRY_OPT_OUT).as_deref())
}

fn validate_opt_out(value: Option<&OsStr>) -> Result<()> {
    if value == Some(OsStr::new("1")) {
        Ok(())
    } else {
        Err(StableError::new(
            "SPARSE_NATIVE_PRIVACY",
            "offline native inference requires ORT_DISABLE_TELEMETRY=1 before process startup",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_canonical_process_opt_out_is_accepted() {
        assert!(validate_opt_out(Some(OsStr::new("1"))).is_ok());
        for value in [
            None,
            Some(""),
            Some("0"),
            Some("true"),
            Some("TRUE"),
            Some("yes"),
            Some(" 1"),
            Some("1\n"),
            Some("secret-value"),
        ] {
            let error = validate_opt_out(value.map(OsStr::new)).unwrap_err();
            assert_eq!(error.code, "SPARSE_NATIVE_PRIVACY");
            assert_eq!(
                error.message,
                "offline native inference requires ORT_DISABLE_TELEMETRY=1 before process startup"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_opt_out_is_rejected_without_exposing_its_value() {
        use std::os::unix::ffi::OsStrExt;
        let error = validate_opt_out(Some(OsStr::from_bytes(b"\xffprivate"))).unwrap_err();
        assert_eq!(error.code, "SPARSE_NATIVE_PRIVACY");
        assert!(!error.message.contains("private"));
    }
}
