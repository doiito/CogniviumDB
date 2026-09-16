use std::io;

use crate::StableError;

#[cfg(target_os = "linux")]
const LINUX_ENOSPC: i32 = 28;
#[cfg(target_os = "linux")]
const LINUX_EDQUOT: i32 = 122;

/// Preserves stable component errors and classifies transient operating-system
/// I/O failures without flattening permission or corruption failures.
pub fn stable_io_error(default_code: &str, error: io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    #[cfg(target_os = "linux")]
    if matches!(error.raw_os_error(), Some(LINUX_ENOSPC | LINUX_EDQUOT)) {
        return StableError {
            code: "DEVICE_CAPACITY_IO".into(),
            message: error.to_string(),
            retryable: true,
        };
    }
    let retryable = matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::WriteZero
    );
    StableError {
        code: default_code.into(),
        message: error.to_string(),
        retryable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_stable_sources_and_classifies_only_transient_errors() {
        let stable = StableError {
            code: "IO_ADMISSION_TIMEOUT".into(),
            message: "queued too long".into(),
            retryable: true,
        };
        assert_eq!(
            stable_io_error(
                "DEFAULT_IO",
                io::Error::new(io::ErrorKind::TimedOut, stable.clone())
            ),
            stable
        );

        #[cfg(target_os = "linux")]
        for errno in [LINUX_ENOSPC, LINUX_EDQUOT] {
            let mapped = stable_io_error("DEFAULT_IO", io::Error::from_raw_os_error(errno));
            assert_eq!(mapped.code, "DEVICE_CAPACITY_IO");
            assert!(mapped.retryable);
        }

        for kind in [
            io::ErrorKind::WouldBlock,
            io::ErrorKind::TimedOut,
            io::ErrorKind::WriteZero,
        ] {
            let mapped = stable_io_error("DEFAULT_IO", io::Error::new(kind, "transient"));
            assert_eq!(mapped.code, "DEFAULT_IO");
            assert!(mapped.retryable);
        }
        let permanent = stable_io_error(
            "DEFAULT_IO",
            io::Error::new(io::ErrorKind::PermissionDenied, "denied"),
        );
        assert_eq!(permanent.code, "DEFAULT_IO");
        assert!(!permanent.retryable);
    }
}
