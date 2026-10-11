//! Test-only fixed-shape observation, never a clock, boundary or error substitute.
use crate::{Error, RetentionBuildProgress};
use cognivium_common::Deadline;
use serde::Serialize;
use std::time::Instant;

const MAX_EVENT_BYTES: usize = 2048;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Stage {
    Started,
    Returned,
    Entered,
    Released,
}

pub(super) struct Trace {
    operation: &'static str,
    started: Instant,
    deadline: Deadline,
}

#[derive(Serialize)]
struct Event<'a> {
    operation: &'static str,
    stage: Stage,
    elapsed_micros: u64,
    remaining_micros: u64,
    error_tag: Option<&'static str>,
    error_code: Option<&'a str>,
    progress: Option<RetentionBuildProgress>,
}

impl Trace {
    pub(super) fn new(operation: &'static str, deadline: Deadline) -> Self {
        assert!(matches!(operation, "register" | "fail" | "build"));
        Self {
            operation,
            started: Instant::now(),
            deadline,
        }
    }

    fn event<'a>(
        &self,
        stage: Stage,
        error: Option<&'a Error>,
        progress: Option<RetentionBuildProgress>,
    ) -> Event<'a> {
        let (error_tag, error_code) = error.map_or((None, None), |error| {
            let (tag, code) = classify(error);
            (Some(tag), code)
        });
        Event {
            operation: self.operation,
            stage,
            elapsed_micros: self.started.elapsed().as_micros().min(u64::MAX as u128) as u64,
            remaining_micros: self.deadline.remaining().as_micros().min(u64::MAX as u128) as u64,
            error_tag,
            error_code,
            progress,
        }
    }

    pub(super) fn emit(
        &self,
        stage: Stage,
        error: Option<&Error>,
        progress: Option<RetentionBuildProgress>,
    ) {
        let line = serde_json::to_string(&self.event(stage, error, progress)).unwrap();
        assert!(
            line.len() <= MAX_EVENT_BYTES,
            "fixed diagnostic event exceeded its bound"
        );
        eprintln!("RETENTION_PREPARED_DEADLINE {line}");
    }
}

fn classify(error: &Error) -> (&'static str, Option<&str>) {
    match error {
        Error::Io(_) => ("io", None),
        Error::Serialization(_) => ("serialization", None),
        Error::AlreadyOpen(_) => ("already_open", None),
        Error::IncompatibleFormat(_) => ("incompatible_format", None),
        Error::Corruption { .. } => ("corruption", None),
        Error::InvalidInput(_) => ("invalid_input", None),
        Error::NotFound => ("not_found", None),
        Error::Conflict(_) => ("conflict", None),
        Error::CodedConflict { code, .. } => ("coded_conflict", safe_code(code)),
        Error::Backpressure { code, .. } => ("backpressure", safe_code(code)),
        Error::RecoveryRequired { code, .. } => ("recovery_required", safe_code(code)),
        Error::Unauthorized => ("unauthorized", None),
        Error::Forbidden => ("forbidden", None),
        Error::DeadlineExceeded => ("deadline_exceeded", Some("DEADLINE_EXCEEDED")),
    }
}

fn safe_code(code: &str) -> Option<&str> {
    (!code.is_empty()
        && code.len() <= 128
        && code
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'))
    .then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_shape_preserves_typed_code_without_private_message_or_path() {
        let trace = Trace::new("build", Deadline::unbounded());
        let error = Error::Backpressure {
            code: "IO_OPERATION_DEADLINE".into(),
            message: "private-message /private/root credential-value".into(),
        };
        let value = serde_json::to_value(trace.event(Stage::Returned, Some(&error), None)).unwrap();
        let mut keys: Vec<_> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "elapsed_micros",
                "error_code",
                "error_tag",
                "operation",
                "progress",
                "remaining_micros",
                "stage"
            ]
        );
        assert_eq!(value["error_tag"], "backpressure");
        assert_eq!(value["error_code"], "IO_OPERATION_DEADLINE");
        assert_eq!(value["stage"], "returned");
        let encoded = value.to_string();
        for private in ["private-message", "/private/root", "credential-value"] {
            assert!(!encoded.contains(private));
        }
        assert_eq!(trace.deadline, Deadline::unbounded());
    }

    #[test]
    fn arbitrary_and_oversized_codes_are_not_emitted_or_reclassified() {
        for code in [
            "".into(),
            "private/raw-secret".into(),
            "TOKEN\nSECRET".into(),
            "A".repeat(129),
        ] {
            let error = Error::RecoveryRequired {
                code,
                message: "hidden".into(),
            };
            assert_eq!(classify(&error), ("recovery_required", None));
        }
        assert_eq!(
            classify(&Error::DeadlineExceeded),
            ("deadline_exceeded", Some("DEADLINE_EXCEEDED"))
        );
        assert_eq!(
            classify(&Error::Corruption {
                offset: u64::MAX,
                reason: "private-root".into()
            }),
            ("corruption", None)
        );
    }

    #[test]
    fn complete_maximum_progress_and_error_fit_fixed_event_bound() {
        use cognivium_resource_governor::DeviceIoOperationReceipt;
        let trace = Trace::new("register", Deadline::unbounded());
        let error = Error::CodedConflict {
            code: "A".repeat(128),
            message: "hidden".into(),
        };
        let progress = RetentionBuildProgress {
            recovered_publication_bytes: u64::MAX,
            remaining_candidates: Some(u64::MAX),
            remaining_logical_io_bytes: Some(u64::MAX),
            physical_observation: Some(Default::default()),
            io: Some(DeviceIoOperationReceipt {
                admitted_data_bytes: u64::MAX,
                data_operations: u64::MAX,
                completed_data_bytes: u64::MAX,
                completed_read_bytes: u64::MAX,
                completed_write_bytes: u64::MAX,
                completed_unclassified_bytes: u64::MAX,
                metadata_operations: u64::MAX,
                bootstrap_metadata_operations: u64::MAX,
                failed_operations: u64::MAX,
                cancelled_operations: u64::MAX,
            }),
        };
        for stage in [
            Stage::Started,
            Stage::Returned,
            Stage::Entered,
            Stage::Released,
        ] {
            let wire =
                serde_json::to_vec(&trace.event(stage, Some(&error), Some(progress))).unwrap();
            assert!(wire.len() <= MAX_EVENT_BYTES);
            let value: serde_json::Value = serde_json::from_slice(&wire).unwrap();
            assert_eq!(value["remaining_micros"], u64::MAX);
            assert_eq!(value["progress"]["io"]["admitted_data_bytes"], u64::MAX);
        }
    }
}
