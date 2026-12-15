use super::*;
use crate::SnapshotBatchVisitor;
use cognivium_common::{Deadline, StableError};
use cognivium_types::CommitSeq;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct Reader {
    payload_bytes: usize,
    calls: AtomicUsize,
    materialized: AtomicUsize,
    last_limit: AtomicUsize,
    last_deadline: Mutex<Option<Deadline>>,
    missing: bool,
    late: bool,
    ignore_limit: bool,
}

impl Reader {
    fn new(payload_bytes: usize) -> Self {
        Self {
            payload_bytes,
            calls: AtomicUsize::new(0),
            materialized: AtomicUsize::new(0),
            last_limit: AtomicUsize::new(0),
            last_deadline: Mutex::new(None),
            missing: false,
            late: false,
            ignore_limit: false,
        }
    }
}

impl SnapshotReader for Reader {
    fn get_row(&self, _id: &ResourceId) -> Result<Option<SnapshotRow>> {
        panic!("budgeted point must not call ordinary point")
    }

    fn get_row_with_payload_limit(
        &self,
        id: &ResourceId,
        maximum_payload_bytes: usize,
        options: PointBatchOptions,
    ) -> Result<Option<SnapshotRow>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.last_limit
            .store(maximum_payload_bytes, Ordering::SeqCst);
        *self.last_deadline.lock().unwrap() = options.deadline;
        if let Some(observer) = options.observer {
            observer.record_resident(self.payload_bytes);
        }
        if self.late {
            let deadline = options.deadline.unwrap();
            while deadline.check().is_ok() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        if self.missing {
            return Ok(None);
        }
        if self.payload_bytes > maximum_payload_bytes && !self.ignore_limit {
            return Err(StableError::new("STORAGE_LIMIT", "payload exceeds limit"));
        }
        self.materialized
            .fetch_add(self.payload_bytes, Ordering::SeqCst);
        Ok(Some(SnapshotRow {
            resource_id: id.clone(),
            commit_seq: CommitSeq(1),
            type_url: "point-budget-test".into(),
            schema_version: 1,
            payload: vec![0; self.payload_bytes],
        }))
    }

    fn scan_type_batches(
        &self,
        _type_url: &str,
        _batch_rows: usize,
        _visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> Result<()> {
        panic!("point must not scan")
    }
}

fn key() -> ResourceId {
    ResourceId::parse("point-budget-test").unwrap()
}

#[test]
fn options_preserve_backend_defaults_and_forward_the_original_observer() {
    let reader = Reader::new(8);
    let observer = cognivium_common::read_observer::ReadOperationObserver::new();
    let mut budget = ResourceBudget::new(1, 8, Deadline::unbounded());
    read_point_with_budget_options(
        &reader,
        &key(),
        8,
        PointBatchOptions {
            deadline: None,
            observer: Some(observer.clone()),
        },
        &mut budget,
    )
    .unwrap();
    assert_eq!(*reader.last_deadline.lock().unwrap(), None);
    assert_eq!(observer.receipt().resident_calls, 1);
    assert_eq!(observer.receipt().resident_bytes, 8);
    assert_eq!(
        (budget.remaining_candidates(), budget.remaining_io_bytes()),
        (0, 0)
    );
}

#[test]
fn options_without_endpoint_still_apply_a_finite_original_work_clock() {
    let reader = Reader::new(8);
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut budget = ResourceBudget::new(1, 8, deadline);
    read_point_with_budget_options(
        &reader,
        &key(),
        8,
        PointBatchOptions::default(),
        &mut budget,
    )
    .unwrap();
    assert_eq!(*reader.last_deadline.lock().unwrap(), Some(deadline));
}

#[test]
fn options_cannot_extend_an_original_work_endpoint() {
    let reader = Reader::new(8);
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut budget = ResourceBudget::new(1, 8, deadline);
    read_point_with_budget_options(
        &reader,
        &key(),
        8,
        PointBatchOptions {
            deadline: Some(Deadline::unbounded()),
            observer: None,
        },
        &mut budget,
    )
    .unwrap();
    assert_eq!(*reader.last_deadline.lock().unwrap(), Some(deadline));
}

#[test]
fn zero_io_refuses_before_provider_or_payload_materialization() {
    let reader = Reader::new(8);
    let mut budget = ResourceBudget::new(1, 0, Deadline::unbounded());
    assert_eq!(
        read_point_with_budget(&reader, &key(), 64, &mut budget)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(reader.calls.load(Ordering::SeqCst), 0);
    assert_eq!(reader.materialized.load(Ordering::SeqCst), 0);
}

#[test]
fn remaining_io_is_a_pre_materialization_payload_ceiling() {
    let reader = Reader::new(8);
    let mut budget = ResourceBudget::new(1, 7, Deadline::unbounded());
    assert_eq!(
        read_point_with_budget(&reader, &key(), 64, &mut budget)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(reader.materialized.load(Ordering::SeqCst), 0);
    assert_eq!(reader.calls.load(Ordering::SeqCst), 1);
    assert_eq!(reader.last_limit.load(Ordering::SeqCst), 7);
    assert_eq!(budget.remaining_io_bytes(), 7);
}

#[test]
fn exact_budget_preserves_original_deadline_and_charges_actual_payload_once() {
    let reader = Reader::new(8);
    let deadline = Deadline::after(Duration::from_secs(5));
    let mut budget = ResourceBudget::new(1, 8, deadline);
    let row = read_point_with_budget(&reader, &key(), 64, &mut budget)
        .unwrap()
        .unwrap();
    assert_eq!(row.payload.len(), 8);
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(budget.remaining_io_bytes(), 0);
    let observed = reader.last_deadline.lock().unwrap().unwrap();
    assert!(observed.expires_within(deadline, Duration::ZERO));
    assert!(deadline.expires_within(observed, Duration::ZERO));
}

#[test]
fn user_payload_limit_keeps_storage_error_and_no_materialization() {
    let reader = Reader::new(8);
    let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
    assert_eq!(
        read_point_with_budget(&reader, &key(), 7, &mut budget)
            .unwrap_err()
            .code,
        "STORAGE_LIMIT"
    );
    assert_eq!(reader.last_limit.load(Ordering::SeqCst), 7);
    assert_eq!(reader.materialized.load(Ordering::SeqCst), 0);
    assert_eq!(budget.remaining_io_bytes(), 64);
}

#[test]
fn missing_point_consumes_candidate_but_no_payload_bytes() {
    let reader = Reader {
        missing: true,
        ..Reader::new(8)
    };
    let mut budget = ResourceBudget::new(1, 1, Deadline::unbounded());
    assert!(
        read_point_with_budget(&reader, &key(), 64, &mut budget)
            .unwrap()
            .is_none()
    );
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(budget.remaining_io_bytes(), 1);
    assert_eq!(reader.materialized.load(Ordering::SeqCst), 0);
}

#[test]
fn late_missing_point_is_not_success_after_original_deadline() {
    let reader = Reader {
        missing: true,
        late: true,
        ..Reader::new(8)
    };
    let mut budget = ResourceBudget::new(1, 1, Deadline::after(Duration::from_millis(50)));
    assert_eq!(
        read_point_with_budget(&reader, &key(), 64, &mut budget)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
}

#[test]
fn provider_cannot_return_more_than_its_declared_payload_ceiling() {
    let reader = Reader {
        ignore_limit: true,
        ..Reader::new(8)
    };
    let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
    assert_eq!(
        read_point_with_budget(&reader, &key(), 7, &mut budget)
            .unwrap_err()
            .code,
        "POINT_BUDGET_CONTRACT"
    );
}

#[test]
fn points_share_one_cumulative_budget_without_renewal() {
    let reader = Reader::new(4);
    let mut budget = ResourceBudget::new(3, 8, Deadline::unbounded());
    for remaining in [4, 0] {
        assert!(
            read_point_with_budget(&reader, &key(), 64, &mut budget)
                .unwrap()
                .is_some()
        );
        assert_eq!(budget.remaining_io_bytes(), remaining);
    }
    assert_eq!(
        read_point_with_budget(&reader, &key(), 64, &mut budget)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(reader.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn exhausted_candidates_or_deadline_never_enter_provider() {
    let reader = Reader::new(8);
    for (candidates, deadline, expected) in [
        (0, Deadline::unbounded(), "BUDGET_EXCEEDED"),
        (1, Deadline::after(Duration::ZERO), "DEADLINE_EXCEEDED"),
    ] {
        let mut budget = ResourceBudget::new(candidates, 64, deadline);
        assert_eq!(
            read_point_with_budget(&reader, &key(), 64, &mut budget)
                .unwrap_err()
                .code,
            expected
        );
    }
    assert_eq!(reader.calls.load(Ordering::SeqCst), 0);
    assert_eq!(reader.materialized.load(Ordering::SeqCst), 0);
}

#[test]
fn legacy_provider_is_unsupported_without_an_ordinary_point_fallback() {
    struct Legacy;
    impl SnapshotReader for Legacy {
        fn get_row(&self, _id: &ResourceId) -> Result<Option<SnapshotRow>> {
            panic!("unsupported provider must not perform an ordinary point")
        }
        fn scan_type_batches(
            &self,
            _type_url: &str,
            _batch_rows: usize,
            _visitor: &mut SnapshotBatchVisitor<'_>,
        ) -> Result<()> {
            panic!("point must not scan")
        }
    }
    let mut budget = ResourceBudget::new(1, 64, Deadline::unbounded());
    assert_eq!(
        read_point_with_budget(&Legacy, &key(), 64, &mut budget)
            .unwrap_err()
            .code,
        "UNSUPPORTED_STORAGE_OPERATION"
    );
}

#[test]
fn operation_endpoint_tightens_provider_without_renewing_original_work_clock() {
    for operation_is_earlier in [false, true] {
        let reader = Reader::new(8);
        let early = Deadline::after(Duration::from_secs(5));
        let late = Deadline::after(Duration::from_secs(30));
        let (operation, original) = if operation_is_earlier {
            (early, late)
        } else {
            (late, early)
        };
        let mut budget = ResourceBudget::new(1, 8, original);
        read_point_with_budget_at(&reader, &key(), 64, operation, &mut budget).unwrap();
        assert_eq!(*reader.last_deadline.lock().unwrap(), Some(early));
        assert_eq!(budget.deadline(), original);
        assert_eq!(budget.remaining_candidates(), 0);
        assert_eq!(budget.remaining_io_bytes(), 0);
    }
}

#[test]
fn expired_operation_refuses_before_provider_and_late_missing_result_is_rejected() {
    let reader = Reader::new(8);
    let mut budget = ResourceBudget::new(1, 8, Deadline::unbounded());
    assert_eq!(
        read_point_with_budget_at(
            &reader,
            &key(),
            64,
            Deadline::after(Duration::ZERO),
            &mut budget,
        )
        .unwrap_err()
        .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(reader.calls.load(Ordering::SeqCst), 0);
    assert_eq!(budget.remaining_candidates(), 1);
    let late = Reader {
        missing: true,
        late: true,
        ..Reader::new(8)
    };
    let operation = Deadline::after(Duration::from_millis(50));
    assert_eq!(
        read_point_with_budget_at(&late, &key(), 64, operation, &mut budget)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(*late.last_deadline.lock().unwrap(), Some(operation));
    assert_eq!(budget.deadline(), Deadline::unbounded());
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(budget.remaining_io_bytes(), 8);
}
