use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_retention_api::RetentionTable;

use super::capture::capture_authority_retention_source;
use crate::engine::authority::{
    AuthorityClaimVisitor, AuthorityEvidenceVisitor, AuthorityProjectionSourceDigest,
    AuthorityReadSnapshot, AuthorityRepository, AuthorityResourceVisitor,
};
use crate::model::{Claim, Evidence, Observation, ResourceObject, ResourcePayload};

#[derive(Default)]
struct Counts {
    captures: AtomicUsize,
    resources: AtomicUsize,
    evidence: AtomicUsize,
    claims: AtomicUsize,
    drops: AtomicUsize,
}

struct Repository(Arc<Counts>);
struct Snapshot(Arc<Counts>);

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::Relaxed);
    }
}

impl AuthorityRepository for Repository {
    fn capture_authority(
        &self,
        durable: u64,
        requested: u64,
    ) -> crate::Result<Box<dyn AuthorityReadSnapshot>> {
        assert_eq!((durable, requested), (3, 3));
        self.0.captures.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(Snapshot(self.0.clone())))
    }
}

fn resource(chunk: bool) -> ResourceObject {
    ResourceObject {
        tenant_id: "tenant".into(),
        id: if chunk {
            "chunk".into()
        } else {
            "artifact".into()
        },
        payload: if chunk {
            ResourcePayload::Chunk {
                artifact_id: "artifact".into(),
                locator: "line:1".into(),
                text: "text".into(),
                content_digest: None,
            }
        } else {
            ResourcePayload::Artifact {
                uri: "urn:artifact".into(),
                content_digest: "sha256:artifact0000".into(),
                mime_type: "text/plain".into(),
                license: None,
                retention_class: Some("standard".into()),
                retention_until: Some(5_000),
                legal_hold: false,
            }
        },
        attributes: BTreeMap::new(),
        version: 1,
        system_from: 1,
        system_to: None,
        deleted: false,
    }
}

impl AuthorityReadSnapshot for Snapshot {
    fn projection_source(&self) -> crate::Result<AuthorityProjectionSourceDigest> {
        Ok(AuthorityProjectionSourceDigest::resume(3, [7; 32]))
    }
    fn visit_current_resources(
        &self,
        deadline: Deadline,
        visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> crate::Result<()> {
        self.0.resources.fetch_add(1, Ordering::Relaxed);
        for chunk in [false, true] {
            deadline
                .check()
                .map_err(|_| crate::Error::DeadlineExceeded)?;
            if !visitor(&resource(chunk))? {
                break;
            }
        }
        Ok(())
    }
    fn visit_current_claims(
        &self,
        _: Deadline,
        _: &mut AuthorityClaimVisitor<'_>,
    ) -> crate::Result<()> {
        self.0.claims.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn visit_current_resources_with_budget(
        &self,
        options: &cognivium_storage_api::TypeScanOptions,
        visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> crate::Result<()> {
        options
            .work
            .with_budget(|budget| budget.consume_candidates(3))
            .map_err(budget_error)?;
        self.visit_current_resources(options.deadline, visitor)
    }

    fn visit_current_evidence_with_budget(
        &self,
        options: &cognivium_storage_api::TypeScanOptions,
        _: &mut AuthorityEvidenceVisitor<'_>,
    ) -> crate::Result<()> {
        options
            .work
            .with_budget(|budget| budget.consume_candidates(1))
            .map_err(budget_error)?;
        self.0.evidence.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn visit_current_claims_with_budget(
        &self,
        options: &cognivium_storage_api::TypeScanOptions,
        visitor: &mut AuthorityClaimVisitor<'_>,
    ) -> crate::Result<()> {
        options
            .work
            .with_budget(|budget| budget.consume_candidates(1))
            .map_err(budget_error)?;
        self.visit_current_claims(options.deadline, visitor)
    }
    fn observation(&self, _: &str, _: &str) -> crate::Result<Observation> {
        panic!("unexpected point read")
    }
    fn evidence(&self, _: &str, _: &str) -> crate::Result<Evidence> {
        panic!("unexpected point read")
    }
    fn evidences(
        &self,
        _: &str,
        _: &[String],
        _: Deadline,
    ) -> crate::Result<Vec<Option<Evidence>>> {
        panic!("unexpected point read")
    }
    fn claim(&self, _: &str, _: &str) -> crate::Result<Claim> {
        panic!("unexpected point read")
    }
    fn resource(&self, _: &str, _: &str) -> crate::Result<ResourceObject> {
        panic!("unexpected point read")
    }
    fn resource_version(&self, _: &str, _: &str) -> crate::Result<ResourceObject> {
        panic!("unexpected point read")
    }
    fn resources(
        &self,
        _: &str,
        _: usize,
        _: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> crate::Result<Vec<ResourceObject>> {
        panic!("unexpected collecting read")
    }
    fn claims(&self, _: &str, _: i64, _: usize) -> crate::Result<Vec<Claim>> {
        panic!("unexpected collecting read")
    }
}

#[test]
fn retention_fixed_source_fuses_resource_visits_and_matches_separate_table_oracle() {
    let counts = Arc::new(Counts::default());
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let source = capture_authority_retention_source(
        &Repository(counts.clone()),
        3,
        &memory,
        Deadline::unbounded(),
        super::capture::test_source_work(&memory, Deadline::unbounded()),
    )
    .unwrap();
    let mut fused = Vec::new();
    source
        .scan_all(Deadline::unbounded(), &mut |record| {
            fused.push(record);
            Ok(true)
        })
        .unwrap();
    assert_eq!(counts.resources.load(Ordering::Relaxed), 1);
    assert_eq!(counts.evidence.load(Ordering::Relaxed), 1);
    assert_eq!(counts.claims.load(Ordering::Relaxed), 1);
    let mut separate = Vec::new();
    for table in [
        RetentionTable::Schedule,
        RetentionTable::Chunk,
        RetentionTable::Evidence,
        RetentionTable::Claim,
    ] {
        source
            .scan_table(table, Deadline::unbounded(), &mut |record| {
                separate.push(record);
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(counts.resources.load(Ordering::Relaxed), 3);
    assert_eq!(fused, separate);
    let before = counts.resources.load(Ordering::Relaxed);
    let profiled = cognivium_retention_paged::build::profile_retention_generation_source(
        source.clone(),
        &memory,
        Deadline::unbounded(),
    )
    .unwrap();
    assert_eq!(counts.resources.load(Ordering::Relaxed) - before, 1);
    assert_eq!(profiled.tables.schedule.shape().records, 1);
    assert_eq!(profiled.tables.chunk.shape().records, 1);
    drop(source);
    assert_eq!(counts.drops.load(Ordering::Relaxed), 0);
    let last = profiled.tables.schedule.records().clone();
    drop(profiled);
    assert!(memory.usage().used > 0);
    assert_eq!(counts.drops.load(Ordering::Relaxed), 0);
    drop(last);
    assert_eq!(counts.drops.load(Ordering::Relaxed), 1);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn retention_fixed_source_stop_and_error_do_not_visit_later_domains() {
    for fail in [false, true] {
        let counts = Arc::new(Counts::default());
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let source = capture_authority_retention_source(
            &Repository(counts.clone()),
            3,
            &memory,
            Deadline::unbounded(),
            super::capture::test_source_work(&memory, Deadline::unbounded()),
        )
        .unwrap();
        let mut seen = 0;
        let result = source.scan_all(Deadline::unbounded(), &mut |_| {
            seen += 1;
            if fail {
                Err(StableError::new("TEST_SINK", "original"))
            } else {
                Ok(false)
            }
        });
        if fail {
            assert_eq!(result.unwrap_err().code, "TEST_SINK");
        } else {
            result.unwrap();
        }
        assert_eq!(seen, 1);
        assert_eq!(counts.resources.load(Ordering::Relaxed), 1);
        assert_eq!(counts.evidence.load(Ordering::Relaxed), 0);
        assert_eq!(counts.claims.load(Ordering::Relaxed), 0);
        assert!(
            source
                .scan_all(Deadline::after(Duration::ZERO), &mut |_| panic!(
                    "expired scan"
                ))
                .is_err()
        );
        assert_eq!(counts.resources.load(Ordering::Relaxed), 1);
        drop(source);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn retention_fixed_source_preflight_rejects_before_capture() {
    for case in 0..3 {
        let counts = Arc::new(Counts::default());
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let work = super::capture::test_source_work(&memory, Deadline::unbounded());
        let occupied = (case == 0).then(|| {
            memory
                .reserve(memory.usage().limit - memory.usage().used - 1)
                .unwrap()
        });
        let deadline = if case == 1 {
            Deadline::after(Duration::ZERO)
        } else {
            Deadline::unbounded()
        };
        assert!(
            capture_authority_retention_source(
                &Repository(counts.clone()),
                if case == 2 { 0 } else { 3 },
                &memory,
                deadline,
                work,
            )
            .is_err()
        );
        assert_eq!(counts.captures.load(Ordering::Relaxed), 0);
        assert_eq!(counts.drops.load(Ordering::Relaxed), 0);
        drop(occupied);
        assert_eq!(memory.usage().used, 0);
    }
}

fn budget_error(error: StableError) -> crate::Error {
    crate::Error::Backpressure {
        code: error.code,
        message: error.message,
    }
}

#[test]
fn retention_fixed_source_rejects_foreign_extended_and_exhausted_work_before_capture() {
    for case in 0..3 {
        let counts = Arc::new(Counts::default());
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let foreign = SharedMemoryBudget::new(1024 * 1024);
        let budget_deadline = Deadline::after(Duration::from_secs(5));
        let work = cognivium_common::SharedResourceBudget::new(
            cognivium_common::ResourceBudget::new(
                if case == 2 { 0 } else { 100 },
                0,
                budget_deadline,
            ),
            if case == 0 { &foreign } else { &memory },
        )
        .unwrap();
        let error = capture_authority_retention_source(
            &Repository(counts.clone()),
            3,
            &memory,
            if case == 1 {
                Deadline::unbounded()
            } else {
                budget_deadline
            },
            work,
        )
        .unwrap_err();
        assert_eq!(
            error.code,
            if case == 2 {
                "BUDGET_EXCEEDED"
            } else {
                "RETENTION_AUTHORITY_CONTRACT"
            }
        );
        assert_eq!(counts.captures.load(Ordering::Relaxed), 0);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(foreign.usage().used, 0);
    }
}
