use super::*;
use cognivium_common::{Result as StorageResult, StableError};
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotRow};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct PrefixPoint {
    row: Option<SnapshotRow>,
    bounded_reads: AtomicUsize,
}
impl SnapshotReader for PrefixPoint {
    fn get_row(&self, _: &ResourceId) -> StorageResult<Option<SnapshotRow>> {
        panic!("coverage must use a payload-bounded point")
    }

    fn get_row_with_payload_limit(
        &self,
        id: &ResourceId,
        maximum: usize,
        _: PointBatchOptions,
    ) -> StorageResult<Option<SnapshotRow>> {
        assert_eq!(
            id.as_str(),
            "system:object-projection:4:coverage:00000000000000000007"
        );
        assert_eq!(maximum, 88);
        self.bounded_reads.fetch_add(1, Ordering::Relaxed);
        if self
            .row
            .as_ref()
            .is_some_and(|row| row.payload.len() > maximum)
        {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "winning row is too large",
            ));
        }
        Ok(self.row.clone())
    }

    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> StorageResult<()> {
        panic!("coverage must not scan the directory")
    }
}

fn row(source: ProjectionSourceDigest) -> SnapshotRow {
    let Mutation {
        resource_id,
        type_url,
        schema_version,
        payload,
        ..
    } = VerifiedReviewDirectoryPrefix(source).mutation().unwrap();
    SnapshotRow {
        resource_id,
        commit_seq: CommitSeq(source.head()),
        type_url,
        schema_version,
        payload,
    }
}

#[test]
fn canonical_coverage_bytes_bind_the_v3_contract_locator_and_source() {
    let source = ProjectionSourceDigest::resume(7, [0x55; 32]);
    let mut domain = b"cognivium.projection.domains.v4\0".to_vec();
    domain.extend(domains_v3_digest());
    let locator_type = b"cognivium.observation.review-locator.v1";
    domain.extend(u32::try_from(locator_type.len()).unwrap().to_le_bytes());
    domain.extend(locator_type);
    domain.extend(1u32.to_le_bytes());
    domain.extend(b"status-created-at-identity;mvcc-delete-put.v1\0");
    let mut expected = b"CGOPCV04\x04\0\x04\0\x07\0\0\0\0\0\0\0".to_vec();
    expected.extend_from_slice(blake3::hash(&domain).as_bytes());
    expected.extend([0x55; 32]);
    // Independent IEEE CRC32 reference for this fixed-width fixture.
    let crc = !expected.iter().fold(!0u32, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |c, _| {
            (c >> 1) ^ (0xedb8_8320 & (0u32.wrapping_sub(c & 1)))
        })
    });
    expected.extend(crc.to_le_bytes());
    assert_eq!(row(source).payload, expected);
    assert_ne!(&expected[20..52], &domains_v3_digest());
    let snapshot = PrefixPoint {
        row: Some(row(source)),
        ..Default::default()
    };
    let prefix =
        VerifiedReviewDirectoryPrefix::load(&snapshot, source, PointBatchOptions::default())
            .unwrap()
            .unwrap();
    assert_eq!(snapshot.bounded_reads.load(Ordering::Relaxed), 1);
    assert!(
        prefix
            .advance(ProjectionSourceDigest::resume(9, [3; 32]))
            .is_err()
    );
    let next = prefix
        .advance(ProjectionSourceDigest::resume(8, [3; 32]))
        .unwrap();
    assert_eq!(next.mutation().unwrap().resource_id, key(8).unwrap());
}

#[test]
fn missing_prefix_is_distinct_from_malformed_or_wrong_source_coverage() {
    let source = ProjectionSourceDigest::resume(7, [0x55; 32]);
    let absent = PrefixPoint::default();
    assert!(
        VerifiedReviewDirectoryPrefix::load(
            &absent,
            ProjectionSourceDigest::empty(),
            PointBatchOptions::default()
        )
        .unwrap()
        .is_some()
    );
    assert!(
        VerifiedReviewDirectoryPrefix::load(
            &absent,
            ProjectionSourceDigest::resume(0, [0; 32]),
            PointBatchOptions::default()
        )
        .is_err()
    );
    assert!(matches!(
        VerifiedReviewDirectoryPrefix::load(
            &absent,
            source,
            PointBatchOptions {
                deadline: Some(Deadline::after(Duration::ZERO)),
                observer: None,
            }
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(absent.bounded_reads.load(Ordering::Relaxed), 0);
    assert!(
        VerifiedReviewDirectoryPrefix::load(&absent, source, PointBatchOptions::default())
            .unwrap()
            .is_none()
    );

    for offset in [0, 8, 10, 12, 20, 52, 84] {
        let mut damaged = row(source);
        damaged.payload[offset] ^= 0x80;
        if offset < 84 {
            let crc = checksum::hash(&damaged.payload[..84]);
            damaged.payload[84..].copy_from_slice(&crc.to_le_bytes());
        }
        reject_present(source, damaged);
    }
    let mut malformed = row(source);
    malformed.resource_id = key(6).unwrap();
    reject_present(source, malformed);
    let mut malformed = row(source);
    malformed.commit_seq = CommitSeq(6);
    reject_present(source, malformed);
    let mut malformed = row(source);
    malformed.schema_version = 2;
    reject_present(source, malformed);
    let mut malformed = row(source);
    malformed.type_url = "cognivium.object.coverage.v3".into();
    reject_present(source, malformed);
    let mut oversized = row(source);
    oversized.payload.push(0);
    reject_present(source, oversized);
}

fn reject_present(source: ProjectionSourceDigest, row: SnapshotRow) {
    let snapshot = PrefixPoint {
        row: Some(row),
        ..Default::default()
    };
    assert!(matches!(
        VerifiedReviewDirectoryPrefix::load(&snapshot, source, PointBatchOptions::default()),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(snapshot.bounded_reads.load(Ordering::Relaxed), 1);
}
