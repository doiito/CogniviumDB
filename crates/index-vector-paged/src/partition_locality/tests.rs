use std::io;
use std::sync::Arc;

use cognivium_external_sort::{
    DuplicatePolicy, RunCompression, RunWriter, SortPlan, SortPolicy, SortRecord,
};

use super::*;

fn identity() -> PartitionLocalityIdentity {
    PartitionLocalityIdentity {
        dimension: 4,
        partition_count: 256,
    }
}

fn record(
    tenant: &str,
    partition: u32,
    locality: [u8; 16],
    resource: &str,
    seed: f32,
) -> PartitionLocalityRecord {
    PartitionLocalityRecord {
        key: PartitionLocalityKey::new(
            TenantId::parse(tenant).unwrap(),
            partition,
            LocalityKey(locality),
            ResourceId::parse(resource).unwrap(),
        ),
        source_commit: CommitSeq(seed.to_bits() as u64),
        vector: vec![seed, -seed, seed + 0.5, seed * 2.0],
    }
}

#[test]
fn wire_key_order_is_exactly_typed_tuple_order() {
    let mut records = [
        record("a", 10, [0; 16], "z", 1.0),
        record("a", 2, [255; 16], "a", 2.0),
        record("a", 2, [0; 16], "z", 3.0),
        record("a", 2, [0; 16], "a", 4.0),
        record("aa", 0, [0; 16], "a", 5.0),
        record("租户", 0, [0; 16], "资源", 6.0),
    ];
    records.sort_by(|left, right| left.key.cmp(&right.key));
    let typed = records
        .iter()
        .map(|record| record.key.clone())
        .collect::<Vec<_>>();
    let mut encoded = records
        .iter()
        .map(|record| {
            encode_partition_locality_record(record, identity())
                .unwrap()
                .0
        })
        .collect::<Vec<_>>();
    encoded.sort();
    let decoded = encoded
        .iter()
        .map(|key| decode_key(key).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(decoded, typed);
}

#[test]
fn record_round_trip_preserves_every_fp32_bit_and_binds_key_to_value() {
    let original = record("租户-a", 17, [0x5a; 16], "资源-1", 1.25);
    let (key, value) = encode_partition_locality_record(&original, identity()).unwrap();
    let decoded = decode_partition_locality_record(&key, &value, identity()).unwrap();
    assert_eq!(decoded.key, original.key);
    assert_eq!(decoded.source_commit, original.source_commit);
    assert_eq!(
        decoded
            .vector
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        original
            .vector
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(decoded.assignment(), original.assignment());

    let other = record("租户-a", 18, [0x5a; 16], "资源-1", 1.25);
    let other_key = encode_partition_locality_record(&other, identity())
        .unwrap()
        .0;
    assert_eq!(
        decode_partition_locality_record(&other_key, &value, identity())
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_LOCALITY_CORRUPT"
    );
}

#[test]
fn every_wire_byte_is_protected_and_nonfinite_values_fail_closed() {
    let original = record("tenant", 7, [0x33; 16], "resource", 2.5);
    let (key, value) = encode_partition_locality_record(&original, identity()).unwrap();
    for offset in 0..key.len() {
        let mut damaged = key.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_partition_locality_record(&damaged, &value, identity()).is_err(),
            "key byte {offset} was not protected"
        );
    }
    for offset in 0..value.len() {
        let mut damaged = value.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_partition_locality_record(&key, &damaged, identity()).is_err(),
            "value byte {offset} was not protected"
        );
    }
    let mut invalid = original;
    invalid.vector[2] = f32::NAN;
    assert!(encode_partition_locality_record(&invalid, identity()).is_err());
}

#[test]
fn exact_shape_uses_same_record_tuple_max_and_reproduces_sort_shape() {
    let long_tenant = "t".repeat(100);
    let long_resource = "r".repeat(80);
    let records = vec![
        record(&long_tenant, 0, [0; 16], "r", 1.0),
        record("t", 1, [1; 16], &long_resource, 2.0),
    ];
    let shape = PartitionLocalityShape::from_records(&records, identity()).unwrap();
    assert_eq!(shape.record_count, 2);
    assert_eq!(shape.tenant_bytes, 101);
    assert_eq!(shape.resource_id_bytes, 81);
    assert_eq!(shape.maximum_tuple_bytes, 101);
    let sort = shape.sort_source_shape().unwrap();
    let encoded = records
        .iter()
        .map(|record| encode_partition_locality_record(record, identity()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        sort.key_bytes,
        encoded.iter().map(|(key, _)| key.len() as u64).sum::<u64>()
    );
    assert_eq!(
        sort.value_bytes,
        encoded
            .iter()
            .map(|(_, value)| value.len() as u64)
            .sum::<u64>()
    );
    assert_eq!(
        sort.maximum_key_bytes,
        encoded
            .iter()
            .map(|(key, _)| key.len() as u32)
            .max()
            .unwrap()
    );
}

fn plan(shape: PartitionLocalityShape) -> SortPlan {
    SortPlan::build(
        shape.sort_source_shape().unwrap(),
        SortPolicy {
            duplicate_policy: DuplicatePolicy::Reject,
            run_compression: RunCompression::Raw,
            ..SortPolicy::default()
        },
    )
    .unwrap()
}

#[derive(Debug)]
struct MemorySource(Vec<u8>);

impl ArtifactByteSource for MemorySource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflow"))?;
        let source = self
            .0
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?;
        output.copy_from_slice(source);
        Ok(())
    }
}

#[test]
fn verified_external_run_cursor_round_trips_sorted_typed_records() {
    let mut records = vec![
        record("b", 1, [2; 16], "2", 4.0),
        record("a", 2, [1; 16], "1", 3.0),
        record("a", 1, [9; 16], "9", 2.0),
    ];
    records.sort_by(|left, right| left.key.cmp(&right.key));
    let shape = PartitionLocalityShape::from_records(&records, identity()).unwrap();
    let plan = plan(shape);
    let encoded = records
        .iter()
        .map(|record| {
            let (key, value) = encode_partition_locality_record(record, identity()).unwrap();
            SortRecord::new(key, value).unwrap()
        })
        .collect::<Vec<_>>();
    let body_bytes = encoded
        .iter()
        .map(|record| record.encoded_bytes().unwrap())
        .sum();
    let mut bytes = Vec::new();
    let mut writer = RunWriter::new(
        &mut bytes,
        plan,
        encoded.len() as u64,
        body_bytes,
        encoded.first().unwrap().key(),
        encoded.last().unwrap().key(),
    )
    .unwrap();
    for record in &encoded {
        writer.push(record).unwrap();
    }
    writer.finish().unwrap();

    let mut cursor = PartitionLocalityExternalRunCursor::open(
        Arc::new(MemorySource(bytes)),
        plan,
        shape,
        identity(),
    )
    .unwrap();
    assert_eq!(cursor.record_count(), records.len() as u64);
    let mut decoded = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        decoded.push(record);
    }
    assert_eq!(decoded, records);
}

#[test]
fn plan_identity_bounds_and_cross_architecture_golden_are_frozen() {
    let original = record("tenant", 7, [0x33; 16], "resource", 2.5);
    let shape =
        PartitionLocalityShape::from_records(std::slice::from_ref(&original), identity()).unwrap();
    let plan = plan(shape);
    assert_eq!(
        validate_partition_locality_sort_plan(plan, shape, false).unwrap(),
        plan
    );
    let mut wrong_policy = plan.policy;
    wrong_policy.duplicate_policy = DuplicatePolicy::KeepLast;
    let wrong = SortPlan::build(plan.shape, wrong_policy).unwrap();
    assert!(validate_partition_locality_sort_plan(wrong, shape, false).is_err());
    let (key, value) = encode_partition_locality_record(&original, identity()).unwrap();
    assert_eq!(
        blake3::hash(&key).to_hex().as_str(),
        "f1aba52cc66f5a160defbcec3816cac198fa9a87145ee1d5b0439fd77078109b"
    );
    assert_eq!(
        blake3::hash(&value).to_hex().as_str(),
        "d87f3de06e884a2d3d12551fd69551f3a471f16ddd980de7928cc754d36409eb"
    );
}

#[test]
fn identity_assignment_and_forged_shape_bounds_fail_closed() {
    for invalid in [
        PartitionLocalityIdentity {
            dimension: 0,
            ..identity()
        },
        PartitionLocalityIdentity {
            partition_count: 0,
            ..identity()
        },
        PartitionLocalityIdentity {
            partition_count: 1_048_577,
            ..identity()
        },
    ] {
        assert!(invalid.validate().is_err());
    }
    let invalid_assignment = record("tenant", 256, [0; 16], "resource", 1.0);
    assert!(encode_partition_locality_record(&invalid_assignment, identity()).is_err());
    assert!(
        PartitionLocalityShape {
            record_count: 1,
            tenant_bytes: 1,
            resource_id_bytes: (crate::config::MAX_STRING_BYTES + 1) as u64,
            maximum_tuple_bytes: (crate::config::MAX_STRING_BYTES + 2) as u32,
            dimension: 4,
        }
        .validate()
        .is_err()
    );
}
