use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactSeekableFileEmitter;
use cognivium_types::{ResourceId, TenantId};

use super::*;

#[derive(Debug)]
struct WireCursor {
    records: Vec<(Vec<u8>, Vec<u8>)>,
    position: Option<usize>,
    fail_at: Option<usize>,
}

impl PointRouteSortedCursor for WireCursor {
    fn advance(&mut self) -> Result<bool> {
        let next = self.position.map_or(0, |position| position + 1);
        if self.fail_at == Some(next) {
            return Err(StableError::new("TEST_CURSOR_FAILURE", "injected"));
        }
        if next == self.records.len() {
            self.position = None;
            return Ok(false);
        }
        self.position = Some(next);
        Ok(true)
    }

    fn current(&self) -> Result<(&[u8], &[u8])> {
        let (key, value) = &self.records[self
            .position
            .ok_or_else(|| StableError::new("TEST_CURSOR_STATE", "no current record"))?];
        Ok((key, value))
    }
}

fn wire_identity() -> PointRouteFileIdentity {
    PointRouteFileIdentity {
        fp32_data_file_bytes: 100_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

fn wire_record(tenant: &str, id: &str, ordinal: u32) -> PointRouteRecord {
    PointRouteRecord {
        key: PointRouteKey::new(
            TenantId::parse(tenant).unwrap(),
            ResourceId::parse(id).unwrap(),
        ),
        locator: PointLocator {
            partition_ordinal: ordinal % 5,
            fp32_page_offset: 4_096 + u64::from(ordinal / 4) * 32_768,
            fp32_page_bytes: 32_768,
            record_ordinal: ordinal % 4,
            page_header_crc32: ordinal.wrapping_mul(19),
        },
    }
}

fn cursor_for(records: &[PointRouteRecord]) -> WireCursor {
    WireCursor {
        records: records
            .iter()
            .map(|record| {
                let (key, value) = encode_point_route_sort_record(record, wire_identity()).unwrap();
                (key, value.to_vec())
            })
            .collect(),
        position: None,
        fail_at: None,
    }
}

#[test]
fn sort_key_wire_order_is_exactly_the_typed_tuple_order() {
    let mut records = [
        wire_record("租户", "资源", 0),
        wire_record("a", "z", 1),
        wire_record("aa", "0", 2),
        wire_record("a", "z0", 3),
        wire_record("b", "0", 4),
        wire_record("a", "zz", 5),
    ];
    records.sort_by(|left, right| left.key.cmp(&right.key));
    let encoded = records
        .iter()
        .map(|record| {
            encode_point_route_sort_record(record, wire_identity())
                .unwrap()
                .0
        })
        .collect::<Vec<_>>();
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    for (record, key) in records.iter().zip(encoded) {
        let (_, value) = encode_point_route_sort_record(record, wire_identity()).unwrap();
        assert_eq!(
            decode_point_route_sort_record(&key, &value, wire_identity()).unwrap(),
            *record
        );
    }
}

#[test]
fn fixed_value_envelope_detects_every_single_bit_change() {
    let record = wire_record("tenant", "resource", 7);
    let (key, value) = encode_point_route_sort_record(&record, wire_identity()).unwrap();
    for byte in 0..value.len() {
        for bit in 0..8 {
            let mut damaged = value;
            damaged[byte] ^= 1 << bit;
            assert!(
                decode_point_route_sort_record(&key, &damaged, wire_identity()).is_err(),
                "value byte {byte}, bit {bit} escaped integrity"
            );
        }
    }
    let mut trailing_key = key.clone();
    trailing_key.push(0);
    assert!(decode_point_route_sort_record(&trailing_key, &value, wire_identity()).is_err());
    let mut invalid_escape = key;
    invalid_escape[8] = 2;
    assert!(decode_point_route_sort_record(&invalid_escape, &value, wire_identity()).is_err());
}

#[test]
fn sorted_cursor_is_byte_identical_to_buffered_writer_without_collecting_in_adapter() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (expected, expected_summary) =
        build_point_route_file(records.clone(), 16 * 1024, wire_identity()).unwrap();
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let actual = write_point_route_sorted_cursor(
        std::io::Cursor::new(Vec::new()),
        &mut cursor_for(&records),
        16 * 1024,
        wire_identity(),
        plan,
    )
    .unwrap();
    assert_eq!(actual.summary, expected_summary);
    assert_eq!(actual.output.into_inner(), expected);
}

#[test]
fn seekable_emitter_is_bounded_reports_summary_and_is_consume_once() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (expected, expected_summary) =
        build_point_route_file(records.clone(), 16 * 1024, wire_identity()).unwrap();
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut emitter =
        PointRouteSeekableEmitter::new(cursor_for(&records), 16 * 1024, wire_identity(), plan)
            .unwrap();
    assert_eq!(emitter.maximum_bytes(), plan.final_bytes_upper_bound);
    assert_eq!(emitter.summary(), None);

    let mut output = std::io::Cursor::new(Vec::new());
    emitter.emit(&mut output).unwrap();
    assert_eq!(emitter.summary(), Some(expected_summary));
    assert_eq!(output.into_inner(), expected);

    let mut second_output = std::io::Cursor::new(Vec::new());
    assert_eq!(
        emitter.emit(&mut second_output).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert!(second_output.into_inner().is_empty());
}

#[test]
fn cursor_failure_and_wire_order_violation_fail_closed() {
    let records = (0..20)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut failed = cursor_for(&records);
    failed.fail_at = Some(7);
    assert_eq!(
        write_point_route_sorted_cursor(
            std::io::Cursor::new(Vec::new()),
            &mut failed,
            16 * 1024,
            wire_identity(),
            plan,
        )
        .unwrap_err()
        .code,
        "TEST_CURSOR_FAILURE"
    );

    let mut reversed_records = records;
    reversed_records.reverse();
    assert_eq!(
        write_point_route_sorted_cursor(
            std::io::Cursor::new(Vec::new()),
            &mut cursor_for(&reversed_records),
            16 * 1024,
            wire_identity(),
            plan,
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}
