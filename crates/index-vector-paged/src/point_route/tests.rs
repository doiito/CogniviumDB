use cognivium_types::{ResourceId, TenantId};

use super::*;

fn key(tenant: &str, id: &str) -> PointRouteKey {
    PointRouteKey::new(
        TenantId::parse(tenant).unwrap(),
        ResourceId::parse(id).unwrap(),
    )
}

fn record(tenant: &str, id: &str, ordinal: u32) -> PointRouteRecord {
    PointRouteRecord {
        key: key(tenant, id),
        locator: PointLocator {
            partition_ordinal: ordinal % 3,
            fp32_page_offset: 4_096 + u64::from(ordinal / 4) * 32_768,
            fp32_page_bytes: 32_768,
            record_ordinal: ordinal % 4,
            page_header_crc32: ordinal.wrapping_mul(17),
        },
    }
}

#[test]
fn leaf_round_trip_prefix_restarts_and_exact_route() {
    let records = (0..40)
        .map(|index| record("tenant-a", &format!("resource-{index:04}"), index))
        .collect::<Vec<_>>();
    let encoded = encode_point_route_leaf(&records, 77_777, 64 * 1024).unwrap();
    let decoded = decode_point_route_node(&encoded.bytes, 64 * 1024).unwrap();
    assert_eq!(decoded.kind, PointRouteNodeKind::Leaf);
    assert_eq!(decoded.next_leaf_offset, 77_777);
    assert_eq!(decoded.first_key, records[0].key);
    assert_eq!(decoded.last_key, records[39].key);
    for record in &records {
        assert_eq!(
            decoded.route(&record.key),
            Some(&PointRouteNodeEntry::Leaf(record.clone()))
        );
    }
    assert!(decoded.route(&key("tenant-a", "missing")).is_none());
}

#[test]
fn internal_round_trip_and_range_route() {
    let children = vec![
        PointRouteChild {
            first_key: key("a", "00"),
            last_key: key("a", "49"),
            child_offset: 256,
            child_bytes: 4_096,
            child_level: 0,
            entry_count: 50,
            child_crc32: 7,
        },
        PointRouteChild {
            first_key: key("a", "50"),
            last_key: key("b", "49"),
            child_offset: 4_352,
            child_bytes: 4_096,
            child_level: 0,
            entry_count: 50,
            child_crc32: 9,
        },
    ];
    let encoded = encode_point_route_internal(1, &children, 16 * 1024).unwrap();
    let decoded = decode_point_route_node(&encoded.bytes, 16 * 1024).unwrap();
    assert_eq!(decoded.kind, PointRouteNodeKind::Internal);
    assert_eq!(
        decoded.route(&key("a", "25")),
        Some(&PointRouteNodeEntry::Internal(children[0].clone()))
    );
    assert_eq!(
        decoded.route(&key("b", "00")),
        Some(&PointRouteNodeEntry::Internal(children[1].clone()))
    );
    assert!(decoded.route(&key("z", "00")).is_none());
}

#[test]
fn order_limits_and_locator_bounds_fail_closed() {
    let duplicate = vec![record("a", "1", 1), record("a", "1", 2)];
    assert_eq!(
        encode_point_route_leaf(&duplicate, 0, 16 * 1024)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert_eq!(
        encode_point_route_leaf(&[record("a", "1", 1)], 0, 200)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_LIMIT"
    );
    assert!(record("a", "1", 1).locator.validate(96, 100_000).is_ok());
    let mut invalid = record("a", "1", 1).locator;
    invalid.fp32_page_offset = 1;
    assert_eq!(
        invalid.validate(96, 100_000).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}

#[test]
fn every_single_bit_damage_is_detected_by_one_integrity_layer() {
    let records = (0..20)
        .map(|index| record("tenant", &format!("id-{index:03}"), index))
        .collect::<Vec<_>>();
    let encoded = encode_point_route_leaf(&records, 0, 64 * 1024).unwrap();
    for offset in 0..encoded.bytes.len() {
        let mut damaged = encoded.bytes.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_point_route_node(&damaged, 64 * 1024).is_err(),
            "byte {offset} was not protected"
        );
    }
}

#[test]
fn golden_node_bytes_are_stable() {
    let encoded =
        encode_point_route_leaf(&[record("tenant", "resource", 7)], 0, 16 * 1024).unwrap();
    assert_eq!(
        blake3::hash(&encoded.bytes).to_hex().as_str(),
        "2fb2a30dd70fd62583bf70d729fde39311a23ca4361eaa4e6e301678dc5dd263"
    );
}
