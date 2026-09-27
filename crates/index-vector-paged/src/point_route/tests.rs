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

fn identity() -> PointRouteFileIdentity {
    PointRouteFileIdentity {
        fp32_data_file_bytes: 9_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

#[test]
fn empty_file_header_is_canonical_identity_bound_and_fully_protected() {
    let bytes = build_empty_point_route_file(16 * 1024, identity()).unwrap();
    assert_eq!(bytes.len(), POINT_ROUTE_FILE_HEADER_BYTES);
    let summary = inspect_point_route_file_header(&bytes, 16 * 1024, identity()).unwrap();
    assert_eq!(summary.entry_count, 0);
    assert_eq!(summary.nodes_digest, *blake3::hash(&[]).as_bytes());
    assert_eq!(
        bytes,
        build_empty_point_route_file(16 * 1024, identity()).unwrap()
    );

    let mut wrong = identity();
    wrong.fp32_data_file_bytes += 1;
    assert!(inspect_point_route_file_header(&bytes, 16 * 1024, wrong).is_err());
    for offset in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        assert!(
            inspect_point_route_file_header(&damaged, 16 * 1024, identity()).is_err(),
            "header byte {offset} was not protected"
        );
    }
}

#[test]
fn nonempty_header_requires_a_last_root_and_consistent_counts() {
    let summary = PointRouteFileSummary {
        entry_count: 10,
        node_count: 1,
        leaf_count: 1,
        maximum_height: 1,
        file_bytes: 4_352,
        root_offset: 256,
        root_bytes: 4_096,
        root_crc32: 77,
        nodes_digest: *blake3::hash(b"nodes").as_bytes(),
    };
    let bytes = encode_point_route_file_header(16 * 1024, identity(), summary).unwrap();
    assert_eq!(
        inspect_point_route_file_header(&bytes, 16 * 1024, identity()).unwrap(),
        summary
    );
    assert!(
        encode_point_route_file_header(
            16 * 1024,
            identity(),
            PointRouteFileSummary {
                file_bytes: 4_353,
                ..summary
            }
        )
        .is_err()
    );
}
