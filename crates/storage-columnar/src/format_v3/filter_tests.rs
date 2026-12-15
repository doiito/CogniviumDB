use super::*;
use crate::PointFilterPolicy;
use cognivium_types::ResourceId;

fn row(seq: u64) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse("shared-key").unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: "type".into(),
        schema_version: 1,
        operation: crate::RowOperation::Delete,
        payload: Vec::new(),
    }
}

#[test]
fn forged_all_checksums_cannot_hide_an_authority_key_or_wrong_key_count() {
    let config = ColumnarLimits {
        point_filter: PointFilterPolicy::blocked_bloom12(),
        ..Default::default()
    };
    let rows = vec![row(1), row(2)];
    for wrong_count in [false, true] {
        let codecs = ColumnCodecRegistry::with_builtins();
        let mut columns = encoded_authority_columns(&rows, &config, &codecs).unwrap();
        let mut bytes = crate::point_filter::encode(&rows, &config, &codecs, 65536)
            .unwrap()
            .unwrap();
        if wrong_count {
            bytes[16..24].copy_from_slice(&2u64.to_le_bytes());
        } else {
            bytes[cognivium_membership::HEADER_BYTES..].fill(0);
        }
        columns.push(EncodedColumn {
            column_id: 10,
            codec_id: 8,
            flags: 0,
            logical_values: rows.len(),
            logical_bytes: bytes.len(),
            bytes,
            directory_crc_only: false,
        });
        let block = encode_group_columns(&rows, columns, &config).unwrap();
        // Encoder recomputes descriptor, block and footer checksums for the forgery.
        assert!(parse_block(&block, &config, &codecs, 0, 0, None).is_err());
    }
}

#[test]
fn unknown_optional_membership_algorithm_is_verified_but_not_used() {
    let config = ColumnarLimits {
        point_filter: PointFilterPolicy::blocked_bloom12(),
        ..Default::default()
    };
    let rows = vec![row(1), row(2)];
    let codecs = ColumnCodecRegistry::with_builtins();
    let mut columns = encoded_authority_columns(&rows, &config, &codecs).unwrap();
    let mut bytes = crate::point_filter::encode(&rows, &config, &codecs, 65536)
        .unwrap()
        .unwrap();
    bytes[8..10].copy_from_slice(&42u16.to_le_bytes());
    columns.push(EncodedColumn {
        column_id: 10,
        codec_id: 8,
        flags: 0,
        logical_values: rows.len(),
        logical_bytes: bytes.len(),
        bytes,
        directory_crc_only: false,
    });
    let block = encode_group_columns(&rows, columns, &config).unwrap();
    let parsed = parse_block(&block, &config, &codecs, 0, 0, None).unwrap();
    assert_eq!(parsed.rows, rows);
    let GroupStorage::V3(layout) = parsed.metadata.unwrap().into_raw().unwrap().storage else {
        unreachable!()
    };
    assert!(layout.membership_digest.is_none());
}
