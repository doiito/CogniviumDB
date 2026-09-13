use super::locator_scratch_format::*;
use crate::format::{DataPlan, RetentionTable};

fn config() -> LocatorScratchConfig {
    LocatorScratchConfig {
        table: RetentionTable::Evidence,
        generation: 11,
        base_seq: 13,
        delta_seq: 17,
        target_block_bytes: 64 * 1024,
        maximum_block_bytes: 128 * 1024,
        maximum_locators_per_block: 1024,
        maximum_file_bytes: 16 * 1024 * 1024,
    }
}

#[test]
fn canonical_structures_round_trip_and_each_crc_rejects_damage() {
    let header = encode_header(config()).unwrap();
    assert_eq!(decode_header(&header).unwrap().config, config());
    let block = BlockHeader {
        table: RetentionTable::Evidence,
        ordinal: 1,
        first_page_ordinal: 1,
        entry_count: 3,
        payload_bytes: 900,
        block_bytes: 964,
        payload_crc: 0x1234_5678,
    };
    let encoded_block = encode_block_header(block).unwrap();
    assert_eq!(decode_block_header(&encoded_block).unwrap(), block);
    let footer = ScratchFooter {
        block_count: 1,
        page_count: 3,
        record_count: 5,
        data_file_bytes: 4096,
        scratch_file_bytes: 128 + 64 + 900 + 128,
        data_payload_digest: [19; 32],
        locator_digest: [23; 32],
    };
    let encoded_footer = encode_footer(footer).unwrap();
    assert_eq!(decode_footer(&encoded_footer).unwrap(), footer);
    let mut damaged = header;
    damaged[50] ^= 1;
    assert!(decode_header(&damaged).is_err());
    let mut damaged = encoded_block;
    damaged[30] ^= 1;
    assert!(decode_block_header(&damaged).is_err());
    let mut damaged = encoded_footer;
    damaged[70] ^= 1;
    assert!(decode_footer(&damaged).is_err());
}

#[test]
fn plan_is_checked_and_covers_one_worst_case_block_per_page() {
    let data = DataPlan {
        page_count: 10,
        record_count: 100,
        file_bytes: 8192,
        payload_digest: [29; 32],
    };
    let plan = plan_locator_scratch(&data, config()).unwrap();
    assert!(plan.maximum_file_bytes > 10 * 64 * 1024);
    assert_eq!(
        plan.cursor_memory_bytes,
        config().maximum_block_bytes + crate::format::MAX_KEY_BYTES
    );
    let mut insufficient = config();
    insufficient.maximum_file_bytes = plan.maximum_file_bytes - 1;
    assert!(plan_locator_scratch(&data, insufficient).is_err());
}
