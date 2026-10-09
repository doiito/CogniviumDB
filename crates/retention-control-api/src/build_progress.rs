//! Versioned physical observation, independent of the immutable logical receipt.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionBuildProgressResponse {
    #[serde(deserialize_with = "version")]
    pub version: u32,
    pub recovered_publication_bytes: u64,
    /// None means unstarted or observation unavailable, not a new zero ledger.
    pub io: Option<RetentionBuildIoProgress>,
    pub remaining_candidates: Option<u64>,
    pub remaining_logical_io_bytes: Option<u64>,
}

fn version<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    match u32::deserialize(deserializer)? {
        1 => Ok(1),
        _ => Err(serde::de::Error::custom(
            "unsupported retention build progress version",
        )),
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionBuildIoProgress {
    pub admitted_data_bytes: u64,
    pub data_operations: u64,
    pub completed_data_bytes: u64,
    pub completed_read_bytes: u64,
    pub completed_write_bytes: u64,
    pub completed_unclassified_bytes: u64,
    pub metadata_operations: u64,
    pub bootstrap_metadata_operations: u64,
    pub failed_operations: u64,
    pub cancelled_operations: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_is_lossless_strict_and_rejects_unknown_versions() {
        let original = RetentionBuildProgressResponse {
            version: 1,
            recovered_publication_bytes: u64::MAX,
            io: None,
            remaining_candidates: Some(u64::MAX),
            remaining_logical_io_bytes: None,
        };
        let json = serde_json::to_string(&original).unwrap();
        assert_eq!(
            serde_json::from_str::<RetentionBuildProgressResponse>(&json).unwrap(),
            original
        );
        for invalid in [
            json.replace("\"version\":1", "\"version\":2"),
            json.replace("\"version\":1", "\"version\":1,\"version\":1"),
            json.replace("\"version\":1", "\"version\":1,\"path\":\"secret\""),
            json.replace("18446744073709551615", "18446744073709551616"),
            json.replace("18446744073709551615", "-1"),
        ] {
            assert!(
                serde_json::from_str::<RetentionBuildProgressResponse>(&invalid).is_err(),
                "{invalid}"
            );
        }
    }
}
