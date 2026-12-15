//! Borrow request identity until replay, then admit the actual owned copies.
use super::*;
use std::io::Cursor;

pub(super) fn validate_index(id: &str) -> Result<()> {
    // Preserve IndexId's validation error without allocating an owned ID on
    // the initial replay path or copying an oversized invalid request.
    if id.trim().is_empty() || id.len() > 4096 {
        return Err(index_error(cognivium_common::StableError::new(
            "INVALID_ID",
            "IndexId must contain 1..4096 bytes",
        )));
    }
    if matches!(
        id,
        "claim-current"
            | "claim-fulltext"
            | "claim-vector"
            | "claim-sparse"
            | "claim-graph"
            | "claim-graph-analytics"
            | "resource-current"
            | "memory-fulltext"
            | "memory-temporal"
    ) {
        Ok(())
    } else {
        Err(Error::InvalidInput("unknown logical index".into()))
    }
}

pub(super) fn request_hash(id: &str, request: &IndexReclaimRequest) -> Result<blake3::Hash> {
    // Four numeric fields, including their maximum representable values,
    // fit this fixed stack buffer. Cursor rejects any future oversized shape.
    let mut payload = [0u8; 256];
    let bytes = {
        let mut encoded = Cursor::new(payload.as_mut_slice());
        serde_json::to_writer(&mut encoded, request)?;
        encoded.position()
    };
    let index_len =
        u64::try_from(id.len()).map_err(|_| Error::InvalidInput("index ID is too large".into()))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.index.management.request.v1\0");
    hasher.update(&7u64.to_le_bytes());
    hasher.update(b"reclaim");
    hasher.update(&index_len.to_le_bytes());
    hasher.update(id.as_bytes());
    hasher.update(&bytes.to_le_bytes());
    hasher.update(&payload[..bytes as usize]);
    Ok(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEGACY_IDS: [&str; 9] = [
        "claim-current",
        "claim-fulltext",
        "claim-vector",
        "claim-sparse",
        "claim-graph",
        "claim-graph-analytics",
        "resource-current",
        "memory-fulltext",
        "memory-temporal",
    ];

    #[test]
    fn stack_identity_preserves_legacy_digest_for_all_ids_and_numeric_extremes() {
        let requests = [
            IndexReclaimRequest {
                retain_retired_generations: 1,
                minimum_retired_commits: 1000,
                max_reclaims: 16,
                quarantine_grace_seconds: 86400,
            },
            IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 1,
                quarantine_grace_seconds: 3600,
            },
            IndexReclaimRequest {
                retain_retired_generations: 64,
                minimum_retired_commits: u64::MAX,
                max_reclaims: 256,
                quarantine_grace_seconds: 31_536_000,
            },
            // These raw serializer extremes do not bypass Runtime policy.
            IndexReclaimRequest {
                retain_retired_generations: usize::MAX,
                minimum_retired_commits: u64::MAX,
                max_reclaims: usize::MAX,
                quarantine_grace_seconds: u64::MAX,
            },
            IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 0,
                quarantine_grace_seconds: 0,
            },
        ];
        for id in LEGACY_IDS {
            validate_index(id).unwrap();
            for request in &requests {
                let legacy =
                    crate::engine::indexes::index_request_digest(b"reclaim", id, request).unwrap();
                assert_eq!(
                    request_hash(id, request).unwrap().to_hex().as_str(),
                    legacy,
                    "{id}: {request:?}"
                );
            }
        }
    }

    #[test]
    fn borrowed_index_validation_preserves_legacy_errors() {
        let oversized = "x".repeat(4097);
        for id in [
            "",
            " ",
            oversized.as_str(),
            "foreign-index",
            "claim-fulltext\0",
        ] {
            let legacy = IndexId::parse(id)
                .map_err(index_error)
                .and_then(|_| Err::<(), _>(Error::InvalidInput("unknown logical index".into())));
            assert_eq!(format!("{:?}", validate_index(id)), format!("{legacy:?}"));
        }
    }
}
