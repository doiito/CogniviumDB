#![forbid(unsafe_code)]

//! Durable local staging for separately archived Query audit pages.
//! This is not WORM storage or a source-authenticity proof.

mod store;

use cognivium_client::{Client, ClientError, QueryAuditReadRequest};
use serde::Serialize;
use thiserror::Error;

pub use store::{ArchiveBatch, ArchiveHead, ArchiveStore, BatchPayload, VerifiedArchiveBatch};

#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error("archive I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("archive JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("audit source failed: {0}")]
    Source(#[from] ClientError),
    #[error("archive contract violation: {0}")]
    Invalid(&'static str),
}

#[derive(Debug, Clone, Copy)]
pub struct ExportLimits {
    pub max_pages: usize,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct ExportReport {
    pub through_seq: Option<u64>,
    pub batches: usize,
    pub entries: usize,
    pub last_source_seq: u64,
    pub has_more: bool,
}

/// One bounded pass. A later pass starts from the durable archive cursor.
pub async fn export_once(
    client: &Client,
    store: &mut ArchiveStore,
    limits: ExportLimits,
) -> Result<ExportReport, ArchiveError> {
    if limits.max_pages == 0 || limits.max_pages > 1024 {
        return Err(ArchiveError::Invalid(
            "archive page count is outside 1..=1024",
        ));
    }
    let mut report = ExportReport {
        through_seq: None,
        batches: 0,
        entries: 0,
        last_source_seq: store.last_source_seq(),
        has_more: false,
    };
    for _ in 0..limits.max_pages {
        let request = QueryAuditReadRequest {
            through_seq: report.through_seq,
            after_seq: store.last_source_seq(),
            max_rows: limits.max_rows,
            max_materialized_bytes: limits.max_materialized_bytes,
            deadline_ms: limits.deadline_ms,
        };
        let page = client.query_audit_history(&request, store.tenant()).await?;
        report.through_seq = Some(page.through_seq);
        if page.entries.is_empty() {
            report.has_more = false;
            break;
        }
        let has_more = page.next_after_seq.is_some();
        let rows = page.entries.len();
        store.append(&request, &page)?;
        report.batches += 1;
        report.entries += rows;
        report.last_source_seq = store.last_source_seq();
        report.has_more = has_more;
        if !has_more {
            break;
        }
    }
    Ok(report)
}
