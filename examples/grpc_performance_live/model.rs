use std::collections::BTreeMap;

use serde::Serialize;

use super::process::ProcessMetrics;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Arm {
    Http,
    Grpc,
}

impl Arm {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "http" => Some(Self::Http),
            "grpc" => Some(Self::Grpc),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct WorkloadSpec {
    pub(crate) name: &'static str,
    pub(crate) cypher: &'static str,
    pub(crate) column: &'static str,
    pub(crate) payload_bytes_per_row: usize,
    pub(crate) rows_per_query: usize,
    pub(crate) page_rows: usize,
    pub(crate) queries: usize,
    pub(crate) concurrency: usize,
}

impl WorkloadSpec {
    pub(crate) const fn all() -> [Self; 3] {
        [
            Self {
                name: "small-three-page",
                cypher: "MATCH (r:Resource) WHERE r.attr.small >= '' RETURN r.id, r.attr.small ORDER BY r.id LIMIT 3",
                column: "attr.small",
                payload_bytes_per_row: 32,
                rows_per_query: 3,
                page_rows: 1,
                queries: 256,
                concurrency: 1,
            },
            Self {
                name: "wide-sixty-four-page",
                cypher: "MATCH (r:Resource) RETURN r.id, r.attr.wide ORDER BY r.id LIMIT 4096",
                column: "attr.wide",
                payload_bytes_per_row: 4096,
                rows_per_query: 4096,
                page_rows: 64,
                queries: 16,
                concurrency: 1,
            },
            Self {
                name: "multiplex-sixteen",
                cypher: "MATCH (r:Resource) WHERE r.attr.medium >= '' RETURN r.id, r.attr.medium ORDER BY r.id LIMIT 1024",
                column: "attr.medium",
                payload_bytes_per_row: 256,
                rows_per_query: 1024,
                page_rows: 64,
                queries: 512,
                concurrency: 16,
            },
        ]
    }

    pub(crate) fn expected_pages(self) -> usize {
        self.queries * self.rows_per_query.div_ceil(self.page_rows)
    }

    pub(crate) fn expected_rows(self) -> usize {
        self.queries * self.rows_per_query
    }

    pub(crate) fn expected_payload_bytes(self) -> usize {
        self.expected_rows() * self.payload_bytes_per_row
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct IoDelta {
    pub(crate) rchar: u64,
    pub(crate) wchar: u64,
    pub(crate) syscr: u64,
    pub(crate) syscw: u64,
    pub(crate) read_bytes: u64,
    pub(crate) write_bytes: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct DaemonQueryMetrics {
    pub(crate) encoded_responses: u64,
    pub(crate) encoded_bytes: u64,
    pub(crate) issued_sessions: u64,
    pub(crate) issued_tokens: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct WorkloadOutput {
    pub(crate) latencies_ns: Vec<u64>,
    pub(crate) elapsed_ns: u64,
    pub(crate) completed_queries: u64,
    pub(crate) rows: u64,
    pub(crate) pages: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) wire_bytes: u64,
    pub(crate) consumer: ProcessMetrics,
    pub(crate) daemon: ProcessMetrics,
    pub(crate) daemon_query: DaemonQueryMetrics,
    pub(crate) errors: u64,
    pub(crate) deadline_misses: u64,
    pub(crate) retries: u64,
    pub(crate) reconnects: u64,
    pub(crate) ownership_clean: bool,
    pub(crate) fresh_query: bool,
    pub(crate) oracle_digest: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct ConsumerOutput {
    pub(crate) schema: &'static str,
    pub(crate) arm: Arm,
    pub(crate) fixture_digest: String,
    pub(crate) workloads: BTreeMap<&'static str, WorkloadOutput>,
}
