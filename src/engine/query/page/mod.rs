mod execute;
mod governed;
mod registry;
mod streaming;

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub use governed::AuthorizedQueryPageResponse;
pub(in crate::engine) use registry::QueryPageRegistry;

pub const DEFAULT_QUERY_PAGE_MAXIMUM_SESSIONS: usize = 128;
pub const DEFAULT_QUERY_PAGE_MAXIMUM_ROWS: usize = 256;
pub const DEFAULT_QUERY_PAGE_SESSION_TTL_MILLIS: u64 = 30_000;
pub const DEFAULT_QUERY_PAGE_MAXIMUM_TOKEN_BYTES: usize = 64;

const MAXIMUM_SESSIONS: usize = 65_536;
const MAXIMUM_PAGE_ROWS: usize = 4_096;
const MINIMUM_SESSION_TTL_MILLIS: u64 = 1_000;
const MAXIMUM_SESSION_TTL_MILLIS: u64 = 300_000;
const MINIMUM_TOKEN_BYTES: usize = 36;
const MAXIMUM_TOKEN_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueryPageConfig {
    pub maximum_sessions: usize,
    pub maximum_page_rows: usize,
    pub session_ttl_millis: u64,
    pub maximum_token_bytes: usize,
}

impl Default for QueryPageConfig {
    fn default() -> Self {
        Self {
            maximum_sessions: DEFAULT_QUERY_PAGE_MAXIMUM_SESSIONS,
            maximum_page_rows: DEFAULT_QUERY_PAGE_MAXIMUM_ROWS,
            session_ttl_millis: DEFAULT_QUERY_PAGE_SESSION_TTL_MILLIS,
            maximum_token_bytes: DEFAULT_QUERY_PAGE_MAXIMUM_TOKEN_BYTES,
        }
    }
}

impl QueryPageConfig {
    pub fn validate(self) -> Result<()> {
        if self.maximum_sessions == 0
            || self.maximum_sessions > MAXIMUM_SESSIONS
            || self.maximum_page_rows == 0
            || self.maximum_page_rows > MAXIMUM_PAGE_ROWS
            || !(MINIMUM_SESSION_TTL_MILLIS..=MAXIMUM_SESSION_TTL_MILLIS)
                .contains(&self.session_ttl_millis)
            || !(MINIMUM_TOKEN_BYTES..=MAXIMUM_TOKEN_BYTES).contains(&self.maximum_token_bytes)
        {
            return Err(Error::InvalidInput(
                "query page configuration is outside its supported range".into(),
            ));
        }
        Ok(())
    }
}

fn expired() -> Error {
    Error::CodedConflict {
        code: "QUERY_PAGE_EXPIRED".into(),
        message: "query page capability is invalid, expired, or no longer retained".into(),
    }
}

fn invalid_request(message: impl Into<String>) -> Error {
    Error::CodedConflict {
        code: "QUERY_PAGE_REQUEST".into(),
        message: message.into(),
    }
}

#[cfg(feature = "sql")]
pub(crate) use streaming::sql::SqlWire;
#[cfg(feature = "sql")]
pub use streaming::sql::{
    SqlAttribute, SqlGraphScope, SqlRequest, SqlResponse, SqlRetrievalInfo, SqlScanMetrics,
};
