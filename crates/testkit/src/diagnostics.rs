//! Small failure summaries are safe to print; raw logs are private evidence only.
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use serde::Deserialize;

pub const ERROR_BODY_LIMIT: usize = 4096;
pub const LOG_TAIL_LIMIT: u64 = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum ErrorSummary {
    Oversize,
    Invalid,
    Envelope {
        code: String,
        retryable: bool,
        trace_id: String,
    },
}

/// Unknown message/details fields are skipped, never retained or rendered.
/// Derived struct deserialization rejects duplicate recognized fields.
pub fn summarize_error(body: &[u8]) -> ErrorSummary {
    #[derive(Deserialize)]
    struct Envelope {
        code: String,
        retryable: bool,
        trace_id: String,
    }
    if body.len() > ERROR_BODY_LIMIT {
        return ErrorSummary::Oversize;
    }
    let Ok(envelope) = serde_json::from_slice::<Envelope>(body) else {
        return ErrorSummary::Invalid;
    };
    if envelope.code.is_empty()
        || envelope.code.len() > 64
        || !envelope
            .code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        || !canonical_uuid(&envelope.trace_id)
    {
        return ErrorSummary::Invalid;
    }
    ErrorSummary::Envelope {
        code: envelope.code,
        retryable: envelope.retryable,
        trace_id: envelope.trace_id,
    }
}

fn canonical_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
}

#[derive(Debug)]
pub struct SavedLogTail {
    pub path: PathBuf,
    pub bytes: u64,
    pub truncated: bool,
}

/// Call only after the owner has reaped its child. Read the original file handle,
/// never a potentially replaced log path. The explicit evidence directory is
/// trusted runner input; files are private, random create-new, and never replaced.
pub fn save_log_tail(log: &File, directory: &Path) -> io::Result<SavedLogTail> {
    let metadata = log.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "regular log file required",
        ));
    }
    let length = metadata.len();
    let bytes = length.min(LOG_TAIL_LIMIT);
    let mut source = log.try_clone()?;
    source.seek(SeekFrom::Start(length - bytes))?;
    let mut output = tempfile::Builder::new()
        .prefix("retention-daemon-tail-")
        .suffix(".log")
        .tempfile_in(directory)?;
    let copied = io::copy(&mut source.take(bytes), &mut output)?;
    if copied != bytes {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "log changed after child exit",
        ));
    }
    output.flush()?;
    let (_file, path) = output.keep().map_err(|error| error.error)?;
    Ok(SavedLogTail {
        path,
        bytes,
        truncated: length > bytes,
    })
}

#[cfg(test)]
mod tests;
