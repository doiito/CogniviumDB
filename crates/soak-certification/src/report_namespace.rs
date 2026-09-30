use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use cognivium_common::Result;

use crate::error::{corrupt, io};
use crate::report_schema::{MAX_REPORT_BYTES, VerifiedFinalReport};
use crate::store::{require_real_directory, require_real_file, sync_directory};

pub(crate) const FINAL_REPORT_FILE: &str = "FINAL.json";
const PENDING_PREFIX: &str = "FINAL-";
const PENDING_SUFFIX: &str = ".pending";

#[derive(Debug)]
pub(crate) struct ReportInventory {
    pub(crate) final_path: Option<PathBuf>,
    pub(crate) pending: Option<PendingReport>,
}

#[derive(Debug)]
pub(crate) struct PendingReport {
    pub(crate) path: PathBuf,
    pub(crate) expected_digest: [u8; 32],
}

pub(crate) fn inventory(directory: &Path) -> Result<ReportInventory> {
    require_real_directory(directory, "soak report directory")?;
    let mut final_path = None;
    let mut pending = None;
    let mut entries = 0_u8;
    for entry in fs::read_dir(directory).map_err(|error| io("read soak report directory", error))? {
        let entry = entry.map_err(|error| io("read soak report entry", error))?;
        entries = entries
            .checked_add(1)
            .ok_or_else(|| corrupt("soak report namespace entry count overflows"))?;
        if entries > 2 {
            return Err(corrupt("soak report namespace has too many entries"));
        }
        let kind = entry
            .file_type()
            .map_err(|error| io("inspect soak report entry", error))?;
        if kind.is_symlink() || !kind.is_file() {
            return Err(corrupt("soak report namespace contains a non-file"));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| corrupt("soak report filename is not UTF-8"))?;
        if name == FINAL_REPORT_FILE {
            if final_path.replace(entry.path()).is_some() {
                return Err(corrupt("soak report namespace has duplicate final files"));
            }
        } else if let Some(digest) = parse_pending_name(&name) {
            if pending
                .replace(PendingReport {
                    path: entry.path(),
                    expected_digest: digest,
                })
                .is_some()
            {
                return Err(corrupt("soak report namespace has multiple pending files"));
            }
        } else {
            return Err(corrupt("soak report namespace contains an unknown entry"));
        }
    }
    Ok(ReportInventory {
        final_path,
        pending,
    })
}

pub(crate) fn read_report(path: &Path, context: &str) -> Result<VerifiedFinalReport> {
    let bytes = read_bounded(path, context)?;
    VerifiedFinalReport::decode(&bytes)
}

pub(crate) fn read_bounded(path: &Path, context: &str) -> Result<Vec<u8>> {
    require_real_file(path, context)?;
    let mut file = File::open(path).map_err(|error| io(context, error))?;
    let length = file.metadata().map_err(|error| io(context, error))?.len();
    if length == 0 || length > MAX_REPORT_BYTES as u64 {
        return Err(corrupt(format!("{context} length is invalid")));
    }
    let capacity = usize::try_from(length)
        .map_err(|_| corrupt(format!("{context} length exceeds this platform")))?;
    let mut bytes = Vec::with_capacity(capacity);
    (&mut file)
        .take(length)
        .read_to_end(&mut bytes)
        .map_err(|error| io(context, error))?;
    if bytes.len() != capacity {
        return Err(corrupt(format!("{context} was truncated while read")));
    }
    let mut trailing = [0_u8; 1];
    if file
        .read(&mut trailing)
        .map_err(|error| io(context, error))?
        != 0
    {
        return Err(corrupt(format!("{context} grew while read")));
    }
    Ok(bytes)
}

pub(crate) fn write_pending(
    directory: &Path,
    report: &VerifiedFinalReport,
) -> Result<PendingReport> {
    let path = directory.join(pending_name(report.digest()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| io("create soak pending report", error))?;
    file.write_all(report.bytes())
        .map_err(|error| io("write soak pending report", error))?;
    file.sync_all()
        .map_err(|error| io("sync soak pending report", error))?;
    let readback = read_bounded(&path, "soak pending report")?;
    if readback != report.bytes() {
        return Err(corrupt("soak pending report readback changed"));
    }
    Ok(PendingReport {
        path,
        expected_digest: report.digest(),
    })
}

pub(crate) fn install_pending(directory: &Path, pending: &PendingReport) -> Result<()> {
    let final_path = directory.join(FINAL_REPORT_FILE);
    fs::hard_link(&pending.path, &final_path)
        .map_err(|error| io("publish soak final report", error))?;
    sync_directory(directory)?;
    remove_pending(directory, pending)
}

pub(crate) fn remove_pending(directory: &Path, pending: &PendingReport) -> Result<()> {
    fs::remove_file(&pending.path).map_err(|error| io("remove soak pending report", error))?;
    sync_directory(directory)
}

pub(crate) fn ensure_digest(report: &VerifiedFinalReport, expected: [u8; 32]) -> Result<()> {
    if report.digest() != expected {
        return Err(corrupt(
            "soak pending report filename and content digest differ",
        ));
    }
    Ok(())
}

fn pending_name(digest: [u8; 32]) -> String {
    format!("{PENDING_PREFIX}{}{PENDING_SUFFIX}", encode_hex(&digest))
}

fn parse_pending_name(value: &str) -> Option<[u8; 32]> {
    let digest = value
        .strip_prefix(PENDING_PREFIX)?
        .strip_suffix(PENDING_SUFFIX)?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
    {
        return None;
    }
    let mut output = [0_u8; 32];
    for (slot, pair) in output
        .iter_mut()
        .zip(digest.as_bytes().as_chunks::<2>().0.iter())
    {
        *slot = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(output)
}

fn nibble(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[usize::from(byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    output
}
