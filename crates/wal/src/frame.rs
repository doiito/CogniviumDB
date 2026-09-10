#[cfg(any(test, feature = "fault-injection"))]
use crate::faults::FaultPoint;
use crate::{
    RecoveredFrame,
    faults::Hooks,
    model::{corrupt, io_error},
};
use cognivium_common::{Result, StableError};
use std::io::{Read, Write};

pub(crate) const HEADER_LEN: usize = 20;
pub(crate) const MARKER: [u8; 8] = *b"COMMIT!!";
pub(crate) const MAX_FRAME_BYTES: u64 = 64 * 1024 * 1024;
const MAGIC: [u8; 4] = *b"CGWL";

pub(crate) fn header(payload: &[u8]) -> Result<[u8; HEADER_LEN]> {
    if payload.len() as u64 > MAX_FRAME_BYTES {
        return Err(StableError::new(
            "FRAME_TOO_LARGE",
            "WAL frame exceeds 64 MiB",
        ));
    }
    let mut header = [0; HEADER_LEN];
    header[..4].copy_from_slice(&MAGIC);
    header[4..6].copy_from_slice(&1_u16.to_le_bytes());
    header[8..16].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    header[16..20].copy_from_slice(&cognivium_common::checksum::hash(payload).to_le_bytes());
    Ok(header)
}

pub(crate) fn write(
    writer: &mut impl Write,
    header: &[u8; HEADER_LEN],
    payload: &[u8],
    _hooks: &Hooks,
) -> Result<()> {
    #[cfg(not(any(test, feature = "fault-injection")))]
    {
        write_vectored(writer, header, payload)?;
    }
    #[cfg(any(test, feature = "fault-injection"))]
    {
        writer.write_all(&header[..7]).map_err(io_error)?;
        _hooks.hit(FaultPoint::HeaderPartial)?;
        writer.write_all(&header[7..]).map_err(io_error)?;
        _hooks.hit(FaultPoint::HeaderWritten)?;
        let middle = payload.len() / 2;
        writer.write_all(&payload[..middle]).map_err(io_error)?;
        _hooks.hit(FaultPoint::PayloadPartial)?;
        writer.write_all(&payload[middle..]).map_err(io_error)?;
        _hooks.hit(FaultPoint::PayloadWritten)?;
        writer.write_all(&MARKER).map_err(io_error)?;
    }
    Ok(())
}

#[cfg(any(test, not(feature = "fault-injection")))]
pub(crate) fn write_vectored(
    writer: &mut impl Write,
    header: &[u8; HEADER_LEN],
    payload: &[u8],
) -> Result<()> {
    use std::io::IoSlice;
    cognivium_common::stream_io::write_all_vectored(
        writer,
        &mut [
            IoSlice::new(header),
            IoSlice::new(payload),
            IoSlice::new(&MARKER),
        ],
    )
    .map_err(io_error)
}

pub(crate) fn recover(
    reader: &mut impl Read,
    segment_id: u64,
    file_len: u64,
    allow_tail: bool,
) -> Result<(Vec<RecoveredFrame>, u64)> {
    let mut frames = Vec::new();
    let mut offset = 0_u64;
    let corruption =
        |offset, reason| corrupt(format!("segment {segment_id} byte {offset}: {reason}"));
    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < HEADER_LEN as u64 {
            if allow_tail {
                break;
            }
            return Err(corruption(offset, "incomplete header"));
        }
        let mut header = [0; HEADER_LEN];
        reader.read_exact(&mut header).map_err(io_error)?;
        if header[..4] != MAGIC || header[4..6] != 1_u16.to_le_bytes() || header[6..8] != [0; 2] {
            return Err(corruption(
                offset,
                "invalid magic, version or reserved flags",
            ));
        }
        let length = u64::from_le_bytes(header[8..16].try_into().expect("fixed slice"));
        let crc = u32::from_le_bytes(header[16..20].try_into().expect("fixed slice"));
        if length > MAX_FRAME_BYTES {
            return Err(corruption(offset, "frame exceeds limit"));
        }
        let frame_len = HEADER_LEN as u64 + length + MARKER.len() as u64;
        if remaining < frame_len {
            if allow_tail {
                break;
            }
            return Err(corruption(offset, "incomplete frame"));
        }
        let mut payload =
            vec![0; usize::try_from(length).map_err(|_| corruption(offset, "length overflow"))?];
        reader.read_exact(&mut payload).map_err(io_error)?;
        let mut marker = [0; MARKER.len()];
        reader.read_exact(&mut marker).map_err(io_error)?;
        if marker != MARKER {
            return Err(corruption(offset, "missing commit marker"));
        }
        if cognivium_common::checksum::hash(&payload) != crc {
            return Err(corruption(offset, "checksum mismatch"));
        }
        frames.push(RecoveredFrame {
            segment_id,
            offset,
            payload,
        });
        offset += frame_len;
    }
    Ok((frames, offset))
}
