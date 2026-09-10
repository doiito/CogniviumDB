#[cfg(any(test, feature = "fault-injection"))]
use crate::faults::FaultPoint;
use crate::{faults::Hooks, model::io_error};
use cognivium_common::Result;
use std::io::Write;

mod decoder;
mod header;

#[cfg(test)]
pub(crate) use decoder::recover;
pub(crate) use decoder::{FrameContext, visit};
#[cfg(test)]
pub(crate) use header::MAX_FRAME_BYTES;
pub(crate) use header::{FrameVersion, HEADER_LEN, header};

pub(crate) const MARKER: [u8; 8] = *b"COMMIT!!";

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
