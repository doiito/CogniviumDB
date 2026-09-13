#[cfg(any(test, feature = "fault-injection"))]
use crate::faults::FaultPoint;
use crate::faults::Hooks;
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::io::Write;

mod decoder;
mod header;

#[cfg(test)]
pub(crate) use decoder::recover;
#[cfg(test)]
pub(crate) use decoder::visit_unaccounted;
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
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    #[cfg(not(any(test, feature = "fault-injection")))]
    {
        write_vectored(writer, header, payload, governor, context)?;
    }
    #[cfg(any(test, feature = "fault-injection"))]
    {
        cognivium_resource_governor::stream_io::write_all(writer, &header[..7], governor, context)?;
        _hooks.hit(FaultPoint::HeaderPartial)?;
        cognivium_resource_governor::stream_io::write_all(writer, &header[7..], governor, context)?;
        _hooks.hit(FaultPoint::HeaderWritten)?;
        let middle = payload.len() / 2;
        cognivium_resource_governor::stream_io::write_all(
            writer,
            &payload[..middle],
            governor,
            context,
        )?;
        _hooks.hit(FaultPoint::PayloadPartial)?;
        cognivium_resource_governor::stream_io::write_all(
            writer,
            &payload[middle..],
            governor,
            context,
        )?;
        _hooks.hit(FaultPoint::PayloadWritten)?;
        cognivium_resource_governor::stream_io::write_all(writer, &MARKER, governor, context)?;
    }
    Ok(())
}

#[cfg(any(test, not(feature = "fault-injection")))]
pub(crate) fn write_vectored(
    writer: &mut impl Write,
    header: &[u8; HEADER_LEN],
    payload: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    use std::io::IoSlice;
    cognivium_resource_governor::stream_io::write_all_vectored(
        writer,
        &mut [
            IoSlice::new(header),
            IoSlice::new(payload),
            IoSlice::new(&MARKER),
        ],
        governor,
        context,
    )
}
