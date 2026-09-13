use super::{
    MARKER,
    header::{self, FrameVersion, HEADER_LEN, LEGACY_HEADER_LEN},
};
use crate::{
    RecoveredFrame,
    model::{corrupt, io_error},
};
use cognivium_common::{Result, StableError, checksum};
use std::io::Read;

#[derive(Debug, Clone, Copy)]
pub(crate) struct FrameContext {
    pub segment_id: u64,
    pub version: FrameVersion,
    pub first_commit_seq: u64,
}

#[cfg(test)]
pub(crate) fn recover(
    reader: &mut impl Read,
    context: FrameContext,
    file_len: u64,
    allow_tail: bool,
) -> Result<(Vec<RecoveredFrame>, u64)> {
    let memory = crate::WalRecoveryMemory::standalone(crate::DEFAULT_RECOVERY_MEMORY_HARD_BYTES);
    let mut frames = Vec::new();
    let (_, valid_len) = visit(
        reader,
        context,
        file_len,
        allow_tail,
        &memory,
        &mut |frame| {
            frames.push(frame);
            Ok(())
        },
    )?;
    Ok((frames, valid_len))
}

pub(crate) fn visit(
    reader: &mut impl Read,
    context: FrameContext,
    file_len: u64,
    allow_tail: bool,
    memory: &crate::WalRecoveryMemory,
    visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<(u64, u64)> {
    visit_inner(reader, context, file_len, allow_tail, Some(memory), visitor)
}

#[cfg(test)]
pub(crate) fn visit_unaccounted(
    reader: &mut impl Read,
    context: FrameContext,
    file_len: u64,
    allow_tail: bool,
    visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<(u64, u64)> {
    visit_inner(reader, context, file_len, allow_tail, None, visitor)
}

fn visit_inner(
    reader: &mut impl Read,
    context: FrameContext,
    file_len: u64,
    allow_tail: bool,
    memory: Option<&crate::WalRecoveryMemory>,
    visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<(u64, u64)> {
    if context.first_commit_seq == 0 {
        return Err(corrupt("zero WAL first commit sequence"));
    }
    let mut frames = 0_u64;
    let mut offset = 0_u64;
    let corruption = |offset, reason| {
        corrupt(format!(
            "segment {} byte {offset}: {reason}",
            context.segment_id
        ))
    };
    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < LEGACY_HEADER_LEN as u64 {
            if allow_tail {
                break;
            }
            return Err(corruption(offset, "incomplete header"));
        }
        let mut bytes = [0; HEADER_LEN];
        reader
            .read_exact(&mut bytes[..LEGACY_HEADER_LEN])
            .map_err(io_error)?;
        let header_len = context.version.header_len();
        if remaining < header_len as u64 {
            header::validate_prefix(&bytes, context.version)?;
            if allow_tail {
                break;
            }
            return Err(corruption(offset, "incomplete header"));
        }
        reader
            .read_exact(&mut bytes[LEGACY_HEADER_LEN..header_len])
            .map_err(io_error)?;
        let commit_seq = context
            .first_commit_seq
            .checked_add(frames)
            .ok_or_else(|| corruption(offset, "commit sequence overflow"))?;
        let decoded = header::decode(&bytes, context.version, commit_seq)?;
        let frame_len = header_len as u64 + decoded.length + MARKER.len() as u64;
        if remaining < frame_len {
            if allow_tail && context.version == FrameVersion::Checksummed {
                break;
            }
            if allow_tail {
                return Err(StableError::new(
                    "WAL_LEGACY_TAIL_AMBIGUOUS",
                    format!(
                        "segment {} byte {offset}: legacy payload tail cannot distinguish incomplete write from length corruption; preserve evidence and restore a verified backup",
                        context.segment_id
                    ),
                ));
            }
            return Err(corruption(offset, "incomplete frame"));
        }
        let payload_len =
            usize::try_from(decoded.length).map_err(|_| corruption(offset, "length overflow"))?;
        let reservation = memory
            .map(|memory| memory.reserve_frame(payload_len))
            .transpose()?;
        let mut payload = Vec::new();
        payload.try_reserve_exact(payload_len).map_err(|_| {
            memory.map_or_else(
                || StableError {
                    code: "MEMORY_ALLOCATION_FAILED".into(),
                    message: "WAL recovery payload allocation failed".into(),
                    retryable: true,
                },
                crate::WalRecoveryMemory::allocation_failed,
            )
        })?;
        payload.resize(payload_len, 0);
        reader.read_exact(&mut payload).map_err(io_error)?;
        let mut marker = [0; MARKER.len()];
        reader.read_exact(&mut marker).map_err(io_error)?;
        if marker != MARKER {
            return Err(corruption(offset, "missing commit marker"));
        }
        if checksum::hash(&payload) != decoded.payload_crc {
            return Err(corruption(offset, "payload checksum mismatch"));
        }
        visitor(RecoveredFrame {
            segment_id: context.segment_id,
            offset,
            payload,
            format_version: context.version as u16,
            commit_seq,
            _memory: reservation,
        })?;
        if let Some(memory) = memory {
            memory.delivered();
        }
        frames = frames
            .checked_add(1)
            .ok_or_else(|| corruption(offset, "frame count overflow"))?;
        offset += frame_len;
    }
    Ok((frames, offset))
}
