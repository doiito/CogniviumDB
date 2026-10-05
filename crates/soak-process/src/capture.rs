use std::io::{self, ErrorKind, Read};

use cognivium_common::Result;
use cognivium_soak_certification::{
    SoakPlan, StderrEvidence, WINDOW_RECEIPT_BYTES, WindowReceipt, WindowRequest, WorkloadPlan,
};

const DRAIN_BUFFER_BYTES: usize = 8 * 1_024;
const MAX_DRAIN_ATTEMPTS: usize = 8;
const MAX_EVIDENCE_BYTES: u64 = 1_u64 << 50;

#[cfg(test)]
mod tests;

enum DrainStop {
    Yield,
    Eof,
    ReadError(ErrorKind),
}

/// The reader must be nonblocking. Always-ready pipes and EINTR both consume
/// quota so the supervisor can service the other pipe, child and deadline.
/// `observe` requests an early yield on the first capture-limit transition.
fn drain_available(reader: &mut impl Read, mut observe: impl FnMut(&[u8]) -> bool) -> DrainStop {
    let mut buffer = [0_u8; DRAIN_BUFFER_BYTES];
    for _ in 0..MAX_DRAIN_ATTEMPTS {
        match reader.read(&mut buffer) {
            Ok(0) => return DrainStop::Eof,
            Ok(read) => {
                if observe(&buffer[..read]) {
                    return DrainStop::Yield;
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => return DrainStop::Yield,
            Err(error) => return DrainStop::ReadError(error.kind()),
        }
    }
    DrainStop::Yield
}

#[derive(Debug)]
pub(crate) struct StdoutCapture {
    bytes: [u8; WINDOW_RECEIPT_BYTES],
    length: usize,
    trailing: bool,
    eof: bool,
    read_error: Option<ErrorKind>,
}

impl StdoutCapture {
    pub(crate) fn new() -> Self {
        Self {
            bytes: [0; WINDOW_RECEIPT_BYTES],
            length: 0,
            trailing: false,
            eof: false,
            read_error: None,
        }
    }

    pub(crate) fn drain(&mut self, reader: &mut impl Read) {
        if self.eof || self.read_error.is_some() {
            return;
        }
        match drain_available(reader, |bytes| {
            let was_trailing = self.trailing;
            let remaining = WINDOW_RECEIPT_BYTES.saturating_sub(self.length);
            let copied = remaining.min(bytes.len());
            self.bytes[self.length..self.length + copied].copy_from_slice(&bytes[..copied]);
            self.length += copied;
            self.trailing |= copied != bytes.len();
            self.trailing && !was_trailing
        }) {
            DrainStop::Yield => {}
            DrainStop::Eof => self.eof = true,
            DrainStop::ReadError(kind) => self.read_error = Some(kind),
        }
    }

    pub(crate) const fn eof(&self) -> bool {
        self.eof
    }

    pub(crate) const fn limit_exceeded(&self) -> bool {
        self.trailing
    }

    pub(crate) const fn is_exact(&self) -> bool {
        self.eof
            && self.read_error.is_none()
            && self.length == WINDOW_RECEIPT_BYTES
            && !self.trailing
    }

    pub(crate) const fn read_failed(&self) -> bool {
        self.read_error.is_some()
    }

    pub(crate) fn decode(
        &self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
    ) -> Result<WindowReceipt> {
        WindowReceipt::decode(plan, workload, request, &self.bytes)
    }
}

#[derive(Debug)]
pub(crate) struct StderrCapture {
    hasher: blake3::Hasher,
    captured_bytes: u64,
    observed_bytes: u64,
    maximum_bytes: u64,
    truncated: bool,
    eof: bool,
    read_error: Option<ErrorKind>,
}

impl StderrCapture {
    pub(crate) fn new(maximum_bytes: u64) -> Self {
        Self {
            hasher: blake3::Hasher::new(),
            captured_bytes: 0,
            observed_bytes: 0,
            maximum_bytes,
            truncated: false,
            eof: false,
            read_error: None,
        }
    }

    pub(crate) fn drain(&mut self, reader: &mut impl Read) {
        if self.eof || self.read_error.is_some() {
            return;
        }
        match drain_available(reader, |bytes| {
            let was_truncated = self.truncated;
            self.observe(bytes);
            self.truncated && !was_truncated
        }) {
            DrainStop::Yield => {}
            DrainStop::Eof => self.eof = true,
            DrainStop::ReadError(kind) => self.read_error = Some(kind),
        }
    }

    pub(crate) const fn eof(&self) -> bool {
        self.eof
    }

    pub(crate) const fn limit_exceeded(&self) -> bool {
        self.truncated
    }

    pub(crate) const fn read_failed(&self) -> bool {
        self.read_error.is_some()
    }

    pub(crate) fn evidence(&self) -> Result<StderrEvidence> {
        StderrEvidence::new(
            self.observed_bytes,
            *self.hasher.clone().finalize().as_bytes(),
            self.truncated,
        )
    }

    fn observe(&mut self, bytes: &[u8]) {
        let bytes_u64 = bytes.len() as u64;
        self.observed_bytes = self
            .observed_bytes
            .saturating_add(bytes_u64)
            .min(MAX_EVIDENCE_BYTES);
        let remaining = self.maximum_bytes.saturating_sub(self.captured_bytes);
        let captured = remaining.min(bytes_u64) as usize;
        self.hasher.update(&bytes[..captured]);
        self.captured_bytes += captured as u64;
        self.truncated |= captured != bytes.len();
    }
}

pub(crate) fn set_nonblocking(fd: &impl std::os::fd::AsFd) -> io::Result<()> {
    let flags = rustix::fs::fcntl_getfl(fd)?;
    Ok(rustix::fs::fcntl_setfl(
        fd,
        flags | rustix::fs::OFlags::NONBLOCK,
    )?)
}
