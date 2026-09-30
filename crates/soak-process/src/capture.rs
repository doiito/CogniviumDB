use std::io::{self, ErrorKind, Read};

use cognivium_common::Result;
use cognivium_soak_certification::{
    SoakPlan, StderrEvidence, WINDOW_RECEIPT_BYTES, WindowReceipt, WindowRequest, WorkloadPlan,
};

const DRAIN_BUFFER_BYTES: usize = 8 * 1_024;
const MAX_EVIDENCE_BYTES: u64 = 1_u64 << 50;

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
        let mut buffer = [0_u8; DRAIN_BUFFER_BYTES];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => {
                    self.eof = true;
                    return;
                }
                Ok(read) => {
                    let remaining = WINDOW_RECEIPT_BYTES.saturating_sub(self.length);
                    let copied = remaining.min(read);
                    self.bytes[self.length..self.length + copied]
                        .copy_from_slice(&buffer[..copied]);
                    self.length += copied;
                    self.trailing |= copied != read;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == ErrorKind::WouldBlock => return,
                Err(error) => {
                    self.read_error = Some(error.kind());
                    return;
                }
            }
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
        let mut buffer = [0_u8; DRAIN_BUFFER_BYTES];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => {
                    self.eof = true;
                    return;
                }
                Ok(read) => self.observe(&buffer[..read]),
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == ErrorKind::WouldBlock => return,
                Err(error) => {
                    self.read_error = Some(error.kind());
                    return;
                }
            }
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
