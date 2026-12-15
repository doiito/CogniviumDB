//! One charged sequential window; only the current record can alias Data reads.
use std::io;
use std::ops::Range;
use std::sync::Mutex;

use cognivium_common::{MemoryReservation, Result};

use super::wire::{Record, corrupt};
use super::{METADATA_DOMAIN, MetadataTailReadOptions, RECORD_HEADER_BYTES};
use crate::read_memory::ReadMemoryPool;
use crate::source::ByteSource;

const GROUP_FOOTER_BYTES: usize = 56;

pub(super) struct MetadataStream<'a> {
    source: &'a dyn ByteSource,
    range: Range<u64>,
    state: Mutex<State<'a>>,
    options: MetadataTailReadOptions,
}

struct State<'a> {
    backing: Backing<'a>,
    base: u64,
    valid: usize,
    next: u64,
    root: blake3::Hasher,
    failed: bool,
}

enum Backing<'a> {
    Resident(&'a [u8]),
    Buffered {
        bytes: Vec<u8>,
        _reservation: MemoryReservation,
    },
}

impl<'a> Backing<'a> {
    fn new(
        source: &'a dyn ByteSource,
        range: &Range<u64>,
        memory: &ReadMemoryPool,
        options: MetadataTailReadOptions,
    ) -> Result<Self> {
        let length = usize::try_from(range.end - range.start)
            .map_err(|_| super::limit("metadata stream exceeds address space"))?;
        if let Some(bytes) = source.resident_slice(range.start, length) {
            if bytes.len() != length {
                return Err(corrupt("metadata stream resident range has invalid length"));
            }
            return Ok(Self::Resident(bytes));
        }
        let length = length.min(options.capacity());
        let reservation = memory.reserve_source(length)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|_| super::limit("metadata stream allocation failed"))?;
        if bytes.capacity() != length {
            return Err(super::limit(
                "metadata stream capacity differs from admission",
            ));
        }
        bytes.resize(length, 0);
        Ok(Self::Buffered {
            bytes,
            _reservation: reservation,
        })
    }

    fn window(&self, range_start: u64, base: u64, valid: usize) -> &[u8] {
        match self {
            Self::Resident(bytes) => {
                let begin = (base - range_start) as usize;
                &bytes[begin..begin + valid]
            }
            Self::Buffered { bytes, .. } => &bytes[..valid],
        }
    }
}

pub(super) struct ScanBuffer<'a> {
    backing: Backing<'a>,
    options: MetadataTailReadOptions,
}

impl ScanBuffer<'_> {
    pub fn visit(
        &mut self,
        source: &dyn ByteSource,
        range: Range<u64>,
        mut visit: impl FnMut(&[u8]),
    ) -> Result<()> {
        match &mut self.backing {
            Backing::Resident(bytes) => {
                if range.end.checked_sub(range.start) != Some(bytes.len() as u64) {
                    return Err(corrupt("resident metadata scan range has invalid length"));
                }
                visit(bytes);
            }
            Backing::Buffered { bytes, .. } => {
                let mut at = range.start;
                while at < range.end {
                    let count = self.options.read_bytes(at, range.end)?.min(bytes.len());
                    source
                        .read_exact_at(at, &mut bytes[..count])
                        .map_err(|error| {
                            crate::source::columnar_source_error(crate::source::source_io_error(
                                error,
                            ))
                        })?;
                    visit(&bytes[..count]);
                    at += count as u64;
                }
            }
        }
        Ok(())
    }
}

impl<'a> MetadataStream<'a> {
    pub fn new(
        source: &'a dyn ByteSource,
        range: Range<u64>,
        header: &[u8],
        memory: &ReadMemoryPool,
        options: MetadataTailReadOptions,
    ) -> Result<Self> {
        range
            .end
            .checked_sub(range.start)
            .filter(|length| *length != 0)
            .ok_or_else(|| corrupt("metadata stream range is empty or invalid"))?;
        if range.end > source.len() {
            return Err(corrupt("metadata stream exceeds source"));
        }
        let backing = Backing::new(source, &range, memory, options)?;
        let mut root = blake3::Hasher::new();
        root.update(METADATA_DOMAIN);
        root.update(header);
        Ok(Self {
            source,
            state: Mutex::new(State {
                backing,
                base: range.start,
                valid: 0,
                next: range.start,
                root,
                failed: false,
            }),
            range,
            options,
        })
    }

    fn visit(
        &self,
        offset: u64,
        length: usize,
        mut visit: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if offset < self.range.start
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > self.range.end)
        {
            return Err(io::Error::other(corrupt(
                "metadata stream request is outside metadata",
            )));
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other(corrupt("metadata stream lock is poisoned")))?;
        if state.failed {
            return Err(io::Error::other(corrupt(
                "metadata stream is closed after failure",
            )));
        }
        let result = (|| {
            let mut cursor = offset;
            let mut remaining = length;
            while remaining != 0 {
                if cursor < state.base {
                    return Err(io::Error::other(corrupt(
                        "metadata stream cannot reread an evicted window",
                    )));
                }
                if cursor >= state.base + state.valid as u64 {
                    if cursor != state.next {
                        return Err(io::Error::other(corrupt(
                            "metadata stream cannot skip unvalidated bytes",
                        )));
                    }
                    let count = self
                        .options
                        .read_bytes(state.next, self.range.end)
                        .map_err(io::Error::other)?;
                    let at = state.next;
                    if let Backing::Buffered { bytes, .. } = &mut state.backing {
                        self.source.read_exact_at(at, &mut bytes[..count])?;
                    }
                    let State { root, backing, .. } = &mut *state;
                    root.update(backing.window(self.range.start, at, count));
                    state.base = at;
                    state.valid = count;
                    state.next += count as u64;
                }
                let begin = (cursor - state.base) as usize;
                let count = remaining.min(state.valid - begin);
                let bytes = state
                    .backing
                    .window(self.range.start, state.base, state.valid);
                visit(&bytes[begin..begin + count])?;
                cursor += count as u64;
                remaining -= count;
            }
            Ok(())
        })();
        if result.is_err() {
            state.failed = true;
        }
        result
    }

    pub fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let mut written = 0;
        self.visit(offset, output.len(), |bytes| {
            output[written..written + bytes.len()].copy_from_slice(bytes);
            written += bytes.len();
            Ok(())
        })
    }

    pub fn compare(&self, offset: u64, expected: &[u8]) -> io::Result<()> {
        let mut compared = 0;
        self.visit(offset, expected.len(), |bytes| {
            if bytes != &expected[compared..compared + bytes.len()] {
                return Err(io::Error::other(corrupt("metadata copy differs from Data")));
            }
            compared += bytes.len();
            Ok(())
        })
    }

    pub fn finish(self) -> Result<([u8; 32], ScanBuffer<'a>)> {
        let state = self
            .state
            .into_inner()
            .map_err(|_| corrupt("metadata stream lock is poisoned"))?;
        if state.failed || state.next != self.range.end {
            return Err(corrupt("metadata stream did not cover all metadata"));
        }
        Ok((
            *state.root.finalize().as_bytes(),
            ScanBuffer {
                backing: state.backing,
                options: self.options,
            },
        ))
    }
}

#[derive(Debug)]
struct Span {
    data: Range<u64>,
    metadata: u64,
}

pub(super) struct RecordSource<'a, 'source> {
    stream: &'a MetadataStream<'source>,
    source_length: u64,
    spans: [Span; 3],
}

impl std::fmt::Debug for RecordSource<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataRecordSource")
            .field("spans", &self.spans)
            .finish()
    }
}

impl<'a, 'source> RecordSource<'a, 'source> {
    pub fn new(
        stream: &'a MetadataStream<'source>,
        region_start: u64,
        record_at: u64,
        record: &Record,
    ) -> Result<Self> {
        fn plus(start: u64, length: usize) -> Result<u64> {
            start
                .checked_add(
                    u64::try_from(length).map_err(|_| corrupt("metadata span exceeds u64"))?,
                )
                .ok_or_else(|| corrupt("metadata span offset overflows"))
        }
        let data = plus(region_start, record.data_offset)?;
        let prefix = plus(record_at, RECORD_HEADER_BYTES)?;
        let membership = plus(prefix, record.prefix_bytes)?;
        let footer = plus(membership, record.membership_bytes)?;
        let group_footer = record
            .block_bytes
            .checked_sub(GROUP_FOOTER_BYTES)
            .ok_or_else(|| corrupt("metadata group footer is truncated"))?;
        let spans = [
            Span {
                data: data..plus(data, record.prefix_bytes)?,
                metadata: prefix,
            },
            Span {
                data: plus(data, record.membership_offset)?
                    ..plus(
                        plus(data, record.membership_offset)?,
                        record.membership_bytes,
                    )?,
                metadata: membership,
            },
            Span {
                data: plus(data, group_footer)?..plus(data, record.block_bytes)?,
                metadata: footer,
            },
        ];
        Ok(Self {
            stream,
            source_length: stream.source.len(),
            spans,
        })
    }
}

impl ByteSource for RecordSource<'_, '_> {
    fn len(&self) -> u64 {
        self.source_length
    }

    fn read_exact_at(&self, mut offset: u64, mut output: &mut [u8]) -> io::Result<()> {
        if offset
            .checked_add(output.len() as u64)
            .is_none_or(|end| end > self.source_length)
        {
            return Err(io::Error::other(corrupt(
                "metadata alias request exceeds source",
            )));
        }
        while !output.is_empty() {
            let span = self
                .spans
                .iter()
                .find(|span| span.data.contains(&offset))
                .ok_or_else(|| {
                    io::Error::other(corrupt(
                        "metadata parser requested uncopied Data or payload",
                    ))
                })?;
            let count = (span.data.end - offset).min(output.len() as u64) as usize;
            let physical = span
                .metadata
                .checked_add(offset - span.data.start)
                .ok_or_else(|| io::Error::other(corrupt("metadata alias address overflows")))?;
            self.stream.read_exact_at(physical, &mut output[..count])?;
            offset += count as u64;
            output = &mut output[count..];
        }
        Ok(())
    }
}
