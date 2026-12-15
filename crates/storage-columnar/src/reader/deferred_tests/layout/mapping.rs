//! Test-only byte transposition. This is not a persistent format or trust proof.
use std::io::{self, ErrorKind};
use std::ops::Range;

#[derive(Debug)]
struct Span {
    logical: Range<u64>,
    physical: u64,
    metadata: bool,
}

#[derive(Debug)]
pub(super) struct Plan {
    pub length: u64,
    pub metadata_start: u64,
    spans: Vec<Span>,
}

pub(super) struct Piece {
    pub logical: u64,
    pub physical: u64,
    pub length: usize,
    pub metadata: bool,
}

fn invalid() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "experimental layout range is invalid",
    )
}

impl Plan {
    pub fn from_reads(length: u64, reads: &[(u64, usize)]) -> io::Result<Self> {
        let mut ranges = Vec::<Range<u64>>::new();
        for &(start, count) in reads {
            let end = start
                .checked_add(u64::try_from(count).map_err(|_| invalid())?)
                .filter(|end| *end <= length)
                .ok_or_else(invalid)?;
            if start != end {
                ranges.push(start..end);
            }
        }
        ranges.sort_unstable_by_key(|range| range.start);
        let mut merged = Vec::<Range<u64>>::new();
        for range in ranges {
            if let Some(last) = merged.last_mut()
                && range.start <= last.end
            {
                last.end = last.end.max(range.end);
            } else {
                merged.push(range);
            }
        }
        let mut spans = Vec::new();
        let mut logical = 0;
        let mut physical = 0u64;
        for range in &merged {
            if logical < range.start {
                spans.push(Span {
                    logical: logical..range.start,
                    physical,
                    metadata: false,
                });
                physical = physical
                    .checked_add(range.start - logical)
                    .ok_or_else(invalid)?;
            }
            logical = range.end;
        }
        if logical < length {
            spans.push(Span {
                logical: logical..length,
                physical,
                metadata: false,
            });
            physical = physical.checked_add(length - logical).ok_or_else(invalid)?;
        }
        let metadata_start = physical;
        for range in merged {
            let count = range.end - range.start;
            spans.push(Span {
                logical: range,
                physical,
                metadata: true,
            });
            physical = physical.checked_add(count).ok_or_else(invalid)?;
        }
        if physical != length {
            return Err(invalid());
        }
        spans.sort_unstable_by_key(|span| span.logical.start);
        Ok(Self {
            length,
            metadata_start,
            spans,
        })
    }

    pub fn visit(
        &self,
        start: u64,
        count: usize,
        mut accept: impl FnMut(Piece) -> io::Result<()>,
    ) -> io::Result<()> {
        let end = start
            .checked_add(u64::try_from(count).map_err(|_| invalid())?)
            .filter(|end| *end <= self.length)
            .ok_or_else(invalid)?;
        let mut cursor = start;
        let mut index = self.spans.partition_point(|span| span.logical.end <= start);
        while cursor < end {
            let span = self.spans.get(index).ok_or_else(invalid)?;
            if cursor < span.logical.start {
                return Err(invalid());
            }
            let next = span.logical.end.min(end);
            accept(Piece {
                logical: cursor,
                physical: span
                    .physical
                    .checked_add(cursor - span.logical.start)
                    .ok_or_else(invalid)?,
                length: usize::try_from(next - cursor).map_err(|_| invalid())?,
                metadata: span.metadata,
            })?;
            cursor = next;
            index += 1;
        }
        Ok(())
    }

    pub fn transpose(&self, original: &[u8]) -> Vec<u8> {
        assert_eq!(original.len() as u64, self.length);
        let mut physical = vec![0; original.len()];
        for span in &self.spans {
            let start = span.physical as usize;
            let logical = span.logical.start as usize..span.logical.end as usize;
            physical[start..start + logical.len()].copy_from_slice(&original[logical]);
        }
        physical
    }
}
