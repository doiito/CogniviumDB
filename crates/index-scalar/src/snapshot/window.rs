//! Sequential verification borrows one contiguous record body at a time.
use super::{ArtifactRangeFile, Result, corrupt, limit, read_exact};

pub(super) struct PayloadWindow<'a> {
    file: &'a ArtifactRangeFile,
    end: u64,
    next: u64,
    bytes: Vec<u8>,
    start: usize,
    valid: usize,
}

impl<'a> PayloadWindow<'a> {
    pub(super) fn new(
        file: &'a ArtifactRangeFile,
        begin: u64,
        end: u64,
        maximum_record: u32,
    ) -> Result<Self> {
        let payload = end
            .checked_sub(begin)
            .ok_or_else(|| corrupt("scalar payload bounds are inverted"))?;
        let capacity = usize::try_from(payload.min(u64::from(maximum_record)))
            .map_err(|_| limit("scalar payload window exceeds address space"))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(capacity)
            .map_err(|_| limit("scalar snapshot record allocation failed"))?;
        bytes.resize(capacity, 0);
        Ok(Self {
            file,
            end,
            next: begin,
            bytes,
            start: 0,
            valid: 0,
        })
    }

    fn ensure(&mut self, required: usize) -> Result<()> {
        let buffered = self.valid - self.start;
        if buffered >= required {
            return Ok(());
        }
        let free = self.bytes.len() - buffered;
        let count = (self.end - self.next).min(free as u64) as usize;
        if required > buffered + count {
            return Err(corrupt("scalar snapshot frame is truncated"));
        }
        self.bytes.copy_within(self.start..self.valid, 0);
        read_exact(
            &self.file.source,
            self.next,
            &mut self.bytes[buffered..buffered + count],
        )?;
        self.next += count as u64;
        self.start = 0;
        self.valid = buffered + count;
        Ok(())
    }

    pub(super) fn length_bytes(&mut self) -> Result<[u8; 4]> {
        self.ensure(4)?;
        let mut length = [0; 4];
        length.copy_from_slice(&self.bytes[self.start..self.start + 4]);
        self.start += 4;
        Ok(length)
    }

    pub(super) fn body_and_crc(&mut self, length: usize) -> Result<(&[u8], [u8; 4])> {
        if length > self.bytes.len() {
            return Err(corrupt("scalar snapshot record exceeds its window"));
        }
        let needed = length
            .checked_add(4)
            .ok_or_else(|| corrupt("scalar snapshot frame overflows"))?;
        self.ensure(needed.min(self.bytes.len()))?;
        let start = self.start;
        let body_end = start + length;
        let present = (self.valid - body_end).min(4);
        let mut crc = [0; 4];
        self.start = body_end + present;
        crc[..present].copy_from_slice(&self.bytes[body_end..self.start]);
        if present < 4 {
            // A maximum-size body may occupy the entire window. Keep its
            // contents live until the CRC has been read and verified.
            let missing = (4 - present) as u64;
            if missing > self.end - self.next {
                return Err(corrupt("scalar snapshot checksum is truncated"));
            }
            read_exact(&self.file.source, self.next, &mut crc[present..])?;
            self.next += missing;
        }
        Ok((&self.bytes[start..body_end], crc))
    }
}
