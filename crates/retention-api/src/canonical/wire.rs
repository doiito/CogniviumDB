use cognivium_common::{Result, StableError};

use super::corrupt;

pub fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_be_bytes());
}

pub fn overwrite_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    let end = offset
        .checked_add(4)
        .ok_or_else(|| corrupt("u32 patch offset overflow"))?;
    output
        .get_mut(offset..end)
        .ok_or_else(|| corrupt("u32 patch is outside its buffer"))?
        .copy_from_slice(&value.to_be_bytes());
    Ok(())
}

pub fn put_i64_ordered(output: &mut Vec<u8>, value: i64) {
    put_u64(output, (value as u64) ^ (1_u64 << 63));
}

pub fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    let length = u32::try_from(value.len()).map_err(|_| corrupt("string length exceeds u32"))?;
    put_u32(output, length);
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

pub fn put_ordered_segment(output: &mut Vec<u8>, value: &str) {
    for byte in value.bytes() {
        if byte == 0 {
            output.extend_from_slice(&[0, 0xff]);
        } else {
            output.push(byte);
        }
    }
    output.extend_from_slice(&[0, 0]);
}

pub struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl std::fmt::Debug for Reader<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Reader")
            .field("length", &self.bytes.len())
            .field("position", &self.position)
            .finish_non_exhaustive()
    }
}

impl<'a> Reader<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    pub fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt("format offset overflow"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("format is truncated"))?;
        self.position = end;
        Ok(value)
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(array(self.take(2)?)?))
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(array(self.take(4)?)?))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(array(self.take(8)?)?))
    }

    pub fn i64_ordered(&mut self) -> Result<i64> {
        Ok((self.u64()? ^ (1_u64 << 63)) as i64)
    }

    pub fn string(&mut self, maximum: usize) -> Result<String> {
        let length = usize::try_from(self.u32()?)
            .map_err(|_| corrupt("string length does not fit the platform"))?;
        if length > maximum {
            return Err(corrupt("string exceeds its format limit"));
        }
        String::from_utf8(self.take(length)?.to_vec())
            .map_err(|_| corrupt("string is not valid UTF-8"))
    }

    pub fn ordered_segment(&mut self, maximum: usize) -> Result<String> {
        let mut output = Vec::new();
        loop {
            let byte = self.u8()?;
            if byte != 0 {
                output.push(byte);
            } else {
                match self.u8()? {
                    0 => break,
                    0xff => output.push(0),
                    _ => return Err(corrupt("ordered string escape is not canonical")),
                }
            }
            if output.len() > maximum {
                return Err(corrupt("ordered string exceeds its format limit"));
            }
        }
        String::from_utf8(output).map_err(|_| corrupt("ordered string is not valid UTF-8"))
    }

    pub fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt("format has trailing bytes"))
        }
    }
}

fn array<const N: usize>(bytes: &[u8]) -> Result<[u8; N]> {
    bytes
        .try_into()
        .map_err(|_| StableError::new("PAGED_RETENTION_CORRUPT", "integer width is invalid"))
}
