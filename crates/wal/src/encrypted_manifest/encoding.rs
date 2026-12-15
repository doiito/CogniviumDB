//! Emit canonical JSON within the plaintext reservation held by the caller.
use std::io::{self, Write};

use super::*;

enum Output {
    Bytes(Vec<u8>),
    Length(usize),
}

struct Encoder {
    output: Output,
    limit: usize,
}

impl Encoder {
    #[inline]
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        match &mut self.output {
            Output::Bytes(bytes) if data.len() <= bytes.capacity() - bytes.len() => {
                bytes.extend_from_slice(data);
                Ok(())
            }
            Output::Length(length) => {
                *length = length
                    .checked_add(data.len())
                    .filter(|&n| n <= self.limit)
                    .ok_or(io::ErrorKind::FileTooLarge)?;
                Ok(())
            }
            Output::Bytes(_) => self.grow(data),
        }
    }

    #[cold]
    fn grow(&mut self, data: &[u8]) -> io::Result<()> {
        let Output::Bytes(bytes) = &mut self.output else {
            unreachable!("only a retained buffer can grow");
        };
        let length = bytes.len();
        let required = length
            .checked_add(data.len())
            .filter(|&n| n <= self.limit)
            .ok_or(io::ErrorKind::FileTooLarge)?;
        // Reallocation may keep both buffers live while copying the prefix.
        let available = self.limit - bytes.capacity();
        if required <= available {
            let capacity = bytes
                .capacity()
                .saturating_mul(2)
                .max(128)
                .max(required)
                .min(available);
            bytes
                .try_reserve_exact(capacity - length)
                .map_err(|_| io::ErrorKind::OutOfMemory)?;
            bytes.extend_from_slice(data);
            return Ok(());
        }
        // Discard the prefix before acquiring a full, exact-size output buffer.
        self.output = Output::Length(required);
        Ok(())
    }
}

impl Write for Encoder {
    #[inline]
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.append(data)?;
        Ok(data.len())
    }
    #[inline]
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        self.append(data)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn allocation_error() -> StableError {
    StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted WAL manifest output allocation failed",
    )
}

impl EncryptedManifest {
    pub(crate) fn encode_plaintext(
        &self,
        config: &WalConfig,
        expected_database_id: [u8; 16],
        expected_security_domain: [u8; 16],
    ) -> Result<Vec<u8>> {
        self.validate(config, expected_database_id, expected_security_domain)?;
        let mut writer = Encoder {
            output: Output::Bytes(Vec::new()),
            limit: config.max_manifest_bytes,
        };
        serde_json::to_writer(&mut writer, self).map_err(|error| match error.io_error_kind() {
            Some(io::ErrorKind::FileTooLarge) => {
                limit("encrypted WAL manifest exceeds byte budget")
            }
            Some(io::ErrorKind::OutOfMemory) => allocation_error(),
            _ => corrupt("encrypted WAL manifest encoding failed"),
        })?;
        match writer.output {
            Output::Bytes(bytes) => Ok(bytes),
            Output::Length(length) => {
                let mut bytes = Vec::new();
                bytes
                    .try_reserve_exact(length)
                    .map_err(|_| allocation_error())?;
                bytes.resize(length, 0);
                let mut remaining = bytes.as_mut_slice();
                serde_json::to_writer(&mut remaining, self)
                    .map_err(|_| corrupt("encrypted WAL manifest changed during encoding"))?;
                if !remaining.is_empty() {
                    return Err(corrupt("encrypted WAL manifest changed during encoding"));
                }
                Ok(bytes)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_refuses_overflow_before_copy_and_counts_when_buffers_would_overlap_budget() {
        let mut writer = Encoder {
            output: Output::Bytes(Vec::new()),
            limit: 200,
        };
        writer.write_all(&[1; 100]).unwrap();
        assert!(
            matches!(&writer.output, Output::Bytes(v) if v.len() == 100 && v.capacity() == 128)
        );
        assert_eq!(
            writer.write_all(&[2; 101]).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(matches!(&writer.output, Output::Bytes(v) if v.as_slice() == [1; 100]));
        writer.write_all(&[2; 29]).unwrap();
        assert!(matches!(writer.output, Output::Length(129)));
        writer.write_all(&[3; 71]).unwrap();
        assert_eq!(
            writer.write_all(b"x").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(matches!(writer.output, Output::Length(200)));
    }
}
