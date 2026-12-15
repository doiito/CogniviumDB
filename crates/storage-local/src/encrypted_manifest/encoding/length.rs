//! Count the original wire without allocating a plaintext payload.
use super::*;

struct Length {
    bytes: usize,
    limit: usize,
    refused: bool,
}

impl Write for Length {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(total) = self
            .bytes
            .checked_add(bytes.len())
            .filter(|&n| n <= self.limit)
        else {
            self.refused = true;
            return Err(io::ErrorKind::InvalidData.into());
        };
        self.bytes = total;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(in crate::encrypted_manifest) fn encoded_len(
    model: &EncryptedManifest,
    limit: usize,
) -> Result<usize> {
    let mut output = Length {
        bytes: 0,
        limit,
        refused: false,
    };
    serde_json::to_writer(&mut output, model).map_err(|_| {
        if output.refused {
            super::super::limit("encrypted Storage manifest exceeds byte budget")
        } else {
            super::super::corrupt("encrypted Storage manifest encoding failed")
        }
    })?;
    Ok(output.bytes)
}
