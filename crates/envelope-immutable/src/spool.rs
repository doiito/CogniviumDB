//! Recomputable, owned staging bytes; never a publishable immutable artifact.
use std::fmt;
use std::io::{self, Read, Seek, SeekFrom, Write};

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::{KeyProvider, ObjectIdentity, ObjectKind};

use crate::EncryptedSink;

/// Append-only encrypted scratch bytes, with a fixed admitted working set.
///
/// The caller supplies an empty, exclusively owned file and remains responsible
/// for physical capacity, namespace admission, I/O governance and file cleanup.
/// `maximum_writer_memory_bytes(max_logical_bytes, 0)` quotes this object's exact
/// parent memory charge. No plaintext temporary file or whole-spool buffer is used.
pub struct EncryptedAppendSpool<F: Read + Write + Seek> {
    sink: EncryptedSink<F>,
}

impl<F: Read + Write + Seek> EncryptedAppendSpool<F> {
    pub fn new(
        file: F,
        provider: &dyn KeyProvider,
        expected_key_id: &str,
        identity: ObjectIdentity,
        max_logical_bytes: u64,
        memory: &SharedMemoryBudget,
    ) -> io::Result<Self> {
        if identity.kind != ObjectKind::Scratch {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encrypted spool requires a Scratch identity",
            ));
        }
        Ok(Self {
            sink: EncryptedSink::new(
                file,
                provider,
                expected_key_id,
                identity,
                max_logical_bytes,
                memory,
            )?,
        })
    }

    pub fn len(&self) -> u64 {
        self.sink.logical_len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Appends all bytes, or fails closed with the underlying staging error.
    pub fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            // Write::write_all([]) would skip the sink's failed-state check.
            self.sink.write(bytes).map(|_| ())
        } else {
            self.sink.write_all(bytes)
        }
    }

    /// Consumes write permission and rewinds the same staging instance.
    ///
    /// This does not sync, finalize an immutable container, export a binding or
    /// make the temporary file recoverable. The returned owner retains the same
    /// keys, bounded buffers, parent memory charge and caller's file until drop.
    pub fn finish_writing(mut self) -> io::Result<EncryptedSpoolReader<F>> {
        self.sink.rewind()?;
        Ok(EncryptedSpoolReader { sink: self.sink })
    }
}

impl<F: Read + Write + Seek> fmt::Debug for EncryptedAppendSpool<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedAppendSpool")
            .field("logical_bytes", &self.len())
            .finish_non_exhaustive()
    }
}

/// Read-only access to the same owned, recomputable encrypted scratch instance.
///
/// Bytes already spilled to the supplied file are authenticated on readback.
/// Prefix and pending tail bytes remain in the original bounded zeroizing buffers.
/// This object cannot be used to publish or reopen an immutable artifact.
///
/// ```compile_fail,E0599
/// use std::io::{Cursor, Write};
/// use cognivium_envelope_immutable::EncryptedSpoolReader;
/// fn cannot_modify(mut reader: EncryptedSpoolReader<Cursor<Vec<u8>>>) {
///     reader.write_all(b"changed metadata").unwrap();
/// }
/// ```
pub struct EncryptedSpoolReader<F: Read + Write + Seek> {
    sink: EncryptedSink<F>,
}

impl<F: Read + Write + Seek> EncryptedSpoolReader<F> {
    pub fn len(&self) -> u64 {
        self.sink.logical_len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<F: Read + Write + Seek> Read for EncryptedSpoolReader<F> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.sink.read(bytes)
    }
}

impl<F: Read + Write + Seek> Seek for EncryptedSpoolReader<F> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.sink.seek(position)
    }
}

impl<F: Read + Write + Seek> fmt::Debug for EncryptedSpoolReader<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedSpoolReader")
            .field("logical_bytes", &self.len())
            .finish_non_exhaustive()
    }
}
