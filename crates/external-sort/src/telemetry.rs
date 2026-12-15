use std::io::{self, IoSlice, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

use cognivium_common::{Result, StableError};
use serde::Serialize;

use crate::ExternalSortCodecStats;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ExternalSortIoStats {
    pub codec: ExternalSortCodecStats,
    pub data_read_calls: u64,
    pub data_read_bytes: u64,
    pub data_write_calls: u64,
    pub data_write_bytes: u64,
    pub seek_calls: u64,
    pub flush_calls: u64,
    pub metadata_calls: u64,
    pub file_sync_calls: u64,
    /// Completed run flushes whose plan explicitly permits restart rebuild.
    pub recomputable_run_sync_skips: u64,
    pub directory_sync_calls: u64,
    pub workspaces_created: u64,
    pub workspaces_removed: u64,
    /// Completed common cleanup parent fsyncs, not logical sync attempts.
    pub workspace_parent_syncs_completed: u64,
    pub owner_markers_installed: u64,
    pub runs_created: u64,
    pub runs_verified: u64,
    pub runs_removed: u64,
    pub peak_live_run_files: u32,
    pub peak_live_run_bytes: u64,
}

#[derive(Debug, Default)]
struct Accumulator {
    stats: ExternalSortIoStats,
    overflowed: bool,
}

/// Operation-scoped logical I/O evidence. A snapshot is final only after all
/// sorter outputs and iterators that share this capability have been dropped.
#[derive(Debug, Clone)]
pub struct ExternalSortIoTelemetry(Arc<Mutex<Accumulator>>);

impl ExternalSortIoTelemetry {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(Accumulator::default())))
    }

    pub fn snapshot(&self) -> Result<ExternalSortIoStats> {
        let accumulator = self
            .0
            .lock()
            .map_err(|_| telemetry_error("external sort I/O telemetry lock is poisoned"))?;
        if accumulator.overflowed {
            return Err(telemetry_error(
                "external sort I/O telemetry arithmetic overflowed",
            ));
        }
        Ok(accumulator.stats)
    }

    pub(crate) fn metadata<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.increment(|stats| &mut stats.metadata_calls)?;
        operation()
    }

    pub(crate) fn file_sync<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.increment(|stats| &mut stats.file_sync_calls)?;
        operation()
    }

    pub(crate) fn recomputable_run_sync_skipped(&self) -> Result<()> {
        self.increment(|stats| &mut stats.recomputable_run_sync_skips)
    }

    pub(crate) fn directory_sync<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.increment(|stats| &mut stats.directory_sync_calls)?;
        operation()
    }

    pub(crate) fn workspace_created(&self) -> Result<()> {
        self.increment(|stats| &mut stats.workspaces_created)
    }

    pub(crate) fn workspace_removed(&self) {
        self.increment_lossy(|stats| &mut stats.workspaces_removed);
    }

    pub(crate) fn workspace_parent_synced(&self) -> Result<()> {
        self.increment(|stats| &mut stats.workspace_parent_syncs_completed)
    }

    pub(crate) fn owner_installed(&self) -> Result<()> {
        self.increment(|stats| &mut stats.owner_markers_installed)
    }

    pub(crate) fn run_created(&self) -> Result<()> {
        self.increment(|stats| &mut stats.runs_created)
    }

    pub(crate) fn run_verified(&self) -> Result<()> {
        self.increment(|stats| &mut stats.runs_verified)
    }

    pub(crate) fn run_removed(&self) -> Result<()> {
        self.increment(|stats| &mut stats.runs_removed)
    }

    pub(crate) fn observe_live(&self, files: u32, bytes: u64) -> Result<()> {
        let mut accumulator = self.lock()?;
        accumulator.stats.peak_live_run_files = accumulator.stats.peak_live_run_files.max(files);
        accumulator.stats.peak_live_run_bytes = accumulator.stats.peak_live_run_bytes.max(bytes);
        Ok(())
    }

    fn increment(&self, field: impl FnOnce(&mut ExternalSortIoStats) -> &mut u64) -> Result<()> {
        let mut accumulator = self.lock()?;
        let value = field(&mut accumulator.stats);
        *value = value
            .checked_add(1)
            .ok_or_else(|| telemetry_error("external sort I/O counter overflowed"))?;
        Ok(())
    }

    fn increment_lossy(&self, field: impl FnOnce(&mut ExternalSortIoStats) -> &mut u64) {
        let mut accumulator = match self.0.lock() {
            Ok(accumulator) => accumulator,
            Err(poisoned) => poisoned.into_inner(),
        };
        let target = field(&mut accumulator.stats);
        let Some(value) = target.checked_add(1) else {
            accumulator.overflowed = true;
            return;
        };
        *target = value;
    }

    fn merge_data(&self, local: LocalDataIo) {
        let mut accumulator = match self.0.lock() {
            Ok(accumulator) => accumulator,
            Err(poisoned) => poisoned.into_inner(),
        };
        if merge_data(&mut accumulator.stats, local).is_none() {
            accumulator.overflowed = true;
        }
    }

    pub(crate) fn merge_codec(&self, local: ExternalSortCodecStats) {
        let mut accumulator = match self.0.lock() {
            Ok(accumulator) => accumulator,
            Err(poisoned) => poisoned.into_inner(),
        };
        if merge_codec(&mut accumulator.stats.codec, local).is_none() {
            accumulator.overflowed = true;
        }
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Accumulator>> {
        self.0
            .lock()
            .map_err(|_| telemetry_error("external sort I/O telemetry lock is poisoned"))
    }
}

fn merge_codec(stats: &mut ExternalSortCodecStats, local: ExternalSortCodecStats) -> Option<()> {
    macro_rules! add {
        ($field:ident) => {
            stats.$field = stats.$field.checked_add(local.$field)?;
        };
    }
    add!(raw_blocks);
    add!(compressed_blocks);
    add!(raw_decode_blocks);
    add!(compressed_decode_blocks);
    add!(decoded_bytes);
    add!(encoded_bytes);
    add!(probe_calls);
    add!(probe_rejections);
    add!(codec_encode_calls);
    add!(codec_encode_failures);
    add!(codec_decode_calls);
    add!(codec_decode_failures);
    add!(compression_accepted);
    add!(compression_fallbacks);
    add!(encoded_crc_calls);
    add!(encoded_crc_bytes);
    add!(decoded_crc_calls);
    add!(decoded_crc_bytes);
    add!(dedicated_blocks);
    stats.maximum_decoded_block_bytes = stats
        .maximum_decoded_block_bytes
        .max(local.maximum_decoded_block_bytes);
    stats.maximum_encoded_block_bytes = stats
        .maximum_encoded_block_bytes
        .max(local.maximum_encoded_block_bytes);
    Some(())
}

fn merge_data(stats: &mut ExternalSortIoStats, local: LocalDataIo) -> Option<()> {
    stats.data_read_calls = stats.data_read_calls.checked_add(local.read_calls)?;
    stats.data_read_bytes = stats.data_read_bytes.checked_add(local.read_bytes)?;
    stats.data_write_calls = stats.data_write_calls.checked_add(local.write_calls)?;
    stats.data_write_bytes = stats.data_write_bytes.checked_add(local.write_bytes)?;
    stats.seek_calls = stats.seek_calls.checked_add(local.seek_calls)?;
    stats.flush_calls = stats.flush_calls.checked_add(local.flush_calls)?;
    Some(())
}

fn telemetry_error(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_TELEMETRY", message)
}

#[derive(Debug, Default)]
struct LocalDataIo {
    read_calls: u64,
    read_bytes: u64,
    write_calls: u64,
    write_bytes: u64,
    seek_calls: u64,
    flush_calls: u64,
}

impl LocalDataIo {
    fn increment(value: &mut u64) -> io::Result<()> {
        *value = value
            .checked_add(1)
            .ok_or_else(|| io::Error::other("external sort local I/O counter overflowed"))?;
        Ok(())
    }

    fn add(value: &mut u64, addition: usize) -> io::Result<()> {
        *value = value
            .checked_add(addition as u64)
            .ok_or_else(|| io::Error::other("external sort local I/O bytes overflowed"))?;
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct MeteredReader<R> {
    inner: Option<R>,
    local: LocalDataIo,
    telemetry: ExternalSortIoTelemetry,
}

impl<R> MeteredReader<R> {
    pub(crate) fn new(inner: R, telemetry: ExternalSortIoTelemetry) -> Self {
        Self {
            inner: Some(inner),
            local: LocalDataIo::default(),
            telemetry,
        }
    }

    pub(crate) fn into_inner(mut self) -> R {
        self.publish();
        self.inner.take().expect("metered reader owns its inner")
    }

    pub(crate) fn inner_ref(&self) -> &R {
        self.inner.as_ref().expect("metered reader is live")
    }

    fn publish(&mut self) {
        self.telemetry.merge_data(std::mem::take(&mut self.local));
    }
}

impl<R> Drop for MeteredReader<R> {
    fn drop(&mut self) {
        self.publish();
    }
}

impl<R: Read> Read for MeteredReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        LocalDataIo::increment(&mut self.local.read_calls)?;
        let read = self
            .inner
            .as_mut()
            .expect("metered reader is live")
            .read(buffer)?;
        LocalDataIo::add(&mut self.local.read_bytes, read)?;
        Ok(read)
    }
}

impl<R: Seek> Seek for MeteredReader<R> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        LocalDataIo::increment(&mut self.local.seek_calls)?;
        self.inner
            .as_mut()
            .expect("metered reader is live")
            .seek(position)
    }
}

#[derive(Debug)]
pub(crate) struct MeteredWriter<W> {
    inner: Option<W>,
    local: LocalDataIo,
    telemetry: ExternalSortIoTelemetry,
}

impl<W> MeteredWriter<W> {
    pub(crate) fn new(inner: W, telemetry: ExternalSortIoTelemetry) -> Self {
        Self {
            inner: Some(inner),
            local: LocalDataIo::default(),
            telemetry,
        }
    }

    pub(crate) fn into_inner(mut self) -> W {
        self.publish();
        self.inner.take().expect("metered writer owns its inner")
    }

    fn publish(&mut self) {
        self.telemetry.merge_data(std::mem::take(&mut self.local));
    }
}

impl<W> Drop for MeteredWriter<W> {
    fn drop(&mut self) {
        self.publish();
    }
}

impl<W: Read> Read for MeteredWriter<W> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        LocalDataIo::increment(&mut self.local.read_calls)?;
        let read = self
            .inner
            .as_mut()
            .expect("metered writer is live")
            .read(buffer)?;
        LocalDataIo::add(&mut self.local.read_bytes, read)?;
        Ok(read)
    }
}

impl<W: Write> Write for MeteredWriter<W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        LocalDataIo::increment(&mut self.local.write_calls)?;
        let written = self
            .inner
            .as_mut()
            .expect("metered writer is live")
            .write(buffer)?;
        LocalDataIo::add(&mut self.local.write_bytes, written)?;
        Ok(written)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        if buffers.iter().all(|buffer| buffer.is_empty()) {
            return Ok(0);
        }
        LocalDataIo::increment(&mut self.local.write_calls)?;
        let written = self
            .inner
            .as_mut()
            .expect("metered writer is live")
            .write_vectored(buffers)?;
        LocalDataIo::add(&mut self.local.write_bytes, written)?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        LocalDataIo::increment(&mut self.local.flush_calls)?;
        self.inner.as_mut().expect("metered writer is live").flush()
    }
}

impl<W: Seek> Seek for MeteredWriter<W> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        LocalDataIo::increment(&mut self.local.seek_calls)?;
        self.inner
            .as_mut()
            .expect("metered writer is live")
            .seek(position)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn reader_writer_calls_bytes_seek_and_flush_are_exact() {
        let telemetry = ExternalSortIoTelemetry::new();
        {
            let mut reader = MeteredReader::new(Cursor::new(b"abcdef".to_vec()), telemetry.clone());
            let mut two = [0_u8; 2];
            assert_eq!(reader.read(&mut two).unwrap(), 2);
            assert_eq!(reader.seek(SeekFrom::Start(3)).unwrap(), 3);
            let mut three = [0_u8; 3];
            assert_eq!(reader.read(&mut three).unwrap(), 3);
            assert_eq!(reader.read(&mut three).unwrap(), 0);
            assert_eq!(reader.into_inner().position(), 6);
        }
        {
            let mut writer = MeteredWriter::new(Cursor::new(Vec::new()), telemetry.clone());
            writer.write_all(b"abc").unwrap();
            assert_eq!(
                writer
                    .write_vectored(&[IoSlice::new(b"d"), IoSlice::new(b"ef")])
                    .unwrap(),
                3
            );
            writer.flush().unwrap();
            assert_eq!(writer.seek(SeekFrom::Start(1)).unwrap(), 1);
            assert_eq!(writer.into_inner().into_inner(), b"abcdef");
        }
        let stats = telemetry.snapshot().unwrap();
        assert_eq!(stats.data_read_calls, 3);
        assert_eq!(stats.data_read_bytes, 5);
        assert_eq!(stats.data_write_calls, 2);
        assert_eq!(stats.data_write_bytes, 6);
        assert_eq!(stats.seek_calls, 2);
        assert_eq!(stats.flush_calls, 1);
    }
}
