//! Original input capabilities retained through durable backup publication.

use std::{fs::File, io, mem::size_of, sync::Arc};

use cognivium_common::{
    MemoryReservation, Result, SharedMemoryBudget, positioned_io::PositionedRead,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, stream_io::metadata_result_operation,
};

use crate::{BackupSource, corrupt, io_error, limit, paths};

/// A trusted owner's original input. Reads must preserve independent cursors.
/// The caller retains its authority and the underlying source's resource fees;
/// this SPI alone does not prove database snapshot consistency.
pub trait BackupReadSource: PositionedRead {
    fn physical_bytes(&self) -> io::Result<u64>;
}

#[cfg(unix)]
impl BackupReadSource for File {
    fn physical_bytes(&self) -> io::Result<u64> {
        PositionedRead::physical_len(self)
    }
}

/// Complete files reject growth; prefixes permit only bytes after the bound.
/// Both require the captured range's original BLAKE3 digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupSourceExtent {
    Complete,
    Prefix,
}

#[derive(Debug)]
struct InputEntry {
    name: String,
    input: Arc<dyn BackupReadSource>,
    extent: BackupSourceExtent,
    _name_memory: MemoryReservation,
}

#[derive(Debug)]
pub(crate) struct PinnedSources {
    entries: Vec<InputEntry>,
    maximum: usize,
    parent: SharedMemoryBudget,
    memory: MemoryReservation,
}

impl PinnedSources {
    pub(crate) fn new(parent: &SharedMemoryBudget, maximum: usize) -> Result<Self> {
        Ok(Self {
            entries: Vec::new(),
            maximum,
            parent: parent.clone(),
            memory: parent.reserve(size_of::<Self>())?,
        })
    }

    pub(crate) fn push(
        &mut self,
        name: &str,
        input: Arc<dyn BackupReadSource>,
        extent: BackupSourceExtent,
    ) -> Result<()> {
        if self.entries.len() >= self.maximum {
            return Err(limit("pinned backup source count exceeds file limit"));
        }
        // Name allocation is admitted first. A refused array growth drops
        // only this new entry and leaves all previous capabilities intact.
        let mut name_memory = self.parent.reserve(name.len())?;
        let mut owned_name = String::new();
        owned_name
            .try_reserve_exact(name.len())
            .map_err(|_| limit("pinned backup name allocation failed"))?;
        name_memory.grow(owned_name.capacity() - name.len())?;
        owned_name.push_str(name);
        let entry = InputEntry {
            name: owned_name,
            input,
            extent,
            _name_memory: name_memory,
        };
        if self.entries.len() == self.entries.capacity() {
            self.grow()?;
        }
        self.entries.push(entry);
        Ok(())
    }

    fn grow(&mut self) -> Result<()> {
        let old_bytes = Self::bytes(self.entries.capacity())?;
        let next = self
            .entries
            .capacity()
            .max(4)
            .checked_mul(2)
            .ok_or_else(|| limit("pinned backup capacity overflow"))?
            .min(self.maximum);
        let requested = Self::bytes(next)?;
        self.memory.grow(requested)?;
        let mut replacement = Vec::new();
        if replacement.try_reserve_exact(next).is_err() {
            self.memory.shrink(requested)?;
            return Err(limit("pinned backup input allocation failed"));
        }
        let actual = Self::bytes(replacement.capacity())?;
        if actual > requested {
            if let Err(error) = self.memory.grow(actual - requested) {
                drop(replacement);
                self.memory.shrink(requested)?;
                return Err(error);
            }
        } else {
            self.memory.shrink(requested - actual)?;
        }
        replacement.append(&mut self.entries);
        let previous = std::mem::replace(&mut self.entries, replacement);
        drop(previous);
        self.memory.shrink(old_bytes)?;
        Ok(())
    }

    fn bytes(capacity: usize) -> Result<usize> {
        capacity
            .checked_mul(size_of::<InputEntry>())
            .ok_or_else(|| limit("pinned backup input bytes overflow"))
    }

    pub(crate) fn sort(&mut self) {
        self.entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    }

    fn get(&self, name: &str) -> Option<&InputEntry> {
        self.entries
            .binary_search_by(|entry| entry.name.as_str().cmp(name))
            .ok()
            .map(|index| &self.entries[index])
    }

    pub(crate) fn verify_length(
        inputs: Option<&Self>,
        name: &str,
        source: &BackupSource,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<()> {
        if let Some(entry) = inputs.and_then(|inputs| inputs.get(name)) {
            let physical = metadata_result_operation(governor, context, || {
                entry.input.physical_bytes().map_err(io_error)
            })?;
            if match entry.extent {
                BackupSourceExtent::Complete => physical != source.bytes,
                BackupSourceExtent::Prefix => physical < source.bytes,
            } {
                return Err(corrupt("pinned backup source length differs from extent"));
            }
        } else {
            let physical = metadata_result_operation(governor, context, || {
                paths::regular(&source.source)?
                    .physical_bytes()
                    .map_err(io_error)
            })?;
            if physical != source.bytes {
                return Err(corrupt("backup source changed length before copying"));
            }
        }
        Ok(())
    }

    pub(crate) fn open<'a>(
        inputs: Option<&'a Self>,
        name: &str,
        source: &BackupSource,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<InputReader<'a>> {
        if let Some(entry) = inputs.and_then(|inputs| inputs.get(name)) {
            Self::verify_length(inputs, name, source, governor, context)?;
            Ok(InputReader::Pinned(FixedInputReader {
                input: entry.input.as_ref(),
                bytes: source.bytes,
                position: 0,
                extent: entry.extent,
            }))
        } else {
            let file = metadata_result_operation(governor, context, || {
                let file = paths::regular(&source.source)?;
                if file.physical_bytes().map_err(io_error)? != source.bytes {
                    return Err(corrupt("backup source length changed"));
                }
                Ok(file)
            })?;
            Ok(InputReader::Path(file))
        }
    }
}

pub(crate) enum InputReader<'a> {
    Path(File),
    Pinned(FixedInputReader<'a>),
}

impl io::Read for InputReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Path(file) => file.read(output),
            Self::Pinned(reader) => reader.read(output),
        }
    }
}

pub(crate) struct FixedInputReader<'a> {
    input: &'a dyn BackupReadSource,
    bytes: u64,
    position: u64,
    extent: BackupSourceExtent,
}

impl io::Read for FixedInputReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let count = if self.position >= self.bytes {
            match self.extent {
                BackupSourceExtent::Prefix => 0,
                // Preserve the complete-file EOF oracle even if the source
                // grows after its last metadata check but during copying.
                BackupSourceExtent::Complete => output.len().min(1),
            }
        } else {
            (self.bytes - self.position).min(output.len() as u64) as usize
        };
        if count == 0 {
            return Ok(0);
        }
        let read = self.input.read_at(&mut output[..count], self.position)?;
        if read > count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "pinned backup input returned an impossible byte count",
            ));
        }
        self.position = self.position.checked_add(read as u64).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "pinned backup offset overflow")
        })?;
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn array_overlap_refusal_preserves_existing_inputs_and_original_parent_charges() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source");
        std::fs::write(&path, b"original").unwrap();
        let input: Arc<dyn BackupReadSource> = Arc::new(File::open(path).unwrap());
        let parent = SharedMemoryBudget::new(64 * 1024);
        let mut set = PinnedSources::new(&parent, 9).unwrap();
        for n in 0..8 {
            set.push(
                &format!("input{n}"),
                input.clone(),
                BackupSourceExtent::Complete,
            )
            .unwrap();
        }
        let before = parent.usage().used;
        let pressure = parent
            .reserve(parent.usage().limit - before - "input8".len() - size_of::<InputEntry>())
            .unwrap();
        let held = parent.usage().used;
        assert_eq!(
            set.push("input8", input.clone(), BackupSourceExtent::Complete)
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(parent.usage().used, held);
        assert_eq!(set.entries.len(), 8);
        assert_eq!(Arc::strong_count(&input), 9);
        drop(pressure);
        assert_eq!(parent.usage().used, before);
        set.push("input8", input.clone(), BackupSourceExtent::Complete)
            .unwrap();
        assert_eq!(
            set.push("input9", input.clone(), BackupSourceExtent::Complete)
                .unwrap_err()
                .code,
            "BACKUP_LIMIT"
        );
        let actual_names: usize = set.entries.iter().map(|entry| entry.name.capacity()).sum();
        assert_eq!(
            parent.usage().used,
            size_of::<PinnedSources>()
                + set.entries.capacity() * size_of::<InputEntry>()
                + actual_names
        );
        drop(set);
        assert_eq!(Arc::strong_count(&input), 1);
        assert_eq!(parent.usage().used, 0);
    }
}
