use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_envelope_crypto::{KeyProvider, ObjectIdentity};
use cognivium_envelope_immutable::{
    EncryptedAppendSpool, EncryptedSpoolReader, maximum_physical_bytes,
};
use cognivium_resource_governor::stream_io::metadata_result_operation;
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, current_io_context, filesystem_available_bytes,
};
use cognivium_storage_columnar::{MetadataSpool, MetadataSpoolReader};

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub(super) struct Counts {
    pub read_calls: u64,
    pub read_bytes: u64,
    pub write_calls: u64,
    pub write_bytes: u64,
    pub seek_calls: u64,
    pub position: u64,
    pub maximum_length: u64,
}
#[derive(Debug)]
pub(super) struct Counted {
    inner: crate::publisher::StagedImmutable,
    counts: Arc<Mutex<Counts>>,
}
impl Counted {
    pub fn new(
        directory: &Path,
        name: &str,
        governor: &DeviceIoGovernor,
    ) -> (Self, Arc<Mutex<Counts>>) {
        let counts = Arc::new(Mutex::new(Counts::default()));
        let inner = crate::publisher::stage_immutable_governed(directory, name, governor).unwrap();
        (
            Self {
                inner,
                counts: counts.clone(),
            },
            counts,
        )
    }
    pub fn commit(self) -> PathBuf {
        self.inner.commit().unwrap()
    }
}
impl Read for Counted {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let result = self.inner.read(output);
        let mut counts = self.counts.lock().unwrap();
        counts.read_calls += 1;
        if let Ok(n) = result {
            counts.read_bytes += n as u64;
            counts.position += n as u64;
        }
        result
    }
}
impl Write for Counted {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let result = self.inner.write(data);
        let mut counts = self.counts.lock().unwrap();
        counts.write_calls += 1;
        if let Ok(n) = result {
            counts.write_bytes += n as u64;
            counts.position += n as u64;
            counts.maximum_length = counts.maximum_length.max(counts.position);
        }
        result
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
impl Seek for Counted {
    fn seek(&mut self, at: SeekFrom) -> io::Result<u64> {
        let result = self.inner.seek(at);
        let mut counts = self.counts.lock().unwrap();
        counts.seek_calls += 1;
        if let Ok(at) = result {
            counts.position = at;
        }
        result
    }
}
pub(super) fn reserve_capacity(
    directory: &Path,
    governor: &DeviceIoGovernor,
    logical_max: u64,
) -> DeviceCapacityPermit {
    let available = metadata_result_operation(governor, current_io_context(), || {
        filesystem_available_bytes(directory)
    })
    .unwrap();
    governor
        .reserve_capacity(
            available,
            maximum_physical_bytes(logical_max).unwrap(),
            crate::LocalStorageConfig::default().storage_capacity_emergency_reserve_bytes,
        )
        .unwrap()
}

#[derive(Debug)]
enum Mode {
    Writing(EncryptedAppendSpool<Counted>),
    Reading(EncryptedSpoolReader<Counted>),
    Empty,
}
#[derive(Debug)]
struct Spool {
    mode: Mode,
    _owner: MemoryReservation,
    _capacity: DeviceCapacityPermit,
}
impl Read for Spool {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        match &mut self.mode {
            Mode::Reading(inner) => inner.read(output),
            _ => Err(io::ErrorKind::PermissionDenied.into()),
        }
    }
}
impl Seek for Spool {
    fn seek(&mut self, at: SeekFrom) -> io::Result<u64> {
        match &mut self.mode {
            Mode::Reading(inner) => inner.seek(at),
            _ => Err(io::ErrorKind::PermissionDenied.into()),
        }
    }
}
impl MetadataSpool for Spool {
    fn len(&self) -> u64 {
        match &self.mode {
            Mode::Writing(inner) => inner.len(),
            Mode::Reading(inner) => inner.len(),
            Mode::Empty => 0,
        }
    }
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        match &mut self.mode {
            Mode::Writing(inner) => inner.append(bytes),
            _ => Err(io::ErrorKind::PermissionDenied.into()),
        }
    }
    fn finish_writing(mut self: Box<Self>) -> io::Result<Box<dyn MetadataSpoolReader>> {
        let Mode::Writing(inner) = std::mem::replace(&mut self.mode, Mode::Empty) else {
            return Err(io::ErrorKind::PermissionDenied.into());
        };
        self.mode = Mode::Reading(inner.finish_writing()?);
        Ok(self)
    }
}
pub(super) fn spool(
    directory: &Path,
    governor: &DeviceIoGovernor,
    provider: &dyn KeyProvider,
    key: &str,
    identity: ObjectIdentity,
    logical_max: u64,
    memory: &SharedMemoryBudget,
) -> (Box<dyn MetadataSpool>, Arc<Mutex<Counts>>) {
    let capacity = reserve_capacity(directory, governor, logical_max);
    let owner_bytes = size_of::<Spool>()
        .checked_add(memory.reservation_metadata_bytes().unwrap())
        .unwrap();
    let owner = memory.reserve(owner_bytes).unwrap();
    let (file, counts) = Counted::new(directory, "scratch-unused-final.enc", governor);
    let inner =
        EncryptedAppendSpool::new(file, provider, key, identity, logical_max, memory).unwrap();
    (
        Box::new(Spool {
            mode: Mode::Writing(inner),
            _owner: owner,
            _capacity: capacity,
        }),
        counts,
    )
}
