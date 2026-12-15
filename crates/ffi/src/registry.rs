use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::dispatch::FfiDatabase;
use crate::failure::Failure;
use crate::types::{MAX_DATABASE_HANDLES, MAX_RETAINED_OUTPUT_BUFFERS, MAX_RETAINED_OUTPUT_BYTES};
use crate::{CogniviumBuffer, CogniviumHandle, Status};

#[derive(Debug)]
struct OpaqueRegistry<T> {
    next_id: u64,
    values: HashMap<u64, T>,
}

impl<T> Default for OpaqueRegistry<T> {
    fn default() -> Self {
        Self {
            next_id: 1,
            values: HashMap::new(),
        }
    }
}

impl<T> OpaqueRegistry<T> {
    fn insert(&mut self, value: T) -> Result<u64, Failure> {
        let id = self.next_id;
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| Failure::internal("opaque handle space exhausted"))?;
        if id == 0 || self.values.insert(id, value).is_some() {
            return Err(Failure::internal("opaque handle collision"));
        }
        Ok(id)
    }

    fn insert_bounded(&mut self, value: T, maximum: usize, resource: &str) -> Result<u64, Failure> {
        if self.values.len() >= maximum {
            return Err(Failure::exhausted(format!(
                "FFI {resource} exceed {maximum} entries"
            )));
        }
        self.insert(value)
    }

    fn remove(&mut self, id: u64) -> Option<T> {
        self.values.remove(&id)
    }

    fn get(&self, id: u64) -> Option<&T> {
        self.values.get(&id)
    }
}

fn databases() -> &'static Mutex<OpaqueRegistry<Arc<FfiDatabase>>> {
    static DATABASES: OnceLock<Mutex<OpaqueRegistry<Arc<FfiDatabase>>>> = OnceLock::new();
    DATABASES.get_or_init(|| Mutex::new(OpaqueRegistry::default()))
}

#[derive(Debug, Default)]
struct BufferRegistry {
    values: OpaqueRegistry<Box<[u8]>>,
    retained_bytes: usize,
}

impl BufferRegistry {
    fn insert(&mut self, value: Box<[u8]>) -> Result<u64, Failure> {
        let next = self
            .retained_bytes
            .checked_add(value.len())
            .ok_or_else(|| Failure::exhausted("retained output byte accounting overflowed"))?;
        if next > MAX_RETAINED_OUTPUT_BYTES {
            return Err(Failure::exhausted(format!(
                "retained FFI outputs exceed {MAX_RETAINED_OUTPUT_BYTES} bytes"
            )));
        }
        let id = self.values.insert_bounded(
            value,
            MAX_RETAINED_OUTPUT_BUFFERS,
            "retained output buffers",
        )?;
        self.retained_bytes = next;
        Ok(id)
    }

    fn get(&self, id: u64) -> Option<&[u8]> {
        self.values.get(id).map(AsRef::as_ref)
    }

    fn remove(&mut self, id: u64) -> Option<Box<[u8]>> {
        let value = self.values.remove(id)?;
        self.retained_bytes -= value.len();
        Some(value)
    }
}

fn buffers() -> &'static Mutex<BufferRegistry> {
    static BUFFERS: OnceLock<Mutex<BufferRegistry>> = OnceLock::new();
    BUFFERS.get_or_init(|| Mutex::new(BufferRegistry::default()))
}

pub(crate) fn insert_database(database: FfiDatabase) -> Result<CogniviumHandle, Failure> {
    databases()
        .lock()
        .map_err(|_| Failure::internal("database handle registry is poisoned"))?
        .insert_bounded(Arc::new(database), MAX_DATABASE_HANDLES, "database handles")
}

pub(crate) fn database(handle: CogniviumHandle) -> Result<Arc<FfiDatabase>, Failure> {
    if handle == 0 {
        return Err(invalid_handle());
    }
    databases()
        .lock()
        .map_err(|_| Failure::internal("database handle registry is poisoned"))?
        .get(handle)
        .cloned()
        .ok_or_else(invalid_handle)
}

pub(crate) fn remove_database(handle: CogniviumHandle) -> Result<(), Failure> {
    if handle == 0 {
        return Err(invalid_handle());
    }
    let database = databases()
        .lock()
        .map_err(|_| Failure::internal("database handle registry is poisoned"))?
        .remove(handle)
        .ok_or_else(invalid_handle)?;
    database.shutdown();
    drop(database);
    Ok(())
}

fn invalid_handle() -> Failure {
    Failure::invalid("INVALID_HANDLE", "database handle is not open")
        .with_status(Status::InvalidHandle)
}

pub(crate) fn allocate_buffer(bytes: Vec<u8>) -> Result<CogniviumBuffer, Failure> {
    if bytes.is_empty() {
        return Ok(CogniviumBuffer::empty());
    }
    let boxed = bytes.into_boxed_slice();
    let data = boxed.as_ptr();
    let len = boxed.len();
    let allocation_id = buffers()
        .lock()
        .map_err(|_| Failure::internal("output buffer registry is poisoned"))?
        .insert(boxed)?;
    Ok(CogniviumBuffer {
        data,
        len,
        allocation_id,
    })
}

pub(crate) fn release_buffer(buffer: CogniviumBuffer) -> Result<(), Failure> {
    if buffer.allocation_id == 0 {
        return if buffer.data.is_null() && buffer.len == 0 {
            Ok(())
        } else {
            Err(invalid_buffer())
        };
    }
    let mut buffers = buffers()
        .lock()
        .map_err(|_| Failure::internal("output buffer registry is poisoned"))?;
    let Some(stored) = buffers.get(buffer.allocation_id) else {
        return Err(invalid_buffer());
    };
    if stored.as_ptr() != buffer.data || stored.len() != buffer.len {
        return Err(invalid_buffer());
    }
    buffers.remove(buffer.allocation_id);
    Ok(())
}

fn invalid_buffer() -> Failure {
    Failure::invalid(
        "INVALID_BUFFER",
        "output buffer token, pointer or length is invalid",
    )
    .with_status(Status::InvalidBuffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opaque_registry_does_not_reuse_one_thousand_handles() {
        let mut registry = OpaqueRegistry::default();
        let mut previous = 0;
        for value in 0..1_000_u64 {
            let id = registry.insert(value).unwrap();
            assert!(id > previous);
            assert_eq!(registry.remove(id), Some(value));
            previous = id;
        }
    }

    #[test]
    fn opaque_registry_entry_limit_is_atomic() {
        let mut registry = OpaqueRegistry::default();
        registry.insert_bounded(1_u8, 1, "test handles").unwrap();
        assert_eq!(
            registry
                .insert_bounded(2_u8, 1, "test handles")
                .unwrap_err()
                .status,
            Status::ResourceExhausted
        );
        assert_eq!(registry.values.len(), 1);
        assert_eq!(registry.next_id, 2);
    }

    #[test]
    fn copied_buffer_cannot_be_released_twice_or_tampered() {
        let buffer = allocate_buffer(vec![1, 2, 3]).unwrap();
        let mut tampered = buffer;
        tampered.len += 1;
        assert_eq!(
            release_buffer(tampered).unwrap_err().status,
            Status::InvalidBuffer
        );
        release_buffer(buffer).unwrap();
        assert_eq!(
            release_buffer(buffer).unwrap_err().status,
            Status::InvalidBuffer
        );
    }

    #[test]
    fn retained_output_registry_rejects_capacity_overflow() {
        let mut registry = BufferRegistry {
            values: OpaqueRegistry::default(),
            retained_bytes: MAX_RETAINED_OUTPUT_BYTES,
        };
        assert_eq!(
            registry
                .insert(vec![1].into_boxed_slice())
                .unwrap_err()
                .status,
            Status::ResourceExhausted
        );
        assert_eq!(registry.retained_bytes, MAX_RETAINED_OUTPUT_BYTES);
    }
}
