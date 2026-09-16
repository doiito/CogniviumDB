use std::{
    fs::File,
    io::{self as std_io, Write},
    path::PathBuf,
};

use cognivium_common::{Digest, Result};
use cognivium_replication_api::ReplicationBatch;
use cognivium_resource_governor::{
    DeviceCapacityPermit, filesystem_capacity, stream_io::metadata_result_operation,
};

use crate::{
    corrupt, error, io,
    store::{LocalPackageStore, manifest_file, package_name, payload_file},
};

#[derive(Debug)]
pub(crate) struct StagedPackage {
    store: LocalPackageStore,
    staging: PathBuf,
    payload: Option<File>,
    payload_hasher: blake3::Hasher,
    written_bytes: u64,
    maximum_payload_bytes: u64,
    maximum_manifest_bytes: u64,
    _capacity: DeviceCapacityPermit,
    published: bool,
}

impl StagedPackage {
    pub(crate) fn create(
        store: LocalPackageStore,
        maximum_payload_bytes: u64,
        maximum_manifest_bytes: u64,
    ) -> Result<Self> {
        if maximum_payload_bytes == 0 || maximum_manifest_bytes == 0 {
            return Err(error(
                "REPLICATION_CAPACITY_LIMIT",
                "replication staging bounds must be nonzero",
            ));
        }
        let filesystem = metadata_result_operation(&store.governor, store.context, || {
            filesystem_capacity(&store.packages)
        })?;
        let requested = capacity_upper_bound(
            maximum_payload_bytes,
            maximum_manifest_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        let capacity = store.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            store.config.capacity_emergency_reserve_bytes,
        )?;
        let staging = store
            .packages
            .join(format!(".stage-{}", uuid::Uuid::now_v7()));
        io::create_directory(&staging, &store.governor, store.context)?;
        let payload = match io::create_new_file(
            &staging.join(payload_file()),
            &store.governor,
            store.context,
        ) {
            Ok(file) => file,
            Err(value) => {
                io::remove_private(&staging);
                return Err(value);
            }
        };
        Ok(Self {
            store,
            staging,
            payload: Some(payload),
            payload_hasher: blake3::Hasher::new(),
            written_bytes: 0,
            maximum_payload_bytes,
            maximum_manifest_bytes,
            _capacity: capacity,
            published: false,
        })
    }

    pub(crate) fn write(&mut self, bytes: &[u8]) -> Result<()> {
        let next = self
            .written_bytes
            .checked_add(bytes.len() as u64)
            .filter(|next| *next <= self.maximum_payload_bytes)
            .ok_or_else(|| {
                error(
                    "REPLICATION_PAYLOAD_LIMIT",
                    "replication payload exceeds its admitted staging bound",
                )
            })?;
        io::write_bytes(
            self.payload
                .as_mut()
                .ok_or_else(|| corrupt("replication payload is already finalized"))?,
            bytes,
            &self.store.governor,
            self.store.context,
        )?;
        self.payload_hasher.update(bytes);
        self.written_bytes = next;
        Ok(())
    }

    pub(crate) const fn written_bytes(&self) -> u64 {
        self.written_bytes
    }

    pub(crate) fn payload_digest(&self) -> Digest {
        Digest::from_blake3_bytes(*self.payload_hasher.clone().finalize().as_bytes())
    }

    pub(crate) fn publish(&mut self, batch: &ReplicationBatch) -> Result<()> {
        batch.validate()?;
        if batch.payload_bytes != self.written_bytes
            || batch.payload_digest != self.payload_digest()
        {
            return Err(corrupt(
                "replication batch payload proof differs from staged bytes",
            ));
        }
        let manifest = serialize_manifest(batch, self.maximum_manifest_bytes)?;
        let payload = self
            .payload
            .take()
            .ok_or_else(|| corrupt("replication payload was finalized twice"))?;
        io::sync_file(&payload, &self.store.governor, self.store.context)?;
        drop(payload);
        let mut file = io::create_new_file(
            &self.staging.join(manifest_file()),
            &self.store.governor,
            self.store.context,
        )?;
        io::write_bytes(
            &mut file,
            &manifest,
            &self.store.governor,
            self.store.context,
        )?;
        io::sync_file(&file, &self.store.governor, self.store.context)?;
        drop(file);
        io::sync_directory(&self.staging, &self.store.governor, self.store.context)?;
        let final_path = self
            .store
            .packages
            .join(package_name(&batch.package_digest));
        if !io::rename_no_replace(
            &self.staging,
            &final_path,
            &self.store.governor,
            self.store.context,
        )? {
            let installed = self
                .store
                .load_manifest(&final_path, Some(&batch.package_digest))?;
            if installed != *batch {
                return Err(corrupt(
                    "replication package digest collides with another manifest",
                ));
            }
            self.store.verify(&batch.package_digest)?;
            io::remove_private(&self.staging);
            self.published = true;
            return Ok(());
        }
        io::sync_directory(
            &self.store.packages,
            &self.store.governor,
            self.store.context,
        )?;
        self.published = true;
        Ok(())
    }
}

impl Drop for StagedPackage {
    fn drop(&mut self) {
        if !self.published {
            io::remove_private(&self.staging);
        }
    }
}

pub(crate) fn serialize_manifest(batch: &ReplicationBatch, maximum: u64) -> Result<Vec<u8>> {
    let maximum = usize::try_from(maximum).unwrap_or(usize::MAX);
    let mut writer = BoundedBuffer {
        bytes: Vec::new(),
        remaining: maximum,
    };
    serde_json::to_writer_pretty(&mut writer, batch).map_err(|value| {
        let code = if value.is_io() {
            "REPLICATION_MANIFEST_LIMIT"
        } else {
            "REPLICATION_MANIFEST_WRITE"
        };
        error(code, value.to_string())
    })?;
    Ok(writer.bytes)
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    remaining: usize,
}

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> std_io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(std_io::Error::other("replication manifest byte limit"));
        }
        self.bytes
            .try_reserve_exact(bytes.len())
            .map_err(|_| std_io::Error::other("replication manifest allocation failed"))?;
        self.bytes.extend_from_slice(bytes);
        self.remaining -= bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std_io::Result<()> {
        Ok(())
    }
}

fn capacity_upper_bound(payload: u64, manifest: u64, unit: u64) -> Result<u64> {
    if unit == 0 {
        return Err(error(
            "REPLICATION_CAPACITY_LIMIT",
            "filesystem allocation unit must be nonzero",
        ));
    }
    round_up(payload, unit)?
        .checked_add(round_up(manifest, unit)?)
        .and_then(|bytes| bytes.checked_add(unit.saturating_mul(2)))
        .ok_or_else(|| {
            error(
                "REPLICATION_CAPACITY_LIMIT",
                "replication package capacity upper bound overflows",
            )
        })
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit * unit)
        .ok_or_else(|| error("REPLICATION_CAPACITY_LIMIT", "capacity rounding overflows"))
}
