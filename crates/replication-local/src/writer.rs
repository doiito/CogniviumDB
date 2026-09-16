use std::{
    fs::File,
    io::{self as std_io, Write},
    path::PathBuf,
};

use cognivium_common::{Digest, Result};
use cognivium_replication_api::{PackageWriter, ReplicationBatch, ReplicationPage};
use cognivium_resource_governor::{
    DeviceCapacityPermit, filesystem_capacity, stream_io::metadata_result_operation,
};

use crate::{
    corrupt, error,
    format::validate_raw_page,
    io,
    store::{LocalPackageStore, manifest_file, package_name, payload_file},
};

#[derive(Debug)]
pub(crate) struct LocalPackageWriter {
    store: LocalPackageStore,
    batch: ReplicationBatch,
    staging: PathBuf,
    payload: File,
    payload_hasher: blake3::Hasher,
    written_bytes: u64,
    next_page: usize,
    _capacity: DeviceCapacityPermit,
    published: bool,
}

impl LocalPackageWriter {
    pub(crate) fn begin(store: LocalPackageStore, batch: &ReplicationBatch) -> Result<Self> {
        batch.validate()?;
        if batch
            .pages
            .iter()
            .any(|page| page.codec != cognivium_replication_api::ReplicationCodec::Raw)
        {
            return Err(error(
                "REPLICATION_CODEC_UNAVAILABLE",
                "local replication sink currently accepts raw pages only",
            ));
        }
        let manifest = serialize_manifest(batch, store.config.max_manifest_bytes)?;
        let filesystem = metadata_result_operation(&store.governor, store.context, || {
            filesystem_capacity(&store.packages)
        })?;
        let requested = capacity_upper_bound(
            batch.payload_bytes,
            manifest.len() as u64,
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
            batch: batch.clone(),
            staging,
            payload,
            payload_hasher: blake3::Hasher::new(),
            written_bytes: 0,
            next_page: 0,
            _capacity: capacity,
            published: false,
        })
    }

    fn finish_inner(&mut self) -> Result<()> {
        if self.next_page != self.batch.pages.len()
            || self.written_bytes != self.batch.payload_bytes
        {
            return Err(corrupt("replication package is missing one or more pages"));
        }
        let payload_digest = Digest::from_blake3_bytes(*self.payload_hasher.finalize().as_bytes());
        if payload_digest != self.batch.payload_digest {
            return Err(corrupt("replication payload BLAKE3 mismatch"));
        }
        io::flush(&mut self.payload)?;
        io::sync_file(&self.payload, &self.store.governor, self.store.context)?;
        let manifest = serialize_manifest(&self.batch, self.store.config.max_manifest_bytes)?;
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
        io::sync_directory(&self.staging, &self.store.governor, self.store.context)?;
        let final_path = self
            .store
            .packages
            .join(package_name(&self.batch.package_digest));
        if !io::rename_no_replace(
            &self.staging,
            &final_path,
            &self.store.governor,
            self.store.context,
        )? {
            let installed = self
                .store
                .load_manifest(&final_path, Some(&self.batch.package_digest))?;
            if installed != self.batch {
                return Err(corrupt(
                    "replication package digest collides with another manifest",
                ));
            }
            self.store.verify(&self.batch.package_digest)?;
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

impl PackageWriter for LocalPackageWriter {
    fn verified_pages(&self) -> u32 {
        self.next_page as u32
    }

    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
        let expected = self
            .batch
            .pages
            .get(self.next_page)
            .ok_or_else(|| corrupt("replication sink received an extra page"))?;
        if page != expected {
            return Err(corrupt(
                "replication page descriptor is out of order or differs",
            ));
        }
        validate_raw_page(page, encoded)?;
        io::write_bytes(
            &mut self.payload,
            encoded,
            &self.store.governor,
            self.store.context,
        )?;
        self.payload_hasher.update(encoded);
        self.written_bytes = self
            .written_bytes
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| corrupt("replication payload byte count overflows"))?;
        self.next_page += 1;
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.finish_inner()
    }
}

impl Drop for LocalPackageWriter {
    fn drop(&mut self) {
        if !self.published {
            io::remove_private(&self.staging);
        }
    }
}

fn serialize_manifest(batch: &ReplicationBatch, maximum: u64) -> Result<Vec<u8>> {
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
            .try_reserve(bytes.len())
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
