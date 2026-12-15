use std::sync::Arc;

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget};
use cognivium_envelope_crypto::ObjectKind;
use cognivium_resource_governor::{DeviceIoGovernor, stream_io::GovernedReader};

use super::{
    CONTROL_MEMORY_ENVELOPE_BYTES, ControlObjectDescriptor, ControlStorage, EncryptedSourceHead,
    MAX_ALLOWED_KEY_IDS, ResidentCatalog, ResidentCatalogEntry, ResidentCatalogRecord, allocation,
    catalog_record_memory_bytes, catalog_slots_memory_bytes, corrupt, limit,
};
use crate::control_model::AuthenticatedCatalogEntry;
use crate::framed_object::FramedObjectReader;
use crate::io;

impl ControlStorage {
    pub(super) fn recover_catalog(
        &self,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<Arc<ResidentCatalog>> {
        self.recover_catalog_with_memory(head, governor, &self.store.memory, deadline)
    }

    pub(super) fn recover_catalog_with_memory(
        &self,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Arc<ResidentCatalog>> {
        let count = usize::try_from(head.catalog_entries())
            .map_err(|_| limit("encrypted replication catalog count exceeds address space"))?;
        if count > self.store.config.max_catalog_entries {
            return Err(limit(
                "encrypted replication catalog entry limit is exhausted",
            ));
        }
        let _recovery_slots_memory = memory.reserve(catalog_slots_memory_bytes(count)?)?;
        let mut reversed = Vec::new();
        reversed
            .try_reserve_exact(count)
            .map_err(|_| allocation("encrypted replication catalog slot allocation failed"))?;
        if reversed.capacity() > count {
            return Err(allocation(
                "encrypted replication catalog slots exceeded their admission",
            ));
        }
        let mut descriptor = head.tail_descriptor().cloned();
        let mut entry_digest = head.tail_entry_digest().cloned();
        let mut chain_digest = head.tail_chain_digest().cloned();
        let mut physical_bytes = 0_u64;
        let mut historical_records = 0_usize;
        for _ in 0..count {
            let expected_descriptor = descriptor.take().ok_or_else(|| {
                corrupt("encrypted replication catalog chain ended before its declared count")
            })?;
            let expected_entry_digest = entry_digest
                .take()
                .ok_or_else(|| corrupt("encrypted replication catalog entry digest is absent"))?;
            let expected_chain_digest = chain_digest
                .take()
                .ok_or_else(|| corrupt("encrypted replication catalog chain digest is absent"))?;
            let record = self.read_catalog_record(
                expected_descriptor,
                &expected_entry_digest,
                &expected_chain_digest,
                governor,
                memory,
                deadline,
            )?;
            historical_records = historical_records
                .checked_add(usize::from(entry_uses_historical_key(
                    &record.entry,
                    &record.descriptor,
                    &self.store.active_key_id,
                )))
                .ok_or_else(|| limit("encrypted catalog historical count overflows"))?;
            physical_bytes = physical_bytes
                .checked_add(record.descriptor.binding().physical_bytes)
                .ok_or_else(|| limit("encrypted replication catalog bytes overflow"))?;
            descriptor = record.entry.previous_descriptor().cloned();
            entry_digest = Some(record.entry.previous_entry_digest().clone());
            chain_digest = Some(record.entry.previous_chain_digest().clone());
            reversed.push(record);
        }
        if physical_bytes != head.catalog_physical_bytes() {
            return Err(corrupt(
                "encrypted replication catalog chain differs from source head bounds",
            ));
        }
        reversed.reverse();
        head.require_catalog_root(
            descriptor.as_ref(),
            entry_digest.as_ref(),
            chain_digest.as_ref(),
            reversed.first().map(|record| &record.entry),
        )?;
        for pair in reversed.windows(2) {
            let previous = &pair[0];
            let next = &pair[1];
            if next.entry.previous_descriptor() != Some(&previous.descriptor)
                || next.entry.previous_entry_digest() != previous.entry.entry_digest()
                || next.entry.previous_chain_digest() != previous.entry.chain_digest()
                || next.entry.predecessor_source_state() != previous.entry.source_state()
            {
                return Err(corrupt(
                    "encrypted replication catalog predecessor chain is inconsistent",
                ));
            }
        }
        match reversed.last() {
            Some(tail) => head.require_tail_entry(&tail.entry)?,
            None if count == 0 => {}
            None => {
                return Err(corrupt(
                    "encrypted replication catalog tail is unexpectedly absent",
                ));
            }
        }
        let mut tail = None;
        for mut record in reversed {
            record.previous = tail;
            tail = Some(Arc::new(record));
        }
        Ok(Arc::new(ResidentCatalog {
            tail,
            entries: count,
            historical_records,
        }))
    }

    pub(super) fn read_catalog_record(
        &self,
        descriptor: ControlObjectDescriptor,
        expected_entry_digest: &Digest,
        expected_chain_digest: &Digest,
        governor: &DeviceIoGovernor,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<ResidentCatalogRecord> {
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = self.fill_allowed(&mut allowed)?;
        let identity = descriptor.validate(
            self.store.database_id,
            self.store.security_domain,
            ObjectKind::Control,
            allowed,
            self.store.config.max_catalog_entry_bytes,
            self.store.config,
        )?;
        let logical_bytes = usize::try_from(descriptor.binding().logical_bytes)
            .map_err(|_| limit("encrypted replication catalog entry exceeds address space"))?;
        let record_memory = memory.reserve(catalog_record_memory_bytes(logical_bytes)?)?;
        let _scratch = memory.reserve(
            logical_bytes
                .checked_add(CONTROL_MEMORY_ENVELOPE_BYTES)
                .ok_or_else(|| limit("encrypted replication catalog scratch overflows"))?,
        )?;
        let path = self.catalog_path(identity.generation, expected_entry_digest)?;
        let file = io::open_regular_read(&path, governor, self.store.context, deadline)?;
        let governed =
            GovernedReader::with_deadline(file, governor.clone(), self.store.context, deadline);
        let mut reader = FramedObjectReader::open(
            governed,
            self.store.provider.as_ref(),
            descriptor.key_id(),
            identity,
            descriptor.binding(),
            self.store.config.max_catalog_entry_bytes,
            memory,
        )?;
        if reader.len() != descriptor.binding().logical_bytes {
            return Err(corrupt(
                "encrypted replication catalog logical length differs from descriptor",
            ));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(logical_bytes)
            .map_err(|_| allocation("encrypted replication catalog read allocation failed"))?;
        if bytes.capacity() > logical_bytes {
            return Err(allocation(
                "encrypted replication catalog read exceeded its admission",
            ));
        }
        bytes.resize(logical_bytes, 0);
        reader.read_exact_at(0, &mut bytes)?;
        let entry = AuthenticatedCatalogEntry::decode_canonical(
            &bytes,
            self.store.database_id,
            self.store.security_domain,
            allowed,
            self.store.config,
        )?;
        if entry.entry_digest() != expected_entry_digest
            || entry.chain_digest() != expected_chain_digest
            || identity.generation != entry.source_state().revision
        {
            return Err(corrupt(
                "encrypted replication catalog entry differs from trusted chain",
            ));
        }
        Ok(ResidentCatalogRecord {
            data: Arc::new(ResidentCatalogEntry {
                entry,
                descriptor,
                _memory: record_memory,
            }),
            previous: None,
        })
    }
}

pub(super) fn entry_uses_historical_key(
    entry: &AuthenticatedCatalogEntry,
    descriptor: &ControlObjectDescriptor,
    active: &str,
) -> bool {
    descriptor.key_id() != active
        || entry.reference().physical_manifest().key_id() != active
        || entry.reference().payload_key_id() != active
}
