//! Prepaid bounded identities, never historical Record/config/Manifest clones.
use super::*;
use std::mem::size_of;

#[derive(Debug)]
pub(super) struct Identity {
    pub key: ArtifactKey,
    pub digest: Digest,
    _memory: MemoryReservation,
}

#[derive(Debug, Default)]
pub(super) struct Page {
    pub items: Vec<Identity>,
    _memory: Option<MemoryReservation>,
}

impl Page {
    pub fn push(
        &mut self,
        id: &IndexId,
        generation: Generation,
        digest: &Digest,
        maximum: usize,
        memory: &SharedMemoryBudget,
    ) -> cognivium_common::Result<()> {
        if maximum == 0 || maximum > MAX_CATALOG_SCAN_EXAMINED || self.items.len() >= maximum {
            return Err(StableError::new(
                "ARTIFACT_LIMIT",
                "identity page exceeds its bound",
            ));
        }
        if id.as_str().len() > 4096
            || digest.algorithm != "blake3"
            || digest.value.len() != 64
            || !digest.value.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(StableError::new(
                "ARTIFACT_IDENTITY",
                "invalid bounded debt identity",
            ));
        }
        if self._memory.is_none() {
            let bytes = size_of::<Identity>()
                .checked_mul(maximum)
                .and_then(|bytes| bytes.checked_add(size_of::<Self>() + 128))
                .ok_or_else(|| StableError::new("ARTIFACT_MEMORY_SIZE", "page charge overflows"))?;
            let reservation = memory.reserve(bytes)?;
            self.items.try_reserve_exact(maximum).map_err(|_| {
                StableError::new("ARTIFACT_MEMORY", "bounded identity allocation failed")
            })?;
            self._memory = Some(reservation);
        }
        let reservation = memory
            .reserve(id.as_str().len() + digest.algorithm.len() + digest.value.len() + 128)?;
        self.items.push(Identity {
            key: ArtifactKey {
                index_id: id.clone(),
                generation,
            },
            digest: digest.clone(),
            _memory: reservation,
        });
        Ok(())
    }
}

pub(super) fn index_page(
    catalog: &IndexCatalog,
    sweep: &IndexSweep,
    maximum: usize,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> cognivium_common::Result<(Page, IndexProgress)> {
    let mut page = Page::default();
    let progress = catalog.visit_reclamation_page(
        IndexReclamationPageRequest {
            after: sweep.cursor.as_ref(),
            filter: &sweep.filter,
            maximum_examined: maximum,
        },
        memory,
        work,
        |id, generation, digest| page.push(id, generation, digest, maximum, memory),
    )?;
    Ok((page, progress))
}

pub(super) fn retention_page(
    catalog: &RetentionCatalog,
    sweep: &RetentionSweep,
    maximum: usize,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> cognivium_common::Result<(Page, RetentionProgress)> {
    let mut page = Page::default();
    // Parsed only after a real match, under the same original memory fee.
    let progress = catalog.visit_reclamation_page(
        RetentionReclamationPageRequest {
            after: sweep.cursor.as_ref(),
            filter: &sweep.filter,
            maximum_examined: maximum,
        },
        memory,
        work,
        |generation, digest| {
            let _key_memory =
                memory.reserve(retention_runtime::RETENTION_ARTIFACT_INDEX_ID.len() + 128)?;
            let id = IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID)?;
            page.push(&id, generation, digest, maximum, memory)
        },
    )?;
    Ok((page, progress))
}
