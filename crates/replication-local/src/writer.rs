use cognivium_common::{Result, SharedMemoryBudget};
use cognivium_replication_api::{PackageWriter, ReplicationBatch, ReplicationPage};

use crate::{codec::PageDecoder, corrupt, publication::StagedPackage, store::LocalPackageStore};

#[derive(Debug)]
pub(crate) struct LocalPackageWriter {
    batch: ReplicationBatch,
    stage: StagedPackage,
    next_page: usize,
    decoder: PageDecoder,
}

impl LocalPackageWriter {
    pub(crate) fn begin(store: LocalPackageStore, batch: &ReplicationBatch) -> Result<Self> {
        batch.validate()?;
        let codec_memory = SharedMemoryBudget::new(store.config.max_codec_memory_bytes);
        let decoder = PageDecoder::with_builtins(batch, &codec_memory)?;
        let manifest =
            crate::publication::serialize_manifest(batch, store.config.max_manifest_bytes)?;
        let stage = StagedPackage::create(store, batch.payload_bytes, manifest.len() as u64)?;
        Ok(Self {
            batch: batch.clone(),
            stage,
            next_page: 0,
            decoder,
        })
    }

    fn finish_inner(&mut self) -> Result<()> {
        if self.next_page != self.batch.pages.len()
            || self.stage.written_bytes() != self.batch.payload_bytes
        {
            return Err(corrupt("replication package is missing one or more pages"));
        }
        self.stage.publish(&self.batch)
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
        self.decoder.visit(page, encoded, &mut |_, _| Ok(()))?;
        self.stage.write(encoded)?;
        self.next_page += 1;
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.finish_inner()
    }
}
