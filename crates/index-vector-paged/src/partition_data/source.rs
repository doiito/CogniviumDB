use cognivium_common::Result;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::segmented_quantization::FixedWidthVectorCodeModel;

use crate::partition_locality::{PartitionLocalityExternalRunCursor, PartitionLocalitySortedRun};

use super::{
    PartitionDataKey, PartitionDataPageIdentity, PartitionDataRecord, PartitionDataRecordFactory,
    PartitionDataRecordSource, PartitionDataRepresentation, contract,
};

/// Replayable FP32 view over the verified final locality-sort run. `None`
/// represents the canonical empty sort output and never fabricates a run.
#[derive(Debug, Clone, Copy)]
pub struct PartitionLocalityFp32DataFactory<'a> {
    run: Option<&'a PartitionLocalitySortedRun>,
    page: PartitionDataPageIdentity,
}

impl<'a> PartitionLocalityFp32DataFactory<'a> {
    pub fn new(
        run: Option<&'a PartitionLocalitySortedRun>,
        page: PartitionDataPageIdentity,
    ) -> Result<Self> {
        let page = page.validate()?;
        if page.representation != PartitionDataRepresentation::Fp32Authority {
            return Err(contract(
                "locality FP32 source requires an FP32 authority page identity",
            ));
        }
        if let Some(run) = run {
            let identity = run.identity();
            let shape = run.shape();
            if identity.dimension != page.dimension
                || identity.partition_count != page.partition_count
                || shape.dimension != page.dimension
                || shape.record_count == 0
            {
                return Err(contract("locality run and FP32 data identity disagree"));
            }
        }
        Ok(Self { run, page })
    }

    pub fn record_count(&self) -> u64 {
        self.run.map_or(0, |run| run.shape().record_count)
    }
}

impl PartitionDataRecordFactory for PartitionLocalityFp32DataFactory<'_> {
    fn open(&self) -> Result<Box<dyn PartitionDataRecordSource + '_>> {
        let cursor = self
            .run
            .map(PartitionLocalitySortedRun::cursor)
            .transpose()?;
        Ok(Box::new(PartitionLocalityFp32DataSource {
            cursor,
            page: self.page,
            ended: false,
        }))
    }
}

/// Replayable quantized-code view over the same verified locality-sort run.
/// The storage layer never interprets the provider-owned fixed-width bytes.
#[derive(Debug, Clone, Copy)]
pub struct PartitionLocalityQuantizedDataFactory<'a> {
    run: Option<&'a PartitionLocalitySortedRun>,
    model: &'a dyn FixedWidthVectorCodeModel,
    page: PartitionDataPageIdentity,
    model_digest: [u8; 32],
    encode_memory: IndexMemoryEstimate,
}

impl<'a> PartitionLocalityQuantizedDataFactory<'a> {
    pub fn new(
        run: Option<&'a PartitionLocalitySortedRun>,
        model: &'a dyn FixedWidthVectorCodeModel,
        page: PartitionDataPageIdentity,
    ) -> Result<Self> {
        let page = page.validate()?;
        let spec = model.spec();
        model.identity().validate()?;
        let code = model.code_shape()?.validate(spec)?;
        let encode_memory = model.encode_memory()?.validate()?;
        if page.representation != PartitionDataRepresentation::QuantizedCandidate
            || page.dimension != spec.dimension
            || page.representation_bytes != code.code_bytes_per_vector
            || encode_memory.retained_bytes != 0
        {
            return Err(contract(
                "locality run, quantization model, and data identity disagree",
            ));
        }
        if let Some(run) = run {
            let identity = run.identity();
            let shape = run.shape();
            if page.dimension != identity.dimension
                || page.partition_count != identity.partition_count
                || shape.dimension != page.dimension
                || shape.record_count == 0
            {
                return Err(contract(
                    "locality run, quantization model, and data identity disagree",
                ));
            }
        }
        let model_digest = decode_digest(&code.model_digest)?;
        Ok(Self {
            run,
            model,
            page,
            model_digest,
            encode_memory,
        })
    }

    pub fn record_count(&self) -> u64 {
        self.run.map_or(0, |run| run.shape().record_count)
    }

    pub fn representation_model_digest(&self) -> [u8; 32] {
        self.model_digest
    }
}

impl PartitionDataRecordFactory for PartitionLocalityQuantizedDataFactory<'_> {
    fn open(&self) -> Result<Box<dyn PartitionDataRecordSource + '_>> {
        Ok(Box::new(PartitionLocalityQuantizedDataSource {
            cursor: self
                .run
                .map(PartitionLocalitySortedRun::cursor)
                .transpose()?,
            model: self.model,
            page: self.page,
            ended: false,
        }))
    }

    fn transient_memory(&self) -> Result<IndexMemoryEstimate> {
        Ok(self.encode_memory)
    }
}

#[derive(Debug)]
struct PartitionLocalityQuantizedDataSource<'a> {
    cursor: Option<PartitionLocalityExternalRunCursor>,
    model: &'a dyn FixedWidthVectorCodeModel,
    page: PartitionDataPageIdentity,
    ended: bool,
}

impl PartitionDataRecordSource for PartitionLocalityQuantizedDataSource<'_> {
    fn next_record(&mut self) -> Result<Option<PartitionDataRecord>> {
        if self.ended {
            return Ok(None);
        }
        let Some(cursor) = self.cursor.as_mut() else {
            self.ended = true;
            return Ok(None);
        };
        let Some(record) = cursor.next_record()? else {
            self.ended = true;
            return Ok(None);
        };
        let mut representation = vec![0_u8; self.page.representation_bytes as usize];
        self.model
            .encode_code(&record.vector, &mut representation)?;
        let output = PartitionDataRecord {
            key: PartitionDataKey::new(
                record.key.tenant,
                record.key.partition_ordinal,
                record.key.locality_key,
                record.key.resource_id,
            ),
            source_commit: record.source_commit,
            representation,
        };
        output.validate(self.page)?;
        Ok(Some(output))
    }
}

#[derive(Debug)]
struct PartitionLocalityFp32DataSource {
    cursor: Option<PartitionLocalityExternalRunCursor>,
    page: PartitionDataPageIdentity,
    ended: bool,
}

impl PartitionDataRecordSource for PartitionLocalityFp32DataSource {
    fn next_record(&mut self) -> Result<Option<PartitionDataRecord>> {
        if self.ended {
            return Ok(None);
        }
        let Some(cursor) = self.cursor.as_mut() else {
            self.ended = true;
            return Ok(None);
        };
        let Some(record) = cursor.next_record()? else {
            self.ended = true;
            return Ok(None);
        };
        let key = PartitionDataKey::new(
            record.key.tenant,
            record.key.partition_ordinal,
            record.key.locality_key,
            record.key.resource_id,
        );
        PartitionDataRecord::from_fp32(key, record.source_commit, &record.vector, self.page)
            .map(Some)
    }
}

fn decode_digest(digest: &cognivium_common::Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(contract(
            "fixed-width code model digest is not canonical BLAKE3",
        ));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|hash| *hash.as_bytes())
        .map_err(|_| contract("fixed-width code model digest cannot be decoded"))
}
