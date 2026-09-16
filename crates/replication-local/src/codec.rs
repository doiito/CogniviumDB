use std::{collections::BTreeSet, sync::Arc};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecKey, PageCodecRegistry, PageCodecRuntime,
};
use cognivium_replication_api::{ReplicationBatch, ReplicationCodec, ReplicationPage};

use crate::{corrupt, format::visit_decoded_page};

// Decoded length already has a hard 64 MiB format cap. This ratio separately
// rejects tiny hostile inputs before invoking a decoder while preserving valid
// highly-compressible pages.
const MAXIMUM_EXPANSION_RATIO: usize = 65_536;

pub(crate) fn codec_key(codec: ReplicationCodec) -> PageCodecKey {
    match codec {
        ReplicationCodec::Raw => PageCodecKey::raw(),
        ReplicationCodec::AdaptiveLz4Fast => PageCodecKey::lz4_fast(),
        ReplicationCodec::AdaptiveZstdLevel1 => PageCodecKey::zstd_level1(),
    }
}

pub(crate) fn validate_page_shape(page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
    if encoded.len() != page.encoded_bytes as usize
        || encoded.is_empty()
        || page.decoded_bytes == 0
        || page.encoded_bytes > cognivium_replication_api::MAX_REPLICATION_PAGE_BYTES
        || page.decoded_bytes > cognivium_replication_api::MAX_REPLICATION_PAGE_BYTES
    {
        return Err(corrupt(
            "replication page length disagrees with its descriptor",
        ));
    }
    match page.codec {
        ReplicationCodec::Raw if page.encoded_bytes != page.decoded_bytes => Err(corrupt(
            "raw replication page encoded and decoded lengths differ",
        )),
        ReplicationCodec::Raw => Ok(()),
        _ if (page.decoded_bytes as usize)
            > (page.encoded_bytes as usize).saturating_mul(MAXIMUM_EXPANSION_RATIO) =>
        {
            Err(corrupt(
                "replication page expansion ratio exceeds its hard limit",
            ))
        }
        _ => Ok(()),
    }
}

#[derive(Debug)]
pub(crate) struct PageDecoder {
    pool: Option<PageCodecDecoderPool>,
    maximum_decoded_bytes: usize,
    _memory: MemoryReservation,
}

impl PageDecoder {
    pub(crate) fn with_builtins(
        batch: &ReplicationBatch,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        Self::new(batch, Arc::new(PageCodecRegistry::with_builtins()), memory)
    }

    pub(crate) fn new(
        batch: &ReplicationBatch,
        registry: Arc<PageCodecRegistry>,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        batch.validate()?;
        let maximum_decoded_bytes = batch
            .pages
            .iter()
            .map(|page| page.decoded_bytes as usize)
            .max()
            .ok_or_else(|| corrupt("replication package has no pages"))?;
        let (codecs, session_bytes, total) = decoder_memory_plan(batch, &registry)?;
        let reservation = memory.reserve(total)?;
        let pool = if codecs.is_empty() {
            None
        } else {
            let runtime =
                PageCodecRuntime::new(registry, SharedMemoryBudget::new(session_bytes.max(1)))?;
            let mut pool = PageCodecDecoderPool::with_runtime(runtime);
            for key in codecs {
                pool.prepare(key, maximum_decoded_bytes)
                    .map_err(map_unavailable)?;
            }
            Some(pool)
        };
        Ok(Self {
            pool,
            maximum_decoded_bytes,
            _memory: reservation,
        })
    }

    pub(crate) fn visit(
        &mut self,
        page: &ReplicationPage,
        encoded: &[u8],
        visitor: &mut impl FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<()> {
        validate_page_shape(page, encoded)?;
        if page.codec == ReplicationCodec::Raw {
            return visit_decoded_page(page, encoded, visitor);
        }
        let decoded = self
            .pool
            .as_mut()
            .ok_or_else(|| corrupt("replication compressed page has no decoder"))?
            .decode(
                codec_key(page.codec),
                encoded,
                page.decoded_bytes as usize,
                self.maximum_decoded_bytes,
                MAXIMUM_EXPANSION_RATIO,
            )
            .map_err(map_decode)?;
        visit_decoded_page(page, &decoded, visitor)
    }
}

pub(crate) fn builtin_decoder_memory_upper_bound(batch: &ReplicationBatch) -> Result<usize> {
    decoder_memory_plan(batch, &PageCodecRegistry::with_builtins()).map(|(_, _, total)| total)
}

fn decoder_memory_plan(
    batch: &ReplicationBatch,
    registry: &PageCodecRegistry,
) -> Result<(BTreeSet<PageCodecKey>, usize, usize)> {
    batch.validate()?;
    let maximum_decoded_bytes = batch
        .pages
        .iter()
        .map(|page| page.decoded_bytes as usize)
        .max()
        .ok_or_else(|| corrupt("replication package has no pages"))?;
    let codecs = batch
        .pages
        .iter()
        .filter(|page| page.codec != ReplicationCodec::Raw)
        .map(|page| codec_key(page.codec))
        .collect::<BTreeSet<_>>();
    let mut session_bytes = 0usize;
    for key in &codecs {
        let codec = registry.require(*key).map_err(map_unavailable)?;
        session_bytes = session_bytes
            .checked_add(codec.decoder_session_memory_bound(maximum_decoded_bytes)?)
            .ok_or_else(|| memory_error("replication decoder session memory overflows"))?;
    }
    let decoded_buffer_bytes = if codecs.is_empty() {
        0
    } else {
        maximum_decoded_bytes
    };
    let total = decoded_buffer_bytes
        .checked_add(session_bytes)
        .ok_or_else(|| memory_error("replication decoder memory bound overflows"))?;
    Ok((codecs, session_bytes, total))
}

fn map_unavailable(value: StableError) -> StableError {
    if value.code == "PAGE_CODEC_UNAVAILABLE" {
        StableError::new("REPLICATION_CODEC_UNAVAILABLE", value.message)
    } else {
        value
    }
}

fn map_decode(value: StableError) -> StableError {
    match value.code.as_str() {
        "PAGE_CODEC_UNAVAILABLE" => map_unavailable(value),
        "PAGE_CODEC_MEMORY_LIMIT" | "PAGE_CODEC_MEMORY_CONTRACT" => value,
        _ => corrupt(format!(
            "replication page codec rejected encoded bytes: {value}"
        )),
    }
}

fn memory_error(message: &str) -> StableError {
    StableError::new("REPLICATION_CODEC_MEMORY", message)
}
