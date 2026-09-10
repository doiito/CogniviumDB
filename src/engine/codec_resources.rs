use cognivium_page_codec::{PageCodecKey, PageCodecRegistry};
use cognivium_storage_columnar::PayloadCompression;

use super::*;

pub(super) fn validate_page_codec_resource_config(config: &DatabaseConfig) -> Result<()> {
    let registry = PageCodecRegistry::with_builtins();
    let limit = config.resources.page_codec_session_hard_bytes;

    if let Some(key) = compression_key(config.storage.columnar.payload_compression) {
        validate_session_capacity(
            &registry,
            key,
            config.storage.columnar.payload_page_bytes,
            limit,
            "columnar payload",
        )?;
    }
    if config.recovery.pack.compression
        == cognivium_recovery_pack_local::PackCompression::AdaptiveZstdLevel1
    {
        validate_session_capacity(
            &registry,
            PageCodecKey::zstd_level1(),
            config
                .recovery
                .pack
                .maximum_decoded_page_bytes()
                .map_err(resource_error)?,
            limit,
            "recovery pack",
        )?;
    }
    Ok(())
}

fn compression_key(compression: PayloadCompression) -> Option<PageCodecKey> {
    match compression {
        PayloadCompression::Raw => None,
        PayloadCompression::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        PayloadCompression::Adaptive {
            codec_id,
            codec_version,
        } => Some(PageCodecKey::new(codec_id, codec_version)),
    }
}

fn validate_session_capacity(
    registry: &PageCodecRegistry,
    key: PageCodecKey,
    maximum_decoded_bytes: usize,
    limit: usize,
    purpose: &str,
) -> Result<()> {
    let codec = registry.codec(key).ok_or_else(|| {
        Error::InvalidInput(format!(
            "{purpose} page codec ({}, {}) is not registered",
            key.id, key.version
        ))
    })?;
    let encoder = codec
        .encoder_session_memory_bound(maximum_decoded_bytes)
        .map_err(resource_error)?;
    let decoder = codec
        .decoder_session_memory_bound(maximum_decoded_bytes)
        .map_err(resource_error)?;
    let required = encoder.max(decoder);
    if required == 0 || required > limit {
        return Err(Error::InvalidInput(format!(
            "{purpose} page codec requires {required} session bytes but the configured limit is {limit}"
        )));
    }
    Ok(())
}
