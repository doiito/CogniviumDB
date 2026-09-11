use cognivium_page_codec::{CompressionProbeRegistry, PageCodecKey, PageCodecRegistry};
use cognivium_storage_columnar::PayloadCompression;

use super::*;

pub(super) fn validate_page_codec_resource_config(config: &DatabaseConfig) -> Result<()> {
    let registry = PageCodecRegistry::with_builtins();
    let probes = CompressionProbeRegistry::with_builtins();
    let limit = config.resources.page_codec_session_hard_bytes;

    if let Some(key) = compression_key(config.storage.columnar.payload_compression) {
        validate_probe(
            &probes,
            config.storage.columnar.payload_compression_probe,
            "columnar payload",
        )?;
        validate_session_capacity(
            &registry,
            key,
            config.storage.columnar.payload_page_bytes,
            limit,
            "columnar payload",
        )?;
    }
    let pack_codec = match config.recovery.pack.compression {
        cognivium_recovery_pack_local::PackCompression::Raw => None,
        cognivium_recovery_pack_local::PackCompression::AdaptiveZstdLevel1 => {
            Some(PageCodecKey::zstd_level1())
        }
        cognivium_recovery_pack_local::PackCompression::AdaptiveLz4Fast => {
            Some(PageCodecKey::lz4_fast())
        }
    };
    if let Some(key) = pack_codec {
        validate_probe(
            &probes,
            config.recovery.pack.compression_probe,
            "recovery pack",
        )?;
        validate_session_capacity(
            &registry,
            key,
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

fn validate_probe(
    registry: &CompressionProbeRegistry,
    key: cognivium_page_codec::CompressionProbeKey,
    purpose: &str,
) -> Result<()> {
    if registry.probe(key).is_none() {
        return Err(Error::InvalidInput(format!(
            "{purpose} compression probe ({}, {}) is not registered",
            key.id, key.version
        )));
    }
    Ok(())
}

pub(super) fn validate_columnar_read_memory_resource_config(config: &DatabaseConfig) -> Result<()> {
    let maximum_encode =
        cognivium_storage_columnar::maximum_encode_memory_bytes(&config.storage.columnar)
            .map_err(resource_error)?;
    for (purpose, limit) in [
        (
            "row-group cache",
            config.storage.columnar.max_cached_row_group_bytes,
        ),
        (
            "point-filter cache",
            config.storage.columnar.max_filter_cache_bytes,
        ),
        (
            "row-group source buffer",
            config.storage.columnar.max_row_group_bytes,
        ),
        ("columnar writer", maximum_encode),
    ] {
        config
            .resources
            .validate_child_memory_limit(limit)
            .map_err(|error| {
                Error::InvalidInput(format!(
                    "{purpose} memory limit is incompatible with the process parent: {}",
                    error.message
                ))
            })?;
    }
    Ok(())
}

fn compression_key(compression: PayloadCompression) -> Option<PageCodecKey> {
    match compression {
        PayloadCompression::Raw => None,
        PayloadCompression::AdaptiveZstdLevel1 => Some(PageCodecKey::zstd_level1()),
        PayloadCompression::AdaptiveLz4Fast => Some(PageCodecKey::lz4_fast()),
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
