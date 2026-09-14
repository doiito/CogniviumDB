use cognivium_common::{
    Result,
    range_watermark::{RangeWatermarks, WatermarkBand},
};
use cognivium_types::{CommitSeq, ResourceId};

use super::Manifest;
use crate::{LocalStorageConfig, corrupt};

pub(crate) type CoverageMap = RangeWatermarks<ResourceId, CommitSeq>;

pub(crate) fn uniform_coverage(
    version: u16,
    watermark: CommitSeq,
) -> Option<Vec<WatermarkBand<ResourceId, CommitSeq>>> {
    matches!(version, 5 | 6).then(|| {
        vec![WatermarkBand {
            start: None,
            end: None,
            watermark,
        }]
    })
}

pub(crate) fn coverage_map(
    manifest: &Manifest,
    config: &LocalStorageConfig,
) -> Result<CoverageMap> {
    let result = match (&manifest.range_watermarks, manifest.format_version) {
        (None, 4) => {
            CoverageMap::uniform(manifest.base_watermark, config.max_range_watermark_bands)?
        }
        (Some(bands), 5 | 6) => {
            if bands.len() > config.max_range_watermark_bands {
                return Err(corrupt("range coverage exceeds its band limit"));
            }
            for key in bands
                .iter()
                .flat_map(|band| band.start.iter().chain(&band.end))
            {
                if key.as_str().len() > config.columnar.max_resource_id_bytes
                    || ResourceId::parse(key.as_str()).is_err()
                {
                    return Err(corrupt("range coverage contains an invalid key bound"));
                }
            }
            CoverageMap::from_bands(bands.clone(), config.max_range_watermark_bands)
                .map_err(|_| corrupt("range coverage is not a canonical partition"))?
        }
        _ => return Err(corrupt("Manifest version and range coverage disagree")),
    };
    if result.minimum() < manifest.base_watermark
        || result.maximum() > manifest.durable_delta_watermark
    {
        return Err(corrupt(
            "range watermarks are outside the complete durable coverage",
        ));
    }
    Ok(result)
}
