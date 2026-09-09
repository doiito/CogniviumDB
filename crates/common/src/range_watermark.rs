//! Validated, immutable spatial watermarks; no storage or transaction ownership.
use std::cmp::Ordering;
use std::sync::Arc;

use crate::{Result, StableError};

#[cfg(test)]
mod tests;

/// Half-open key interval. None is negative infinity at start, positive at end.
/// Construction validates order; deserialized wire values must use `new`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange<K> {
    start: Option<K>,
    end: Option<K>,
}

impl<K: Ord> KeyRange<K> {
    pub fn new(start: Option<K>, end: Option<K>) -> Result<Self> {
        if start
            .as_ref()
            .zip(end.as_ref())
            .is_some_and(|(a, b)| a >= b)
        {
            return Err(StableError::new(
                "INVALID_KEY_RANGE",
                "key range must be nonempty and increasing",
            ));
        }
        Ok(Self { start, end })
    }

    pub fn all() -> Self {
        Self {
            start: None,
            end: None,
        }
    }

    pub fn start(&self) -> Option<&K> {
        self.start.as_ref()
    }
    pub fn end(&self) -> Option<&K> {
        self.end.as_ref()
    }

    pub fn contains(&self, key: &K) -> bool {
        self.start.as_ref().is_none_or(|start| start <= key)
            && self.end.as_ref().is_none_or(|end| key < end)
    }
}

/// Untrusted wire data until accepted by `RangeWatermarks::from_bands`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatermarkBand<K, V> {
    pub start: Option<K>,
    pub end: Option<K>,
    pub watermark: V,
}

/// Canonical coverage of the entire key space. Cloning shares an immutable root.
/// The entry limit is not a budget for allocations owned by K or a process RSS cap.
#[derive(Debug, Clone)]
pub struct RangeWatermarks<K, V> {
    bands: Arc<Vec<WatermarkBand<K, V>>>,
    maximum_bands: usize,
    minimum: V,
    maximum: V,
}

impl<K: Ord, V: Ord + Copy> RangeWatermarks<K, V> {
    pub fn uniform(watermark: V, maximum_bands: usize) -> Result<Self> {
        check_limit::<K, V>(maximum_bands)?;
        Self::from_bands(
            vec![WatermarkBand {
                start: None,
                end: None,
                watermark,
            }],
            maximum_bands,
        )
    }

    pub fn from_bands(bands: Vec<WatermarkBand<K, V>>, maximum_bands: usize) -> Result<Self> {
        check_limit::<K, V>(maximum_bands)?;
        if bands.is_empty() || bands.len() > maximum_bands {
            return Err(limit("coverage band count is empty or exceeds its limit"));
        }
        for (index, band) in bands.iter().enumerate() {
            KeyRange::new(band.start.as_ref(), band.end.as_ref())?;
            if (index == 0) != band.start.is_none()
                || (index + 1 == bands.len()) != band.end.is_none()
            {
                return Err(invalid(
                    "only the first start and last end must be unbounded",
                ));
            }
            if index > 0
                && (bands[index - 1].end != band.start
                    || bands[index - 1].watermark == band.watermark)
            {
                return Err(invalid(
                    "coverage must be contiguous with unequal adjacent watermarks",
                ));
            }
        }
        let minimum = bands
            .iter()
            .map(|band| band.watermark)
            .min()
            .expect("nonempty coverage");
        let maximum = bands
            .iter()
            .map(|band| band.watermark)
            .max()
            .expect("nonempty coverage");
        Ok(Self {
            bands: Arc::new(bands),
            maximum_bands,
            minimum,
            maximum,
        })
    }

    pub fn bands(&self) -> &[WatermarkBand<K, V>] {
        &self.bands
    }
    pub fn maximum_bands(&self) -> usize {
        self.maximum_bands
    }
    pub fn minimum(&self) -> V {
        self.minimum
    }
    pub fn maximum(&self) -> V {
        self.maximum
    }

    pub fn watermark(&self, key: &K) -> V {
        let index = self
            .bands
            .partition_point(|band| band.end.as_ref().is_some_and(|end| end <= key));
        self.bands[index].watermark
    }

    fn intersecting_indices(&self, range: &KeyRange<K>) -> std::ops::Range<usize> {
        let start = range.start.as_ref().map_or(0, |start| {
            self.bands
                .partition_point(|band| band.end.as_ref().is_some_and(|end| end <= start))
        });
        let end = range.end.as_ref().map_or(self.bands.len(), |end| {
            self.bands
                .partition_point(|band| band.start.as_ref().is_none_or(|start| start < end))
        });
        start..end
    }

    pub fn intersecting(&self, range: &KeyRange<K>) -> &[WatermarkBand<K, V>] {
        &self.bands[self.intersecting_indices(range)]
    }

    /// Compare only overlapping pieces; different but equivalent boundaries work.
    pub fn agrees_on(&self, other: &Self, range: &KeyRange<K>) -> bool {
        self.compare_on(other, range, |new, old| new == old)
    }

    pub fn dominates_on(&self, other: &Self, range: &KeyRange<K>) -> bool {
        self.compare_on(other, range, |new, old| new >= old)
    }

    fn compare_on(
        &self,
        other: &Self,
        range: &KeyRange<K>,
        accepts: impl Fn(V, V) -> bool,
    ) -> bool {
        let left = self.intersecting(range);
        let right = other.intersecting(range);
        let (mut i, mut j) = (0, 0);
        while i < left.len() && j < right.len() {
            if !accepts(left[i].watermark, right[j].watermark) {
                return false;
            }
            match upper_order(left[i].end.as_ref(), right[j].end.as_ref()) {
                Ordering::Less => i += 1,
                Ordering::Greater => j += 1,
                Ordering::Equal => {
                    i += 1;
                    j += 1;
                }
            }
        }
        true
    }
}

impl<K: Ord + Clone, V: Ord + Copy> RangeWatermarks<K, V> {
    /// Atomically produce a new canonical root. Rejection never changes `self`.
    pub fn advance(&self, range: &KeyRange<K>, watermark: V) -> Result<Self> {
        let indices = self.intersecting_indices(range);
        let affected = &self.bands[indices.clone()];
        if affected.iter().any(|band| band.watermark > watermark) {
            return Err(StableError::new(
                "RANGE_WATERMARK_REGRESSION",
                "a range watermark cannot move backwards",
            ));
        }
        if affected.iter().all(|band| band.watermark == watermark) {
            return Ok(self.clone());
        }
        let capacity = self
            .bands
            .len()
            .checked_add(2)
            .ok_or_else(|| limit("coverage split count overflow"))?
            .min(self.maximum_bands);
        let mut bands: Vec<WatermarkBand<K, V>> = Vec::new();
        bands
            .try_reserve_exact(capacity)
            .map_err(|_| limit("coverage allocation failed"))?;
        let mut append = |band: WatermarkBand<K, V>| -> Result<()> {
            if let Some(last) = bands.last_mut() {
                if last.watermark == band.watermark {
                    last.end = band.end;
                    return Ok(());
                }
            }
            if bands.len() == self.maximum_bands {
                return Err(limit("coverage split exceeds band limit"));
            }
            bands.push(band);
            Ok(())
        };
        for band in &self.bands[..indices.start] {
            append(band.clone())?;
        }
        let first = affected.first().expect("range intersects coverage");
        if first.start != range.start {
            append(WatermarkBand {
                start: first.start.clone(),
                end: range.start.clone(),
                watermark: first.watermark,
            })?;
        }
        append(WatermarkBand {
            start: range.start.clone(),
            end: range.end.clone(),
            watermark,
        })?;
        let last = affected.last().expect("range intersects coverage");
        if last.end != range.end {
            append(WatermarkBand {
                start: range.end.clone(),
                end: last.end.clone(),
                watermark: last.watermark,
            })?;
        }
        for band in &self.bands[indices.end..] {
            append(band.clone())?;
        }
        Self::from_bands(bands, self.maximum_bands)
    }
}

fn upper_order<K: Ord>(left: Option<&K>, right: Option<&K>) -> Ordering {
    match (left, right) {
        (Some(a), Some(b)) => a.cmp(b),
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (None, None) => Ordering::Equal,
    }
}

fn check_limit<K, V>(count: usize) -> Result<()> {
    if count == 0
        || count
            .checked_mul(std::mem::size_of::<WatermarkBand<K, V>>())
            .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        return Err(limit("coverage bound exceeds the address space or is zero"));
    }
    Ok(())
}

fn invalid(message: &'static str) -> StableError {
    StableError::new("INVALID_RANGE_COVERAGE", message)
}
fn limit(message: &'static str) -> StableError {
    StableError::new("RANGE_COVERAGE_LIMIT", message)
}
