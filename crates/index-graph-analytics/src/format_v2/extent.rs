use std::io;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;

use super::{corrupt, limit};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ExtentReadReceipt {
    pub(crate) logical_reads: u64,
    pub(crate) backend_reads: u64,
    pub(crate) backend_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct ExtentReader<'a> {
    source: &'a dyn ArtifactByteSource,
    limit: u64,
    extent_bytes: u32,
    extent_start: u64,
    extent: Vec<u8>,
    receipt: ExtentReadReceipt,
}

#[derive(Debug)]
pub(crate) struct ExtentReadPlanner {
    limit: u64,
    extent_bytes: u32,
    cached: Option<(u64, u64)>,
    receipt: ExtentReadReceipt,
}

impl ExtentReadPlanner {
    pub(crate) fn new(limit: u64, page_bytes: u32, extent_bytes: u32) -> Result<Self> {
        validate_spec(page_bytes, extent_bytes)?;
        Ok(Self {
            limit,
            extent_bytes,
            cached: None,
            receipt: ExtentReadReceipt::default(),
        })
    }

    pub(crate) fn read(&mut self, offset: u64, bytes: usize) -> Result<()> {
        self.receipt.logical_reads = add(self.receipt.logical_reads, 1)?;
        if bytes > self.extent_bytes as usize {
            return Err(limit("one planned v2 logical read exceeds extent capacity"));
        }
        let end = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("planned v2 extent logical range overflow"))?;
        let cached = self
            .cached
            .is_some_and(|(start, cached_end)| offset >= start && end <= cached_end);
        if !cached {
            if end > self.limit {
                return Err(corrupt(
                    "planned v2 extent logical range crosses file limit",
                ));
            }
            let read_bytes = self
                .limit
                .checked_sub(offset)
                .ok_or_else(|| corrupt("planned v2 extent offset exceeds file limit"))?
                .min(u64::from(self.extent_bytes));
            let cached_end = offset
                .checked_add(read_bytes)
                .ok_or_else(|| corrupt("planned v2 cached extent range overflow"))?;
            self.cached = Some((offset, cached_end));
            self.receipt.backend_reads = add(self.receipt.backend_reads, 1)?;
            self.receipt.backend_bytes = add(self.receipt.backend_bytes, read_bytes)?;
        }
        Ok(())
    }

    pub(crate) const fn receipt(&self) -> ExtentReadReceipt {
        self.receipt
    }
}

impl<'a> ExtentReader<'a> {
    pub(crate) fn new(
        source: &'a dyn ArtifactByteSource,
        limit: u64,
        page_bytes: u32,
        extent_bytes: u32,
    ) -> Result<Self> {
        if limit > source.len() {
            return Err(limit_error("v2 extent reader limit exceeds its source"));
        }
        validate_spec(page_bytes, extent_bytes)?;
        Ok(Self {
            source,
            limit,
            extent_bytes,
            extent_start: 0,
            extent: Vec::new(),
            receipt: ExtentReadReceipt::default(),
        })
    }

    pub(crate) fn read(&mut self, offset: u64, bytes: usize) -> Result<Vec<u8>> {
        self.receipt.logical_reads = add(self.receipt.logical_reads, 1)?;
        if bytes > self.extent_bytes as usize {
            return Err(limit("one v2 logical read exceeds extent capacity"));
        }
        let end = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("v2 extent logical range overflow"))?;
        let cached_end = self
            .extent_start
            .checked_add(self.extent.len() as u64)
            .ok_or_else(|| corrupt("v2 cached extent range overflow"))?;
        if offset < self.extent_start || end > cached_end {
            if end > self.limit {
                return Err(corrupt("v2 extent logical range crosses file limit"));
            }
            let available = self
                .limit
                .checked_sub(offset)
                .ok_or_else(|| corrupt("v2 extent offset exceeds file limit"))?;
            let read_bytes = available.min(u64::from(self.extent_bytes));
            let read_bytes = usize::try_from(read_bytes)
                .map_err(|_| limit("v2 extent length exceeds address space"))?;
            self.extent.clear();
            self.extent
                .try_reserve_exact(read_bytes)
                .map_err(|_| limit("v2 extent allocation failed"))?;
            self.extent.resize(read_bytes, 0);
            self.source
                .read_exact_at(offset, &mut self.extent)
                .map_err(io_error)?;
            self.extent_start = offset;
            self.receipt.backend_reads = add(self.receipt.backend_reads, 1)?;
            self.receipt.backend_bytes = add(self.receipt.backend_bytes, read_bytes as u64)?;
        }
        let start = usize::try_from(
            offset
                .checked_sub(self.extent_start)
                .ok_or_else(|| corrupt("v2 cached extent offset underflow"))?,
        )
        .map_err(|_| corrupt("v2 cached extent offset exceeds address space"))?;
        let end = start
            .checked_add(bytes)
            .ok_or_else(|| corrupt("v2 cached extent slice overflow"))?;
        self.extent
            .get(start..end)
            .map(<[u8]>::to_vec)
            .ok_or_else(|| corrupt("v2 cached extent is truncated"))
    }

    pub(crate) const fn receipt(&self) -> ExtentReadReceipt {
        self.receipt
    }
}

fn validate_spec(page_bytes: u32, extent_bytes: u32) -> Result<()> {
    if !(32 * 1024..=64 * 1024).contains(&page_bytes)
        || !(256 * 1024..=4 * 1024 * 1024).contains(&extent_bytes)
        || extent_bytes % page_bytes != 0
    {
        return Err(limit_error("v2 extent reader specification is invalid"));
    }
    Ok(())
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("v2 extent metric overflow"))
}

fn limit_error(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

fn io_error(error: io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        stable.clone()
    } else {
        StableError::new("GRAPH_ANALYTICS_V2_IO", error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Debug)]
    struct CountingSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(&self.bytes[start..end]);
            Ok(())
        }
    }

    #[test]
    fn adjacent_logical_reads_share_one_hdd_extent() {
        let source = CountingSource {
            bytes: vec![7; 1024 * 1024],
            calls: AtomicU64::new(0),
        };
        let mut reader = ExtentReader::new(&source, source.len(), 32 * 1024, 256 * 1024).unwrap();
        assert_eq!(reader.read(128, 128).unwrap(), vec![7; 128]);
        assert_eq!(reader.read(256, 32 * 1024).unwrap(), vec![7; 32 * 1024]);
        assert_eq!(
            reader.read(40 * 1024, 32 * 1024).unwrap(),
            vec![7; 32 * 1024]
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(reader.receipt().backend_reads, 1);
        assert_eq!(reader.receipt().logical_reads, 3);
        assert_eq!(reader.receipt().backend_bytes, 256 * 1024);

        let mut planner = ExtentReadPlanner::new(1024 * 1024, 32 * 1024, 256 * 1024).unwrap();
        planner.read(128, 128).unwrap();
        planner.read(256, 32 * 1024).unwrap();
        planner.read(40 * 1024, 32 * 1024).unwrap();
        assert_eq!(planner.receipt(), reader.receipt());
    }
}
