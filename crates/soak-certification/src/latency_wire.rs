use cognivium_common::Result;

use crate::fixed_wire::{put_u32, put_u64, read_u32, read_u64};
use crate::latency::{LATENCY_BUCKETS, LatencyHistogram, OperationLatencySet};

pub(crate) const HISTOGRAM_BYTES: usize = 32 + LATENCY_BUCKETS * 4;
pub(crate) const LATENCY_SET_BYTES: usize = HISTOGRAM_BYTES * 3;

pub(crate) fn encode(output: &mut [u8], offset: usize, value: &OperationLatencySet) {
    encode_histogram(output, offset, value.query());
    encode_histogram(output, offset + HISTOGRAM_BYTES, value.write());
    encode_histogram(output, offset + HISTOGRAM_BYTES * 2, value.maintenance());
}

pub(crate) fn decode(input: &[u8], offset: usize) -> Result<OperationLatencySet> {
    Ok(OperationLatencySet::from_wire(
        decode_histogram(input, offset)?,
        decode_histogram(input, offset + HISTOGRAM_BYTES)?,
        decode_histogram(input, offset + HISTOGRAM_BYTES * 2)?,
    ))
}

fn encode_histogram(output: &mut [u8], offset: usize, value: &LatencyHistogram) {
    put_u64(output, offset, value.count());
    put_u64(output, offset + 8, value.sum_ns());
    put_u64(output, offset + 16, value.minimum_ns());
    put_u64(output, offset + 24, value.maximum_ns());
    for (index, count) in value.buckets().iter().copied().enumerate() {
        put_u32(output, offset + 32 + index * 4, count);
    }
}

fn decode_histogram(input: &[u8], offset: usize) -> Result<LatencyHistogram> {
    let mut buckets = Box::new([0_u32; LATENCY_BUCKETS]);
    for (index, value) in buckets.iter_mut().enumerate() {
        *value = read_u32(input, offset + 32 + index * 4)?;
    }
    LatencyHistogram::from_wire(
        read_u64(input, offset)?,
        read_u64(input, offset + 8)?,
        read_u64(input, offset + 16)?,
        read_u64(input, offset + 24)?,
        buckets,
    )
}
