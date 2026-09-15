use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::GraphProjection;

pub(crate) fn ordinal(value: usize) -> Result<u32> {
    u32::try_from(value)
        .map_err(|_| StableError::new("GRAPH_ANALYTICS_LIMIT", "vertex ordinal exceeds u32"))
}

pub(crate) fn undirected_neighbors(graph: &GraphProjection, vertex: u32) -> Result<Vec<u32>> {
    let outgoing = graph.outgoing(vertex)?;
    let incoming = graph.incoming(vertex)?;
    let mut neighbors = Vec::with_capacity(outgoing.len().saturating_add(incoming.len()));
    neighbors.extend_from_slice(outgoing);
    neighbors.extend_from_slice(incoming);
    neighbors.sort_unstable();
    neighbors.dedup();
    Ok(neighbors)
}

pub(crate) fn stable_order(count: usize, seed: u64, salt: u64) -> Vec<usize> {
    let mut values = (0..count).collect::<Vec<_>>();
    values.sort_unstable_by_key(|ordinal| {
        let input = u64::try_from(*ordinal).unwrap_or(u64::MAX) ^ seed ^ salt;
        (splitmix64(input), *ordinal)
    });
    values
}

pub(crate) const fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}
