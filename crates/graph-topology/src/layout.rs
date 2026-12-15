use super::{BTreeMap, TopologyEntry};

// Only these two representations are exposed, through fixed-width aliases.
pub trait Offset: Copy + Ord + Default + Into<u64> + TryFrom<u64> {}
impl Offset for u64 {}
impl Offset for u32 {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyParts<V, E, O> {
    pub vertices: Vec<V>,
    pub edges: Vec<TopologyEntry<E>>,
    pub csr_offsets: Vec<O>,
    pub csr_edge_ordinals: Vec<u32>,
    pub csc_offsets: Vec<O>,
    pub csc_edge_ordinals: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrCscTopology<V, E, O> {
    pub(super) parts: TopologyParts<V, E, O>,
    pub(super) vertex_lookup: BTreeMap<V, u32>,
    pub(super) edge_lookup: BTreeMap<E, u32>,
}
