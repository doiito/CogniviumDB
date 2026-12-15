//! A direction uses its final n+1 offsets as counts, then row ends, then row
//! starts. Reverse insertion preserves ascending edge ordinals within each row.
use super::{Offset, Result, corrupt, limit};

pub(super) struct AdjacencyBuilder<O> {
    offsets: Vec<O>,
    ordinals: Vec<u32>,
}

impl<O: Offset> AdjacencyBuilder<O> {
    pub(super) fn new(vertices: usize) -> Result<Self> {
        let count = vertices
            .checked_add(1)
            .ok_or_else(|| limit("adjacency offset count overflow"))?;
        let mut offsets = Vec::new();
        offsets
            .try_reserve_exact(count)
            .map_err(|_| limit("adjacency offset allocation failed"))?;
        offsets.resize(count, O::default());
        Ok(Self {
            offsets,
            ordinals: Vec::new(),
        })
    }

    fn row(&mut self, vertex: u32) -> Result<&mut O> {
        let index = vertex as usize;
        if index >= self.offsets.len() - 1 {
            return Err(corrupt("adjacency vertex ordinal exceeds dictionary"));
        }
        Ok(&mut self.offsets[index])
    }

    pub(super) fn count(&mut self, vertex: u32) -> Result<()> {
        let degree = self.row(vertex)?;
        *degree = (*degree)
            .into()
            .checked_add(1)
            .and_then(|value| O::try_from(value).ok())
            .ok_or_else(|| limit("adjacency degree overflow"))?;
        Ok(())
    }

    pub(super) fn prepare(&mut self, edges: usize) -> Result<()> {
        let mut total = 0_u64;
        // The unused trailing counter is zero, so its prefix is the total.
        for offset in &mut self.offsets {
            total = total
                .checked_add((*offset).into())
                .ok_or_else(|| limit("adjacency offset overflow"))?;
            *offset = O::try_from(total).map_err(|_| limit("adjacency offset overflow"))?;
        }
        let length =
            usize::try_from(total).map_err(|_| limit("adjacency count exceeds address space"))?;
        if length > edges {
            return Err(corrupt("adjacency count exceeds edge count"));
        }
        self.ordinals
            .try_reserve_exact(length)
            .map_err(|_| limit("adjacency ordinal allocation failed"))?;
        self.ordinals.resize(length, 0);
        Ok(())
    }

    pub(super) fn place(&mut self, vertex: u32, ordinal: u32) -> Result<()> {
        let end = self.row(vertex)?;
        let start = (*end)
            .into()
            .checked_sub(1)
            .ok_or_else(|| corrupt("adjacency cursor underflow"))?;
        *end = O::try_from(start).map_err(|_| limit("adjacency offset overflow"))?;
        let slot =
            usize::try_from(start).map_err(|_| limit("adjacency offset exceeds address space"))?;
        *self
            .ordinals
            .get_mut(slot)
            .ok_or_else(|| corrupt("adjacency cursor is out of range"))? = ordinal;
        Ok(())
    }

    pub(super) fn finish(self) -> (Vec<O>, Vec<u32>) {
        (self.offsets, self.ordinals)
    }
}

#[cfg(test)]
mod tests;
