//! Bounded authenticated value multi-proofs. Shared tree nodes are fetched,
//! hashed and decoded once per frontier while every key still pays route work.

use std::mem;

use cognivium_common::{MemoryReservation, ResourceBudget, SharedMemoryBudget};

use crate::{
    MAXIMUM_BATCH_KEYS, MAXIMUM_NODE_BYTES, MapError, MapKey, NodeDigest, NodeSource, budget_error,
    empty_root, format,
};

const KEY_SHAPE_BYTES: usize = 512;
const ALLOCATION_OVERHEAD_BYTES: usize = 4 * mem::size_of::<usize>();

struct ValueState {
    key: MapKey,
    expected: NodeDigest,
    previous_bit: Option<u16>,
    mask: MapKey,
    bits: MapKey,
    terminal: bool,
    value: Option<Vec<u8>>,
}

/// Root-bound membership or absence results in the caller's original order.
/// Debug output never exposes keys or authenticated values.
pub struct AuthenticatedValues {
    states: Vec<ValueState>,
    input_to_unique: Vec<usize>,
    _ownership: MemoryReservation,
}

impl std::fmt::Debug for AuthenticatedValues {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthenticatedValues")
            .field("inputs", &self.input_to_unique.len())
            .field("unique_keys", &self.states.len())
            .finish_non_exhaustive()
    }
}

impl AuthenticatedValues {
    pub fn load(
        root: NodeDigest,
        keys: &[MapKey],
        source: &dyn NodeSource,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<Self, MapError> {
        work.check_deadline().map_err(budget_error)?;
        if keys.len() > MAXIMUM_BATCH_KEYS {
            return Err(MapError::BoundaryExceeded);
        }
        let mut ownership = memory
            .reserve(owned_shape_bytes(keys.len())?)
            .map_err(|_| MapError::MemoryBudgetExceeded)?;
        let mut ordinals = fallible_vec(keys.len())?;
        ordinals.extend(0..keys.len());
        ordinals.sort_unstable_by(|left, right| {
            keys[*left].cmp(&keys[*right]).then_with(|| left.cmp(right))
        });
        let mut states = fallible_vec(keys.len())?;
        let mut input_to_unique = fallible_vec(keys.len())?;
        input_to_unique.resize(keys.len(), 0);
        for input in ordinals {
            let unique = if states
                .last()
                .is_none_or(|state: &ValueState| state.key != keys[input])
            {
                states.push(ValueState {
                    key: keys[input],
                    expected: root,
                    previous_bit: None,
                    mask: [0; 32],
                    bits: [0; 32],
                    terminal: root == empty_root(),
                    value: None,
                });
                states.len() - 1
            } else {
                states.len() - 1
            };
            input_to_unique[input] = unique;
        }
        while states.iter().any(|state| !state.terminal) {
            load_frontier(source, &mut states, &mut ownership, work)?;
        }
        work.check_deadline().map_err(budget_error)?;
        reconcile_retained_ownership(&states, &input_to_unique, &mut ownership)?;
        Ok(Self {
            states,
            input_to_unique,
            _ownership: ownership,
        })
    }

    pub fn len(&self) -> usize {
        self.input_to_unique.len()
    }

    pub fn is_empty(&self) -> bool {
        self.input_to_unique.is_empty()
    }

    pub fn key(&self, index: usize) -> Option<&MapKey> {
        self.input_to_unique
            .get(index)
            .and_then(|unique| self.states.get(*unique))
            .map(|state| &state.key)
    }

    pub fn value(&self, index: usize) -> Option<Option<&[u8]>> {
        self.input_to_unique
            .get(index)
            .and_then(|unique| self.states.get(*unique))
            .map(|state| state.value.as_deref())
    }

    #[cfg(test)]
    pub(crate) const fn retained_bytes(&self) -> usize {
        self._ownership.bytes()
    }
}

fn reconcile_retained_ownership(
    states: &Vec<ValueState>,
    input_to_unique: &Vec<usize>,
    ownership: &mut MemoryReservation,
) -> Result<(), MapError> {
    let retained = retained_allocation_bytes::<ValueState>(states.capacity())?
        .checked_add(retained_allocation_bytes::<usize>(
            input_to_unique.capacity(),
        )?)
        .ok_or(MapError::BoundaryExceeded)?;
    let retained = states.iter().try_fold(retained, |total, state| {
        let value = state.value.as_ref().map_or(Ok(0), |value| {
            retained_allocation_bytes::<u8>(value.capacity())
        })?;
        total.checked_add(value).ok_or(MapError::BoundaryExceeded)
    })?;
    let released = ownership
        .bytes()
        .checked_sub(retained)
        .ok_or(MapError::BoundaryExceeded)?;
    ownership
        .shrink(released)
        .map_err(|_| MapError::BoundaryExceeded)
}

pub(crate) fn retained_allocation_bytes<T>(capacity: usize) -> Result<usize, MapError> {
    if capacity == 0 {
        return Ok(0);
    }
    capacity
        .checked_mul(mem::size_of::<T>())
        .and_then(|bytes| bytes.checked_add(ALLOCATION_OVERHEAD_BYTES))
        .ok_or(MapError::BoundaryExceeded)
}

fn load_frontier(
    source: &dyn NodeSource,
    states: &mut [ValueState],
    ownership: &mut MemoryReservation,
    work: &mut ResourceBudget,
) -> Result<(), MapError> {
    let mut frontier = fallible_vec(states.len())?;
    frontier.extend(
        states
            .iter()
            .enumerate()
            .filter_map(|(index, state)| (!state.terminal).then_some(index)),
    );
    work.ensure_candidates(frontier.len())
        .map_err(budget_error)?;
    frontier.sort_unstable_by(|left, right| {
        states[*left]
            .expected
            .cmp(&states[*right].expected)
            .then_with(|| left.cmp(right))
    });
    let mut digests = fallible_vec(frontier.len())?;
    let mut groups = fallible_vec(frontier.len())?;
    for (position, state_index) in frontier.iter().copied().enumerate() {
        let digest = states[state_index].expected;
        if digests.last() != Some(&digest) {
            if let Some((_, end)) = groups.last_mut() {
                *end = position;
            }
            digests.push(digest);
            groups.push((position, frontier.len()));
        }
    }
    let minimum_io = u64::try_from(digests.len())
        .ok()
        .and_then(|nodes| nodes.checked_mul(43))
        .ok_or(MapError::BoundaryExceeded)?;
    work.ensure_io(minimum_io).map_err(budget_error)?;
    let maximum_node_bytes =
        MAXIMUM_NODE_BYTES.min(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX));
    let maximum_total_bytes = usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX);
    let mut visits = 0_usize;
    let mut callback_error = None;
    let result = source.visit_nodes(
        &digests,
        maximum_node_bytes,
        maximum_total_bytes,
        work.deadline(),
        &mut |node_index, raw| {
            let result = (|| {
                if node_index != visits || node_index >= digests.len() {
                    return Err(MapError::InvalidProof);
                }
                visits = visits.checked_add(1).ok_or(MapError::BoundaryExceeded)?;
                if raw.len() > maximum_node_bytes {
                    return Err(MapError::BoundaryExceeded);
                }
                work.consume_io(u64::try_from(raw.len()).map_err(|_| MapError::BoundaryExceeded)?)
                    .map_err(budget_error)?;
                if format::hash(raw) != digests[node_index] {
                    return Err(MapError::InvalidProof);
                }
                let (start, end) = groups[node_index];
                match format::decode(raw)? {
                    format::Node::Branch(branch) => {
                        for state_index in frontier[start..end].iter().copied() {
                            work.consume_candidates(1).map_err(budget_error)?;
                            let state = &mut states[state_index];
                            if state
                                .previous_bit
                                .is_some_and(|previous| branch.bit <= previous)
                            {
                                return Err(MapError::InvalidProof);
                            }
                            state.previous_bit = Some(branch.bit);
                            let byte = usize::from(branch.bit / 8);
                            let bit = 0x80 >> (branch.bit % 8);
                            state.mask[byte] |= bit;
                            if format::bit_is_set(&state.key, branch.bit) {
                                state.bits[byte] |= bit;
                            } else {
                                state.bits[byte] &= !bit;
                            }
                            state.expected = branch.child(&state.key);
                        }
                    }
                    format::Node::Leaf { key, value } => {
                        for state_index in frontier[start..end].iter().copied() {
                            work.consume_candidates(1).map_err(budget_error)?;
                            let state = &mut states[state_index];
                            if (0..32)
                                .any(|index| key[index] & state.mask[index] != state.bits[index])
                            {
                                return Err(MapError::InvalidProof);
                            }
                            state.terminal = true;
                            if key == state.key {
                                ownership
                                    .grow(value_owned_bytes(value.len())?)
                                    .map_err(|_| MapError::MemoryBudgetExceeded)?;
                                let mut owned = fallible_vec(value.len())?;
                                owned.extend_from_slice(value);
                                state.value = Some(owned);
                            }
                        }
                    }
                }
                work.check_deadline().map_err(budget_error)
            })();
            if let Err(error) = result {
                callback_error = Some(error);
            }
            result
        },
    );
    if let Some(error) = callback_error {
        return Err(error);
    }
    result?;
    if visits != digests.len() {
        return Err(MapError::SourceUnavailable);
    }
    work.check_deadline().map_err(budget_error)
}

pub(crate) fn owned_shape_bytes(keys: usize) -> Result<usize, MapError> {
    keys.checked_mul(KEY_SHAPE_BYTES)
        .ok_or(MapError::BoundaryExceeded)
}

pub(crate) fn value_owned_bytes(bytes: usize) -> Result<usize, MapError> {
    bytes
        .checked_add(ALLOCATION_OVERHEAD_BYTES)
        .ok_or(MapError::BoundaryExceeded)
}

fn fallible_vec<T>(capacity: usize) -> Result<Vec<T>, MapError> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|_| MapError::MemoryBudgetExceeded)?;
    Ok(values)
}
