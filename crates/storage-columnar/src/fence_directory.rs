//! Private, exact UTF-8 fences; fixed-size handles and bounded block packing.
use std::cmp::Ordering;
use std::sync::Arc;

use crate::model::GroupMetadata;
use crate::parse_memory::OwnedGroupMetadata;
use crate::read_memory::ReadMemoryPool;
use cognivium_common::{MemoryReservation, Result, StableError};

const GROUPS_PER_BLOCK: usize = 128;
const KEYS_PER_BLOCK: usize = GROUPS_PER_BLOCK * 2;
// Eight endpoints use 64 bytes of scratch, including for a short final block.
const SMALL_BLOCK_KEYS: usize = 8;
const FULL: u32 = 1 << 31;
const MIN_PREFIX: usize = 16;

mod bounds;
pub(crate) use bounds::{FenceBounds, FenceKey};

#[derive(Debug)]
struct KeyBlock {
    prefix_len: usize,
    data: Box<str>,
    _reservation: Option<MemoryReservation>,
}

impl FenceBounds {
    #[cfg(test)]
    fn pair(min: &str, max: &str) -> Result<Self> {
        Self::pair_owned(min.to_owned(), max.to_owned(), None)
    }

    fn pair_owned(min: String, max: String, memory: Option<&ReadMemoryPool>) -> Result<Self> {
        let same = min == max;
        let total = min
            .len()
            .checked_add(if same { 0 } else { max.len() })
            .ok_or_else(limit)?;
        u32::try_from(total).map_err(|_| limit())?;
        let first = Slot::new(0, min.len(), true)?;
        let last = Slot::new(if same { 0 } else { min.len() }, max.len(), true)?;
        let capacity = min.capacity().max(total);
        let mut reservation = reserve_block(capacity, memory)?;
        let mut data = min;
        if !same {
            data.try_reserve_exact(max.len()).map_err(|_| limit())?;
            data.push_str(&max);
        }
        if data.capacity() > capacity {
            return Err(limit());
        }
        drop(max);
        let data = data.into_boxed_str();
        if let Some(reservation) = &mut reservation {
            reservation.shrink(
                capacity
                    .checked_mul(2)
                    .and_then(|n| n.checked_sub(total))
                    .ok_or_else(limit)?,
            )?;
        }
        let block = Arc::new(KeyBlock {
            prefix_len: 0,
            data,
            _reservation: reservation,
        });
        Ok(Self::from_slots(block, first, last))
    }
}

fn compare_chunks(a: [&[u8]; 2], b: [&[u8]; 2]) -> Ordering {
    let (mut i, mut j, mut x, mut y) = (0, 0, 0, 0);
    loop {
        while i < 2 && x == a[i].len() {
            i += 1;
            x = 0;
        }
        while j < 2 && y == b[j].len() {
            j += 1;
            y = 0;
        }
        if i == 2 || j == 2 {
            return (i < 2).cmp(&(j < 2));
        }
        let n = (a[i].len() - x).min(b[j].len() - y);
        let order = a[i][x..x + n].cmp(&b[j][y..y + n]);
        if order != Ordering::Equal {
            return order;
        }
        x += n;
        y += n;
    }
}

#[derive(Clone, Copy, Default)]
struct Slot {
    start: u32,
    length: u32,
}
impl Slot {
    fn new(start: usize, length: usize, full: bool) -> Result<Self> {
        if length >= FULL as usize {
            return Err(limit());
        }
        Ok(Self {
            start: u32::try_from(start).map_err(|_| limit())?,
            length: length as u32 | if full { FULL } else { 0 },
        })
    }
}

struct SingleFencePlan {
    same: bool,
    total: usize,
    first: Slot,
    last: Slot,
}

impl SingleFencePlan {
    fn new(min: &str, max: &str) -> Result<Self> {
        let same = min == max;
        let total = min
            .len()
            .checked_add(if same { 0 } else { max.len() })
            .ok_or_else(limit)?;
        u32::try_from(total).map_err(|_| limit())?;
        Ok(Self {
            same,
            total,
            first: Slot::new(0, min.len(), true)?,
            last: Slot::new(if same { 0 } else { min.len() }, max.len(), true)?,
        })
    }

    fn materialize(
        self,
        min: &str,
        max: &str,
        reservation: Option<MemoryReservation>,
    ) -> Result<FenceBounds> {
        let mut data = buffer(self.total)?;
        data.push_str(min);
        if !self.same {
            data.push_str(max);
        }
        self.publish(data, reservation)
    }

    fn publish(
        self,
        data: String,
        mut reservation: Option<MemoryReservation>,
    ) -> Result<FenceBounds> {
        debug_assert_eq!(data.len(), self.total);
        let data = data.into_boxed_str();
        if let Some(owner) = &mut reservation {
            owner.shrink(self.total)?;
        }
        let block = Arc::new(KeyBlock {
            prefix_len: 0,
            data,
            _reservation: reservation,
        });
        Ok(FenceBounds::from_slots(block, self.first, self.last))
    }
}

/// A complete, already charged single-key-block plan. No borrowed row survives
/// admission; the token remains independent if publication is cancelled.
pub(crate) struct SingleFenceAdmission {
    plan: SingleFencePlan,
    reservation: Option<MemoryReservation>,
}

impl SingleFenceAdmission {
    pub(crate) fn matches_lengths(&self, min: usize, max: usize) -> bool {
        (self.plan.first.length & !FULL) as usize == min
            && (self.plan.last.length & !FULL) as usize == max
    }

    #[inline(always)]
    pub(crate) fn materialize_owned(self, min: String, max: Option<String>) -> Result<FenceBounds> {
        let first_len = (self.plan.first.length & !FULL) as usize;
        let last_len = (self.plan.last.length & !FULL) as usize;
        if min.len() != first_len
            || max.as_ref().is_some_and(|key| key.len() != last_len)
            || (!self.plan.same && max.is_none())
            || (self.plan.same && max.as_ref().is_some_and(|key| key != &min))
        {
            return Err(limit());
        }
        let mut data = if min.capacity() == min.len() {
            min
        } else {
            crate::parse_memory::copy_text(&min)?
        };
        if !self.plan.same {
            let max = max.as_ref().expect("distinct validated last endpoint");
            data.try_reserve_exact(max.len()).map_err(|_| limit())?;
            data.push_str(max);
        }
        if data.capacity() != self.plan.total {
            return Err(limit());
        }
        drop(max);
        self.plan.publish(data, self.reservation)
    }
}

struct Plan<const KEYS: usize> {
    slots: [Slot; KEYS],
    prefix: usize,
    total: usize,
}

fn key_at(groups: &[OwnedGroupMetadata], index: usize) -> &str {
    let group = &groups[index / 2];
    if index.is_multiple_of(2) {
        &group.min_id
    } else {
        group.max_id()
    }
}

impl<const KEYS: usize> Plan<KEYS> {
    fn empty() -> Self {
        Self {
            slots: [Slot::default(); KEYS],
            prefix: 0,
            total: 0,
        }
    }

    fn populate(&mut self, groups: &[OwnedGroupMetadata], prefix: usize) -> Result<()> {
        self.prefix = prefix;
        self.total = prefix;
        for i in 0..groups.len() * 2 {
            let key = key_at(groups, i);
            let full = prefix == 0 || i == 0 || i + 1 == groups.len() * 2;
            if i > 0
                && key == key_at(groups, i - 1)
                && (!full || self.slots[i - 1].length & FULL != 0)
            {
                self.slots[i] = self.slots[i - 1];
                continue;
            }
            let len = key.len() - if full { 0 } else { prefix };
            self.slots[i] = Slot::new(self.total, len, full)?;
            self.total = self.total.checked_add(len).ok_or_else(limit)?;
        }
        u32::try_from(self.total).map_err(|_| limit())?;
        Ok(())
    }
}

fn pack(
    groups: &mut Vec<OwnedGroupMetadata>,
    output: &mut Vec<GroupMetadata>,
    memory: Option<&ReadMemoryPool>,
) -> Result<()> {
    if groups.is_empty() {
        return Ok(());
    }
    let first = key_at(groups, 0);
    let last = key_at(groups, groups.len() * 2 - 1);
    let mut prefix = first
        .bytes()
        .zip(last.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    while !first.is_char_boundary(prefix) {
        prefix -= 1;
    }
    if prefix < MIN_PREFIX
        || (0..groups.len() * 2).any(|i| !key_at(groups, i).starts_with(&first[..prefix]))
    {
        prefix = 0;
    }
    if groups.len() <= SMALL_BLOCK_KEYS / 2 {
        pack_block::<SMALL_BLOCK_KEYS>(groups, output, memory, prefix)
    } else {
        pack_block::<KEYS_PER_BLOCK>(groups, output, memory, prefix)
    }
}

fn pack_block<const KEYS: usize>(
    groups: &mut Vec<OwnedGroupMetadata>,
    output: &mut Vec<GroupMetadata>,
    memory: Option<&ReadMemoryPool>,
    prefix: usize,
) -> Result<()> {
    debug_assert!(groups.len() <= KEYS / 2);
    let mut plain = Plan::<KEYS>::empty();
    plain.populate(groups, 0)?;
    if prefix > 0 {
        let mut compact = Plan::<KEYS>::empty();
        compact.populate(groups, prefix)?;
        if compact.total < plain.total {
            return materialize(groups, output, memory, &compact);
        }
    }
    materialize(groups, output, memory, &plain)
}

fn materialize<const KEYS: usize>(
    groups: &mut Vec<OwnedGroupMetadata>,
    output: &mut Vec<GroupMetadata>,
    memory: Option<&ReadMemoryPool>,
    selected: &Plan<KEYS>,
) -> Result<()> {
    let mut reservation = reserve_block(selected.total, memory)?;
    let mut data = buffer(selected.total)?;
    data.push_str(&key_at(groups, 0)[..selected.prefix]);
    for i in 0..groups.len() * 2 {
        let slot = selected.slots[i];
        if slot.start as usize == data.len() {
            let key = key_at(groups, i);
            data.push_str(if slot.length & FULL != 0 {
                key
            } else {
                &key[selected.prefix..]
            });
        }
    }
    debug_assert_eq!(data.len(), selected.total);
    let data = data.into_boxed_str();
    if let Some(reservation) = &mut reservation {
        reservation.shrink(selected.total)?;
    }
    let block = Arc::new(KeyBlock {
        prefix_len: selected.prefix,
        data,
        _reservation: reservation,
    });
    for (index, group) in groups.drain(..).enumerate() {
        output.push(group.with_fences(FenceBounds::from_slots(
            Arc::clone(&block),
            selected.slots[index * 2],
            selected.slots[index * 2 + 1],
        )));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct GroupDirectoryBuilder<'memory> {
    groups: Vec<GroupMetadata>,
    pending: Option<Vec<OwnedGroupMetadata>>,
    expected: usize,
    array_reservation: Option<MemoryReservation>,
    _pending_reservation: Option<MemoryReservation>,
    parse_scratch: Option<MemoryReservation>,
    pending_raw_charge: usize,
    // Exact-capacity buffers need no second array at freeze. Reuse that
    // prepaid allowance within this directory token, capped at its original size.
    construction_credit: usize,
    credit_limit: usize,
    memory: Option<&'memory ReadMemoryPool>,
}
impl<'memory> GroupDirectoryBuilder<'memory> {
    pub(crate) fn is_single_group(&self) -> bool {
        self.expected == 1
    }

    pub(crate) fn materialize_single_fences(
        &mut self,
        min: &str,
        max: &str,
        metadata_bytes: usize,
    ) -> Result<FenceBounds> {
        let admitted = self.prepare_single_fences(min, max, metadata_bytes)?;
        admitted.plan.materialize(min, max, admitted.reservation)
    }

    pub(crate) fn prepare_single_fences(
        &mut self,
        min: &str,
        max: &str,
        metadata_bytes: usize,
    ) -> Result<SingleFenceAdmission> {
        if self.expected != 1 || !self.groups.is_empty() || self.pending_len() != 0 {
            return Err(limit());
        }
        let plan = SingleFencePlan::new(min, max)?;
        let peak = block_allocation_bytes(plan.total)?;
        let owned = self
            .memory
            .map(|m| m.directory_reservation_bytes(peak))
            .transpose()?
            .unwrap_or(peak);
        let combined = metadata_bytes.checked_add(owned).ok_or_else(limit)?;
        self.admit_metadata(combined, 0)?;
        // Admission owns the whole combined quote. Splitting keeps every
        // ancestor charged while giving the escaping key its independent owner.
        let reservation = self
            .array_reservation
            .as_mut()
            .map(|owner| owner.split_off(owned))
            .transpose()?;
        Ok(SingleFenceAdmission { plan, reservation })
    }

    pub(crate) fn push_parsed(
        &mut self,
        group: crate::parse_memory::ParsedGroupMetadata,
    ) -> Result<()> {
        match group {
            crate::parse_memory::ParsedGroupMetadata::Pending(_) => Err(limit()),
            crate::parse_memory::ParsedGroupMetadata::Raw(group) => self.push(group),
            crate::parse_memory::ParsedGroupMetadata::Owned(group) => self.push_owned(group),
            crate::parse_memory::ParsedGroupMetadata::Single(group) => {
                if self.expected != 1
                    || !self.groups.is_empty()
                    || self.pending_len() != 0
                    || !group.fences.is_full()
                {
                    return Err(limit());
                }
                self.groups.push(group);
                Ok(())
            }
        }
    }

    #[inline]
    pub(crate) fn new(expected: usize, memory: Option<&'memory ReadMemoryPool>) -> Result<Self> {
        let (retained, transfer) = crate::directory_owner::allocation_plan(expected)?;
        let peak = retained.checked_add(transfer).ok_or_else(limit)?;
        let array_reservation = if expected == 0 {
            None
        } else {
            memory.map(|m| m.reserve_directory(peak)).transpose()?
        };
        let mut groups = Vec::new();
        groups.try_reserve_exact(expected).map_err(|_| limit())?;
        if groups.capacity() != expected {
            return Err(limit());
        }
        let pending_count = if expected > 1 {
            expected.min(GROUPS_PER_BLOCK)
        } else {
            0
        };
        let pending_bytes = pending_count
            .checked_mul(size_of::<OwnedGroupMetadata>())
            .ok_or_else(limit)?;
        let pending_reservation = if pending_count != 0 {
            memory
                .map(|m| m.reserve_directory_scratch(pending_bytes))
                .transpose()?
        } else {
            None
        };
        let pending = if pending_count == 0 {
            None
        } else {
            let mut entries = Vec::new();
            entries
                .try_reserve_exact(pending_count)
                .map_err(|_| limit())?;
            if entries.capacity() != pending_count {
                return Err(limit());
            }
            Some(entries)
        };
        Ok(Self {
            groups,
            pending,
            expected,
            array_reservation,
            _pending_reservation: pending_reservation,
            parse_scratch: None,
            pending_raw_charge: 0,
            construction_credit: transfer,
            credit_limit: transfer,
            memory: if expected == 0 { None } else { memory },
        })
    }
    pub(crate) fn ensure_parse_scratch(&mut self, bytes: usize) -> Result<()> {
        if let Some(memory) = &self.memory {
            if let Some(owner) = &mut self.parse_scratch {
                let required = memory.parse_reservation_bytes(bytes)?;
                if required > owner.bytes() {
                    memory.grow_parse_scratch(owner, required - owner.bytes())?;
                }
            } else {
                self.parse_scratch = Some(memory.reserve_parse_scratch(bytes)?);
            }
        }
        Ok(())
    }

    pub(crate) fn admit_metadata(&mut self, bytes: usize, raw: usize) -> Result<()> {
        let next = self.pending_raw_charge.checked_add(raw).ok_or_else(limit)?;
        if let (Some(memory), Some(owner)) = (&self.memory, &mut self.array_reservation) {
            let prepaid = bytes.min(self.construction_credit);
            let growth = bytes - prepaid;
            if growth != 0 {
                memory.grow_directory(owner, growth)?;
            }
            self.construction_credit -= prepaid;
            self.pending_raw_charge = next;
        }
        Ok(())
    }

    fn release_raw(&mut self, raw: usize) -> Result<()> {
        let release = raw.min(self.pending_raw_charge);
        if let Some(owner) = &mut self.array_reservation {
            let reused = release.min(self.credit_limit - self.construction_credit);
            let refund = release - reused;
            if refund != 0 {
                owner.shrink(refund)?;
            }
            self.construction_credit += reused;
        }
        self.pending_raw_charge -= release;
        Ok(())
    }

    #[inline]
    fn pending_len(&self) -> usize {
        self.pending.as_ref().map_or(0, Vec::len)
    }

    fn pack_pending(&mut self) -> Result<()> {
        let pending = self.pending.as_mut().ok_or_else(limit)?;
        let raw = pending.iter().try_fold(0usize, |n, g| {
            n.checked_add(g.raw_charge()?).ok_or_else(limit)
        })?;
        pack(pending, &mut self.groups, self.memory)?;
        self.release_raw(raw)
    }
    #[inline]
    pub(crate) fn push(
        &mut self,
        mut group: GroupMetadata<crate::model::OwnedFenceStrings>,
    ) -> Result<()> {
        if self.groups.len() + self.pending_len() == self.expected {
            return Err(limit());
        }
        if self.expected == 1 {
            let raw = crate::parse_memory::raw_fence_bytes(
                group.fences.min_id.capacity(),
                group.fences.max_id.capacity(),
            )?;
            let fences = FenceBounds::pair_owned(
                std::mem::take(&mut group.fences.min_id),
                std::mem::take(&mut group.fences.max_id),
                self.memory,
            )?;
            self.groups.push(group.with_fences(fences));
            self.release_raw(raw)?;
            return Ok(());
        }
        self.push_owned(OwnedGroupMetadata::from_raw(group))
    }

    #[inline]
    pub(crate) fn push_owned(&mut self, group: OwnedGroupMetadata) -> Result<()> {
        if self.expected <= 1
            || self.groups.len() + self.pending_len() == self.expected
            || (group.max_id.is_none() && group.fields.row_count != 1)
        {
            return Err(limit());
        }
        self.pending.as_mut().ok_or_else(limit)?.push(group);
        if self.pending_len() == GROUPS_PER_BLOCK {
            self.pack_pending()?;
        }
        Ok(())
    }
    #[inline]
    pub(crate) fn finish(mut self) -> Result<crate::directory_owner::ParsedDirectory> {
        if self.groups.len() + self.pending_len() != self.expected {
            return Err(StableError::new(
                "COLUMNAR_CORRUPT",
                "group directory count differs from its plan",
            ));
        }
        if self.pending_len() != 0 {
            self.pack_pending()?;
        }
        debug_assert_eq!(self.groups.capacity(), self.groups.len());
        if let Some(owner) = &mut self.array_reservation
            && self.construction_credit != 0
        {
            owner.shrink(self.construction_credit)?;
        }
        Ok(crate::directory_owner::ParsedDirectory::new(
            self.groups,
            self.array_reservation,
        ))
    }
}

fn reserve_block(
    bytes: usize,
    memory: Option<&ReadMemoryPool>,
) -> Result<Option<MemoryReservation>> {
    let peak = block_allocation_bytes(bytes)?;
    memory.map(|m| m.reserve_directory(peak)).transpose()
}

fn block_allocation_bytes(bytes: usize) -> Result<usize> {
    bytes
        .checked_mul(2)
        .and_then(|n| n.checked_add(size_of::<KeyBlock>()))
        .and_then(|n| n.checked_add(4 * size_of::<usize>()))
        .ok_or_else(limit)
}

fn buffer(bytes: usize) -> Result<String> {
    let mut result = String::new();
    result.try_reserve_exact(bytes).map_err(|_| limit())?;
    if result.capacity() != bytes {
        return Err(limit());
    }
    Ok(result)
}
fn limit() -> StableError {
    StableError::new(
        "COLUMNAR_LIMIT",
        "group fence storage exceeds its checked allocation plan",
    )
}

#[cfg(test)]
mod tests;
