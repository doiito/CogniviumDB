use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::Result;

use crate::workspace::{OwnedWorkspace, RunMeta};
use crate::{DuplicatePolicy, SortPlan, SortRecord, corrupt};

#[derive(Debug)]
struct Head {
    record: SortRecord,
    reader: usize,
    source_ordinal: u64,
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.record.key == other.record.key
            && self.source_ordinal == other.source_ordinal
            && self.reader == other.reader
    }
}

impl Eq for Head {}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse the natural order so BinaryHeap behaves as a min-heap.
        other
            .record
            .key
            .cmp(&self.record.key)
            .then_with(|| other.source_ordinal.cmp(&self.source_ordinal))
            .then_with(|| other.reader.cmp(&self.reader))
    }
}

pub(crate) fn merge_all(
    workspace: &mut OwnedWorkspace,
    plan: SortPlan,
    mut runs: Vec<RunMeta>,
) -> Result<Option<RunMeta>> {
    if runs.is_empty() {
        return Ok(None);
    }
    let mut passes = 0_u16;
    while runs.len() > 1 {
        workspace.check_deadline()?;
        passes = passes
            .checked_add(1)
            .ok_or_else(|| corrupt("external merge pass counter overflow"))?;
        if passes > plan.merge_passes {
            return Err(corrupt("external merge exceeded its frozen pass plan"));
        }
        let mut next = Vec::new();
        next.try_reserve_exact(runs.len().div_ceil(plan.policy.fan_in as usize))
            .map_err(|_| corrupt("external merge run vector allocation failed"))?;
        for group in runs.chunks(plan.policy.fan_in as usize) {
            workspace.check_deadline()?;
            if group.len() == 1 {
                next.push(group[0].clone());
                continue;
            }
            let output = merge_group(workspace, plan, group)?;
            for input in group {
                workspace.remove_run(input)?;
            }
            next.push(output);
        }
        runs = next;
    }
    Ok(runs.pop())
}

fn merge_group(
    workspace: &mut OwnedWorkspace,
    plan: SortPlan,
    group: &[RunMeta],
) -> Result<RunMeta> {
    let mut readers = Vec::new();
    readers
        .try_reserve_exact(group.len())
        .map_err(|_| corrupt("external merge reader vector allocation failed"))?;
    for run in group {
        readers.push(workspace.open_run(run)?);
    }
    let mut heap = BinaryHeap::new();
    heap.try_reserve(group.len())
        .map_err(|_| corrupt("external merge heap allocation failed"))?;
    for (reader_index, (reader, run)) in readers.iter_mut().zip(group).enumerate() {
        if let Some(record) = reader.next_record()? {
            heap.push(Head {
                record,
                reader: reader_index,
                source_ordinal: run.first_source_ordinal,
            });
        }
    }

    let first_source_ordinal = group[0].first_source_ordinal;
    let last_source_ordinal = group
        .last()
        .expect("merge group is nonempty")
        .last_source_ordinal;
    let deadline = workspace.deadline;
    workspace.write_stream(first_source_ordinal, last_source_ordinal, |writer| {
        while let Some(head) = heap.pop() {
            if let Some(deadline) = deadline {
                deadline.check()?;
            }
            let key = head.record.key.clone();
            let mut equal = vec![head];
            while heap
                .peek()
                .is_some_and(|candidate| candidate.record.key == key)
            {
                equal.push(heap.pop().expect("peeked merge head exists"));
            }
            let selected = select_duplicate(plan.policy.duplicate_policy, &equal)?;
            writer.push(&equal[selected].record)?;
            for head in equal {
                if let Some(record) = readers[head.reader].next_record()? {
                    heap.push(Head {
                        record,
                        reader: head.reader,
                        source_ordinal: head.source_ordinal,
                    });
                }
            }
        }
        Ok(())
    })
}

fn select_duplicate(policy: DuplicatePolicy, equal: &[Head]) -> Result<usize> {
    if equal.len() == 1 {
        return Ok(0);
    }
    match policy {
        DuplicatePolicy::Reject => Err(corrupt("external sort encountered a duplicate key")),
        DuplicatePolicy::Identical => {
            if equal
                .iter()
                .skip(1)
                .any(|head| head.record.value != equal[0].record.value)
            {
                return Err(corrupt(
                    "external sort duplicate key has conflicting values",
                ));
            }
            Ok(0)
        }
        DuplicatePolicy::KeepFirst => equal
            .iter()
            .enumerate()
            .min_by_key(|(_, head)| head.source_ordinal)
            .map(|(index, _)| index)
            .ok_or_else(|| corrupt("duplicate selection is empty")),
        DuplicatePolicy::KeepLast => equal
            .iter()
            .enumerate()
            .max_by_key(|(_, head)| head.source_ordinal)
            .map(|(index, _)| index)
            .ok_or_else(|| corrupt("duplicate selection is empty")),
    }
}
