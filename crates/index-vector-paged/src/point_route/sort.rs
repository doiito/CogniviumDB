use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt::Debug;

use cognivium_common::{Result, StableError};
use cognivium_external_sort::{
    RunReader, RunWriter, SortPlan, SortRecord, SourceShape, StreamingRunWriter, raw_run_file_bytes,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, ArtifactReadWriteSeek,
    ArtifactSeekableFileEmitter, ArtifactSourceCursor, ScratchArtifact, ScratchId,
};

use super::external::validate_point_route_sort_plan;
use super::{
    PointRouteExternalRunCursor, PointRouteFileIdentity, PointRouteRecord, corrupt,
    encode_point_route_sort_record,
};

pub trait PointRouteRecordSource: Debug {
    fn next_record(&mut self) -> Result<Option<PointRouteRecord>>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PointRouteSortReceipt {
    pub source_records: u64,
    pub source_key_bytes: u64,
    pub source_value_bytes: u64,
    pub initial_runs: u32,
    pub merge_passes: u16,
    pub scratch_peak_bytes: u64,
    pub scratch_peak_entries: u32,
    pub final_run_bytes: u64,
}

#[derive(Debug)]
pub struct PointRouteSortedRun {
    artifact: ScratchArtifact,
    plan: SortPlan,
}

impl PointRouteSortedRun {
    pub const fn scratch_id(&self) -> ScratchId {
        self.artifact.id
    }

    pub fn artifact(&self) -> &ScratchArtifact {
        &self.artifact
    }

    pub fn cursor(&self) -> Result<PointRouteExternalRunCursor> {
        PointRouteExternalRunCursor::open(self.artifact.source.clone(), self.plan)
    }
}

#[derive(Debug)]
pub struct PointRouteSortOutput {
    pub run: Option<PointRouteSortedRun>,
    pub receipt: PointRouteSortReceipt,
}

pub fn sort_point_route_records(
    source: &mut dyn PointRouteRecordSource,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: SortPlan,
    identity: PointRouteFileIdentity,
) -> Result<PointRouteSortOutput> {
    let plan = validate_point_route_sort_plan(plan, true)?;
    let mut tracker = ScratchTracker::new(plan);
    let mut observed = SourceShape {
        records: 0,
        key_bytes: 0,
        value_bytes: 0,
        maximum_key_bytes: 0,
        maximum_value_bytes: 0,
    };
    let mut chunk = Vec::<SortRecord>::new();
    let mut chunk_memory = 0_usize;
    let mut runs = Vec::<RunArtifact>::new();

    while let Some(record) = source.next_record()? {
        let (key, value) = encode_point_route_sort_record(&record, identity)?;
        let record = SortRecord::new(key, value.to_vec())?;
        observe_record(&mut observed, &record, plan.shape)?;
        let memory = record.owned_memory_bytes()?;
        let exceeds_memory = chunk_memory
            .checked_add(memory)
            .is_none_or(|bytes| bytes > plan.policy.run_memory_bytes);
        let exceeds_records = chunk.len() >= plan.policy.maximum_records_per_run as usize;
        if !chunk.is_empty() && (exceeds_memory || exceeds_records) {
            runs.push(spill_chunk(
                std::mem::take(&mut chunk),
                workspace,
                &mut tracker,
                plan,
            )?);
            chunk_memory = 0;
        }
        chunk_memory = chunk_memory
            .checked_add(memory)
            .ok_or_else(|| limit("point-route sort chunk memory overflows"))?;
        if chunk_memory > plan.policy.run_memory_bytes {
            return Err(limit("one point-route sort record exceeds run memory"));
        }
        chunk.push(record);
    }
    if !chunk.is_empty() {
        runs.push(spill_chunk(chunk, workspace, &mut tracker, plan)?);
    }
    if observed != plan.shape {
        return Err(contract(
            "point-route sort source disagrees with its frozen shape",
        ));
    }
    let initial_runs = u32::try_from(runs.len())
        .map_err(|_| limit("point-route initial run count exceeds u32"))?;
    if initial_runs > plan.initial_runs {
        return Err(limit("point-route sort exceeded its initial run plan"));
    }
    if runs.is_empty() {
        return Ok(PointRouteSortOutput {
            run: None,
            receipt: PointRouteSortReceipt::default(),
        });
    }

    let mut passes = 0_u16;
    while runs.len() > 1 {
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("point-route merge pass count overflows"))?;
        if passes > plan.merge_passes {
            return Err(limit("point-route sort exceeded its merge pass plan"));
        }
        runs = merge_round(runs, workspace, &mut tracker, plan)?;
    }
    let final_run = runs.pop().expect("nonempty run set was checked");
    let receipt = PointRouteSortReceipt {
        source_records: observed.records,
        source_key_bytes: observed.key_bytes,
        source_value_bytes: observed.value_bytes,
        initial_runs,
        merge_passes: passes,
        scratch_peak_bytes: tracker.peak_bytes,
        scratch_peak_entries: tracker.peak_entries,
        final_run_bytes: final_run.artifact.bytes,
    };
    Ok(PointRouteSortOutput {
        run: Some(PointRouteSortedRun {
            artifact: final_run.artifact,
            plan,
        }),
        receipt,
    })
}

#[derive(Debug, Clone, Copy)]
struct RunStats {
    records: u64,
    body_bytes: u64,
    file_bytes: u64,
}

#[derive(Debug)]
struct RunArtifact {
    artifact: ScratchArtifact,
    stats: RunStats,
}

#[derive(Debug)]
struct RecordsRunEmitter {
    records: Option<Vec<SortRecord>>,
    plan: SortPlan,
    stats: RunStats,
}

impl RecordsRunEmitter {
    fn new(records: Vec<SortRecord>, plan: SortPlan) -> Result<Self> {
        if records.is_empty() {
            return Err(contract("point-route cannot emit an empty sort run"));
        }
        let body_bytes = records.iter().try_fold(0_u64, |total, record| {
            total
                .checked_add(record.encoded_bytes()?)
                .ok_or_else(|| limit("point-route run body bytes overflow"))
        })?;
        Ok(Self {
            stats: RunStats {
                records: records.len() as u64,
                body_bytes,
                file_bytes: raw_run_file_bytes(body_bytes)?,
            },
            records: Some(records),
            plan,
        })
    }
}

impl ArtifactFileEmitter for RecordsRunEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.stats.file_bytes
    }

    fn emit(&mut self, output: &mut dyn std::io::Write) -> Result<()> {
        let records = self
            .records
            .take()
            .ok_or_else(|| contract("point-route run emitter cannot be consumed twice"))?;
        let mut writer = RunWriter::new(
            output,
            self.plan,
            self.stats.records,
            self.stats.body_bytes,
            records.first().expect("nonempty run was checked").key(),
            records.last().expect("nonempty run was checked").key(),
        )?;
        for record in &records {
            writer.push(record)?;
        }
        let _ = writer.finish()?;
        Ok(())
    }
}

fn spill_chunk(
    mut records: Vec<SortRecord>,
    workspace: &mut dyn ArtifactBuildWorkspace,
    tracker: &mut ScratchTracker,
    plan: SortPlan,
) -> Result<RunArtifact> {
    records.sort_unstable_by(|left, right| left.key().cmp(right.key()));
    if records
        .windows(2)
        .any(|pair| pair[0].key() == pair[1].key())
    {
        return Err(corrupt("point-route sort input contains a duplicate key"));
    }
    let mut emitter = RecordsRunEmitter::new(records, plan)?;
    tracker.admit(emitter.maximum_bytes())?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let run = RunArtifact {
        artifact,
        stats: emitter.stats,
    };
    tracker.insert(&run.artifact)?;
    verify_run(&run, plan)?;
    Ok(run)
}

fn merge_round(
    runs: Vec<RunArtifact>,
    workspace: &mut dyn ArtifactBuildWorkspace,
    tracker: &mut ScratchTracker,
    plan: SortPlan,
) -> Result<Vec<RunArtifact>> {
    let mut input = runs.into_iter();
    let mut output = Vec::new();
    loop {
        let group = input
            .by_ref()
            .take(usize::from(plan.policy.fan_in))
            .collect::<Vec<_>>();
        if group.is_empty() {
            break;
        }
        if group.len() == 1 {
            output.push(group.into_iter().next().expect("singleton was checked"));
            continue;
        }
        let expected = group.iter().try_fold(
            RunStats {
                records: 0,
                body_bytes: 0,
                file_bytes: 0,
            },
            |mut total, run| {
                total.records = total
                    .records
                    .checked_add(run.stats.records)
                    .ok_or_else(|| limit("point-route merge record count overflows"))?;
                total.body_bytes = total
                    .body_bytes
                    .checked_add(run.stats.body_bytes)
                    .ok_or_else(|| limit("point-route merge body bytes overflow"))?;
                Ok(total)
            },
        )?;
        let source = MergeSource::open(&group, plan)?;
        let mut emitter = MergeRunEmitter::new(source, plan, expected)?;
        tracker.admit(emitter.maximum_bytes())?;
        let artifact = workspace.write_seekable_scratch(&mut emitter)?;
        let stats = emitter
            .summary
            .ok_or_else(|| corrupt("point-route merge emitter returned no summary"))?;
        let merged = RunArtifact { artifact, stats };
        tracker.insert(&merged.artifact)?;
        verify_run(&merged, plan)?;
        for run in group {
            workspace.remove_scratch(run.artifact.id)?;
            tracker.remove(&run.artifact)?;
        }
        output.push(merged);
    }
    Ok(output)
}

#[derive(Debug)]
struct MergeSource {
    readers: Vec<RunReader<ArtifactSourceCursor>>,
    current: Vec<Option<SortRecord>>,
    heap: BinaryHeap<Reverse<(Vec<u8>, usize)>>,
}

impl MergeSource {
    fn open(runs: &[RunArtifact], plan: SortPlan) -> Result<Self> {
        let mut readers = Vec::with_capacity(runs.len());
        let mut current = Vec::with_capacity(runs.len());
        let mut heap = BinaryHeap::with_capacity(runs.len());
        for (index, run) in runs.iter().enumerate() {
            let mut reader =
                RunReader::open(ArtifactSourceCursor::new(run.artifact.source.clone()), plan)?;
            let record = reader.next_record()?;
            if let Some(record) = &record {
                heap.push(Reverse((record.key().to_vec(), index)));
            }
            readers.push(reader);
            current.push(record);
        }
        Ok(Self {
            readers,
            current,
            heap,
        })
    }

    fn next_record(&mut self) -> Result<Option<SortRecord>> {
        let Some(Reverse((key, index))) = self.heap.pop() else {
            return Ok(None);
        };
        let record = self.current[index]
            .take()
            .ok_or_else(|| corrupt("point-route merge heap has no current record"))?;
        if record.key() != key {
            return Err(corrupt("point-route merge heap key changed"));
        }
        if self
            .heap
            .peek()
            .is_some_and(|Reverse((next, _))| next == &key)
        {
            return Err(corrupt("point-route merge encountered a duplicate key"));
        }
        let next = self.readers[index].next_record()?;
        if let Some(next) = &next {
            self.heap.push(Reverse((next.key().to_vec(), index)));
        }
        self.current[index] = next;
        Ok(Some(record))
    }
}

#[derive(Debug)]
struct MergeRunEmitter {
    source: Option<MergeSource>,
    plan: SortPlan,
    expected: RunStats,
    summary: Option<RunStats>,
}

impl MergeRunEmitter {
    fn new(source: MergeSource, plan: SortPlan, mut expected: RunStats) -> Result<Self> {
        expected.file_bytes = raw_run_file_bytes(expected.body_bytes)?;
        Ok(Self {
            source: Some(source),
            plan,
            expected,
            summary: None,
        })
    }
}

impl ArtifactSeekableFileEmitter for MergeRunEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.expected.file_bytes
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        let mut source = self
            .source
            .take()
            .ok_or_else(|| contract("point-route merge emitter cannot be consumed twice"))?;
        let mut writer = StreamingRunWriter::new(output, self.plan)?;
        while let Some(record) = source.next_record()? {
            writer.push(&record)?;
        }
        let (_, records, body_bytes) = writer.finish()?;
        let summary = RunStats {
            records,
            body_bytes,
            file_bytes: raw_run_file_bytes(body_bytes)?,
        };
        if summary.records != self.expected.records
            || summary.body_bytes != self.expected.body_bytes
            || summary.file_bytes != self.expected.file_bytes
        {
            return Err(corrupt(
                "point-route merge output disagrees with its declaration",
            ));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn verify_run(run: &RunArtifact, plan: SortPlan) -> Result<()> {
    if run.artifact.bytes != run.stats.file_bytes {
        return Err(corrupt(
            "point-route sort run bytes disagree with its summary",
        ));
    }
    // Initial records were canonically encoded from typed values and merge
    // runs copy those exact CRC-protected records. Opening performs one full
    // body/record/digest verification; the final tree cursor performs the
    // PointRoute-specific decode before publication.
    let cursor = PointRouteExternalRunCursor::open(run.artifact.source.clone(), plan)?;
    if cursor.record_count() != run.stats.records {
        return Err(corrupt(
            "point-route verified run count changed after publication",
        ));
    }
    Ok(())
}

fn observe_record(
    observed: &mut SourceShape,
    record: &SortRecord,
    limit: SourceShape,
) -> Result<()> {
    observed.records = observed
        .records
        .checked_add(1)
        .ok_or_else(|| contract("point-route source record count overflows"))?;
    observed.key_bytes = observed
        .key_bytes
        .checked_add(record.key().len() as u64)
        .ok_or_else(|| contract("point-route source key bytes overflow"))?;
    observed.value_bytes = observed
        .value_bytes
        .checked_add(record.value().len() as u64)
        .ok_or_else(|| contract("point-route source value bytes overflow"))?;
    observed.maximum_key_bytes = observed
        .maximum_key_bytes
        .max(u32::try_from(record.key().len()).map_err(|_| contract("sort key exceeds u32"))?);
    observed.maximum_value_bytes = observed
        .maximum_value_bytes
        .max(u32::try_from(record.value().len()).map_err(|_| contract("sort value exceeds u32"))?);
    if observed.records > limit.records
        || observed.key_bytes > limit.key_bytes
        || observed.value_bytes > limit.value_bytes
        || observed.maximum_key_bytes > limit.maximum_key_bytes
        || observed.maximum_value_bytes > limit.maximum_value_bytes
    {
        return Err(contract("point-route source exceeds its frozen sort shape"));
    }
    Ok(())
}

#[derive(Debug)]
struct ScratchTracker {
    plan: SortPlan,
    current_bytes: u64,
    current_entries: u32,
    peak_bytes: u64,
    peak_entries: u32,
}

impl ScratchTracker {
    fn new(plan: SortPlan) -> Self {
        Self {
            plan,
            current_bytes: 0,
            current_entries: 0,
            peak_bytes: 0,
            peak_entries: 0,
        }
    }

    fn admit(&self, maximum_bytes: u64) -> Result<()> {
        let bytes = self
            .current_bytes
            .checked_add(maximum_bytes)
            .ok_or_else(|| limit("point-route sort scratch admission overflows"))?;
        let entries = self
            .current_entries
            .checked_add(1)
            .ok_or_else(|| limit("point-route sort scratch entries overflow"))?;
        if bytes > self.plan.maximum_scratch_bytes || entries > self.plan.maximum_live_files {
            return Err(limit("point-route sort exceeds its frozen scratch plan"));
        }
        Ok(())
    }

    fn insert(&mut self, artifact: &ScratchArtifact) -> Result<()> {
        self.current_bytes = self
            .current_bytes
            .checked_add(artifact.bytes)
            .ok_or_else(|| limit("point-route sort scratch bytes overflow"))?;
        self.current_entries = self
            .current_entries
            .checked_add(1)
            .ok_or_else(|| limit("point-route sort scratch entries overflow"))?;
        self.peak_bytes = self.peak_bytes.max(self.current_bytes);
        self.peak_entries = self.peak_entries.max(self.current_entries);
        if self.current_bytes > self.plan.maximum_scratch_bytes
            || self.current_entries > self.plan.maximum_live_files
        {
            return Err(limit("point-route sort scratch receipt exceeds plan"));
        }
        Ok(())
    }

    fn remove(&mut self, artifact: &ScratchArtifact) -> Result<()> {
        self.current_bytes = self
            .current_bytes
            .checked_sub(artifact.bytes)
            .ok_or_else(|| corrupt("point-route sort scratch bytes underflow"))?;
        self.current_entries = self
            .current_entries
            .checked_sub(1)
            .ok_or_else(|| corrupt("point-route sort scratch entries underflow"))?;
        Ok(())
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_POINT_ROUTE_SORT_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_POINT_ROUTE_LIMIT", message)
}
