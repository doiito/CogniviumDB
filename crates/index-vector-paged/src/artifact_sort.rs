//! Artifact-workspace-backed External Sort kernel shared by typed index builders.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_external_sort::{
    RunReader, RunWriter, SortPlan, SortRecord, SourceShape, StreamingRunWriter, raw_run_file_bytes,
};
use cognivium_index_api::{
    ArtifactBufferedCursor, ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFileEmitter,
    ArtifactReadWriteSeek, ArtifactSeekableFileEmitter, ScratchArtifact,
};

pub(crate) type BufferedSortRunReader = RunReader<ArtifactBufferedCursor>;

pub(crate) fn open_buffered_sort_run(
    source: Arc<dyn ArtifactByteSource>,
    plan: SortPlan,
) -> Result<BufferedSortRunReader> {
    let plan = plan.validate()?;
    let capacity_u64 = (plan.policy.io_buffer_bytes as u64).min(plan.maximum_decoded_block_bytes);
    let capacity = usize::try_from(capacity_u64).map_err(|_| {
        StableError::new(
            "PAGED_VECTOR_SORT_LIMIT",
            "sort run read buffer exceeds the platform address space",
        )
    })?;
    let cursor = ArtifactBufferedCursor::new(source, capacity)?;
    RunReader::open(cursor, plan)
}

pub(crate) trait EncodedSortRecordSource: Debug {
    fn next_sort_record(&mut self) -> Result<Option<SortRecord>>;
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ArtifactSortErrorDomain {
    pub contract_code: &'static str,
    pub corrupt_code: &'static str,
    pub limit_code: &'static str,
    pub subject: &'static str,
}

impl ArtifactSortErrorDomain {
    fn contract(self, message: impl Into<String>) -> StableError {
        StableError::new(self.contract_code, message)
    }

    fn corrupt(self, message: impl Into<String>) -> StableError {
        StableError::new(self.corrupt_code, message)
    }

    fn limit(self, message: impl Into<String>) -> StableError {
        StableError::new(self.limit_code, message)
    }

    fn message(self, detail: &str) -> String {
        format!("{} {detail}", self.subject)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ArtifactSortReceipt {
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
pub(crate) struct ArtifactSortedRun {
    artifact: ScratchArtifact,
    plan: SortPlan,
}

impl ArtifactSortedRun {
    pub fn into_parts(self) -> (ScratchArtifact, SortPlan) {
        (self.artifact, self.plan)
    }
}

#[derive(Debug)]
pub(crate) struct ArtifactSortOutput {
    pub run: Option<ArtifactSortedRun>,
    pub receipt: ArtifactSortReceipt,
}

pub(crate) fn sort_artifact_records(
    source: &mut dyn EncodedSortRecordSource,
    workspace: &mut dyn ArtifactBuildWorkspace,
    plan: SortPlan,
    errors: ArtifactSortErrorDomain,
) -> Result<ArtifactSortOutput> {
    let mut tracker = ScratchTracker::new(plan, errors);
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

    while let Some(record) = source.next_sort_record()? {
        observe_record(&mut observed, &record, plan.shape, errors)?;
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
                errors,
            )?);
            chunk_memory = 0;
        }
        chunk_memory = chunk_memory
            .checked_add(memory)
            .ok_or_else(|| errors.limit(errors.message("sort chunk memory overflows")))?;
        if chunk_memory > plan.policy.run_memory_bytes {
            return Err(errors.limit(errors.message("sort record exceeds run memory")));
        }
        chunk.push(record);
    }
    if !chunk.is_empty() {
        runs.push(spill_chunk(chunk, workspace, &mut tracker, plan, errors)?);
    }
    if observed != plan.shape {
        return Err(errors.contract(errors.message("sort source disagrees with its frozen shape")));
    }
    let initial_runs = u32::try_from(runs.len())
        .map_err(|_| errors.limit(errors.message("initial run count exceeds u32")))?;
    if initial_runs > plan.initial_runs {
        return Err(errors.limit(errors.message("sort exceeded its initial run plan")));
    }
    if runs.is_empty() {
        return Ok(ArtifactSortOutput {
            run: None,
            receipt: ArtifactSortReceipt::default(),
        });
    }

    let mut passes = 0_u16;
    while runs.len() > 1 {
        passes = passes
            .checked_add(1)
            .ok_or_else(|| errors.limit(errors.message("merge pass count overflows")))?;
        if passes > plan.merge_passes {
            return Err(errors.limit(errors.message("sort exceeded its merge pass plan")));
        }
        runs = merge_round(runs, workspace, &mut tracker, plan, errors)?;
    }
    let final_run = runs.pop().expect("nonempty run set was checked");
    let receipt = ArtifactSortReceipt {
        source_records: observed.records,
        source_key_bytes: observed.key_bytes,
        source_value_bytes: observed.value_bytes,
        initial_runs,
        merge_passes: passes,
        scratch_peak_bytes: tracker.peak_bytes,
        scratch_peak_entries: tracker.peak_entries,
        final_run_bytes: final_run.artifact.bytes,
    };
    Ok(ArtifactSortOutput {
        run: Some(ArtifactSortedRun {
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
    errors: ArtifactSortErrorDomain,
}

impl RecordsRunEmitter {
    fn new(
        records: Vec<SortRecord>,
        plan: SortPlan,
        errors: ArtifactSortErrorDomain,
    ) -> Result<Self> {
        if records.is_empty() {
            return Err(errors.contract(errors.message("cannot emit an empty sort run")));
        }
        let body_bytes = records.iter().try_fold(0_u64, |total, record| {
            total
                .checked_add(record.encoded_bytes()?)
                .ok_or_else(|| errors.limit(errors.message("run body bytes overflow")))
        })?;
        Ok(Self {
            stats: RunStats {
                records: records.len() as u64,
                body_bytes,
                file_bytes: raw_run_file_bytes(body_bytes)?,
            },
            records: Some(records),
            plan,
            errors,
        })
    }
}

impl ArtifactFileEmitter for RecordsRunEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.stats.file_bytes
    }

    fn emit(&mut self, output: &mut dyn std::io::Write) -> Result<()> {
        let records = self.records.take().ok_or_else(|| {
            self.errors
                .contract(self.errors.message("run emitter cannot be consumed twice"))
        })?;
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
    errors: ArtifactSortErrorDomain,
) -> Result<RunArtifact> {
    records.sort_unstable_by(|left, right| left.key().cmp(right.key()));
    if records
        .windows(2)
        .any(|pair| pair[0].key() == pair[1].key())
    {
        return Err(errors.corrupt(errors.message("sort input contains a duplicate key")));
    }
    let mut emitter = RecordsRunEmitter::new(records, plan, errors)?;
    tracker.admit(emitter.maximum_bytes())?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let run = RunArtifact {
        artifact,
        stats: emitter.stats,
    };
    tracker.insert(&run.artifact)?;
    verify_run(&run, plan, errors)?;
    Ok(run)
}

fn merge_round(
    runs: Vec<RunArtifact>,
    workspace: &mut dyn ArtifactBuildWorkspace,
    tracker: &mut ScratchTracker,
    plan: SortPlan,
    errors: ArtifactSortErrorDomain,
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
                    .ok_or_else(|| errors.limit(errors.message("merge record count overflows")))?;
                total.body_bytes = total
                    .body_bytes
                    .checked_add(run.stats.body_bytes)
                    .ok_or_else(|| errors.limit(errors.message("merge body bytes overflow")))?;
                Ok(total)
            },
        )?;
        let source = MergeSource::open(&group, plan, errors)?;
        let mut emitter = MergeRunEmitter::new(source, plan, expected, errors)?;
        tracker.admit(emitter.maximum_bytes())?;
        let artifact = workspace.write_seekable_scratch(&mut emitter)?;
        let stats = emitter
            .summary
            .ok_or_else(|| errors.corrupt(errors.message("merge emitter returned no summary")))?;
        let merged = RunArtifact { artifact, stats };
        tracker.insert(&merged.artifact)?;
        verify_run(&merged, plan, errors)?;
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
    readers: Vec<BufferedSortRunReader>,
    current: Vec<Option<SortRecord>>,
    heap: BinaryHeap<Reverse<(Vec<u8>, usize)>>,
    errors: ArtifactSortErrorDomain,
}

impl MergeSource {
    fn open(runs: &[RunArtifact], plan: SortPlan, errors: ArtifactSortErrorDomain) -> Result<Self> {
        let mut readers = Vec::with_capacity(runs.len());
        let mut current = Vec::with_capacity(runs.len());
        let mut heap = BinaryHeap::with_capacity(runs.len());
        for (index, run) in runs.iter().enumerate() {
            let mut reader = open_buffered_sort_run(run.artifact.source.clone(), plan)?;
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
            errors,
        })
    }

    fn next_record(&mut self) -> Result<Option<SortRecord>> {
        let Some(Reverse((key, index))) = self.heap.pop() else {
            return Ok(None);
        };
        let record = self.current[index].take().ok_or_else(|| {
            self.errors
                .corrupt(self.errors.message("merge heap has no current record"))
        })?;
        if record.key() != key {
            return Err(self
                .errors
                .corrupt(self.errors.message("merge heap key changed")));
        }
        if self
            .heap
            .peek()
            .is_some_and(|Reverse((next, _))| next == &key)
        {
            return Err(self
                .errors
                .corrupt(self.errors.message("merge encountered a duplicate key")));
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
    errors: ArtifactSortErrorDomain,
}

impl MergeRunEmitter {
    fn new(
        source: MergeSource,
        plan: SortPlan,
        mut expected: RunStats,
        errors: ArtifactSortErrorDomain,
    ) -> Result<Self> {
        expected.file_bytes = raw_run_file_bytes(expected.body_bytes)?;
        Ok(Self {
            source: Some(source),
            plan,
            expected,
            summary: None,
            errors,
        })
    }
}

impl ArtifactSeekableFileEmitter for MergeRunEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.expected.file_bytes
    }

    fn maximum_rewrite_lag_bytes(&self) -> Option<u64> {
        Some(0)
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()> {
        let mut source = self.source.take().ok_or_else(|| {
            self.errors.contract(
                self.errors
                    .message("merge emitter cannot be consumed twice"),
            )
        })?;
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
            return Err(self.errors.corrupt(
                self.errors
                    .message("merge output disagrees with its declaration"),
            ));
        }
        self.summary = Some(summary);
        Ok(())
    }
}

fn verify_run(run: &RunArtifact, plan: SortPlan, errors: ArtifactSortErrorDomain) -> Result<()> {
    if run.artifact.bytes != run.stats.file_bytes {
        return Err(errors.corrupt(errors.message("sort run bytes disagree with its summary")));
    }
    let reader = open_buffered_sort_run(run.artifact.source.clone(), plan)?;
    if reader.record_count() != run.stats.records {
        return Err(errors.corrupt(errors.message("verified run count changed after publication")));
    }
    Ok(())
}

fn observe_record(
    observed: &mut SourceShape,
    record: &SortRecord,
    limit: SourceShape,
    errors: ArtifactSortErrorDomain,
) -> Result<()> {
    observed.records = observed
        .records
        .checked_add(1)
        .ok_or_else(|| errors.contract(errors.message("source record count overflows")))?;
    observed.key_bytes = observed
        .key_bytes
        .checked_add(record.key().len() as u64)
        .ok_or_else(|| errors.contract(errors.message("source key bytes overflow")))?;
    observed.value_bytes = observed
        .value_bytes
        .checked_add(record.value().len() as u64)
        .ok_or_else(|| errors.contract(errors.message("source value bytes overflow")))?;
    observed.maximum_key_bytes = observed.maximum_key_bytes.max(
        u32::try_from(record.key().len())
            .map_err(|_| errors.contract(errors.message("sort key exceeds u32")))?,
    );
    observed.maximum_value_bytes = observed.maximum_value_bytes.max(
        u32::try_from(record.value().len())
            .map_err(|_| errors.contract(errors.message("sort value exceeds u32")))?,
    );
    if observed.records > limit.records
        || observed.key_bytes > limit.key_bytes
        || observed.value_bytes > limit.value_bytes
        || observed.maximum_key_bytes > limit.maximum_key_bytes
        || observed.maximum_value_bytes > limit.maximum_value_bytes
    {
        return Err(errors.contract(errors.message("source exceeds its frozen sort shape")));
    }
    Ok(())
}

#[derive(Debug)]
struct ScratchTracker {
    plan: SortPlan,
    errors: ArtifactSortErrorDomain,
    current_bytes: u64,
    current_entries: u32,
    peak_bytes: u64,
    peak_entries: u32,
}

impl ScratchTracker {
    fn new(plan: SortPlan, errors: ArtifactSortErrorDomain) -> Self {
        Self {
            plan,
            errors,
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
            .ok_or_else(|| {
                self.errors
                    .limit(self.errors.message("sort scratch admission overflows"))
            })?;
        let entries = self.current_entries.checked_add(1).ok_or_else(|| {
            self.errors
                .limit(self.errors.message("sort scratch entries overflow"))
        })?;
        if bytes > self.plan.maximum_scratch_bytes || entries > self.plan.maximum_live_files {
            return Err(self
                .errors
                .limit(self.errors.message("sort exceeds its frozen scratch plan")));
        }
        Ok(())
    }

    fn insert(&mut self, artifact: &ScratchArtifact) -> Result<()> {
        self.current_bytes = self
            .current_bytes
            .checked_add(artifact.bytes)
            .ok_or_else(|| {
                self.errors
                    .limit(self.errors.message("sort scratch bytes overflow"))
            })?;
        self.current_entries = self.current_entries.checked_add(1).ok_or_else(|| {
            self.errors
                .limit(self.errors.message("sort scratch entries overflow"))
        })?;
        self.peak_bytes = self.peak_bytes.max(self.current_bytes);
        self.peak_entries = self.peak_entries.max(self.current_entries);
        if self.current_bytes > self.plan.maximum_scratch_bytes
            || self.current_entries > self.plan.maximum_live_files
        {
            return Err(self
                .errors
                .limit(self.errors.message("sort scratch receipt exceeds plan")));
        }
        Ok(())
    }

    fn remove(&mut self, artifact: &ScratchArtifact) -> Result<()> {
        self.current_bytes = self
            .current_bytes
            .checked_sub(artifact.bytes)
            .ok_or_else(|| {
                self.errors
                    .corrupt(self.errors.message("sort scratch bytes underflow"))
            })?;
        self.current_entries = self.current_entries.checked_sub(1).ok_or_else(|| {
            self.errors
                .corrupt(self.errors.message("sort scratch entries underflow"))
        })?;
        Ok(())
    }
}
