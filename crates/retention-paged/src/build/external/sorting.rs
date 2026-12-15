//! Frozen-plan selection; both paths validate the actual source before emit.
use std::sync::Arc;

use cognivium_common::{Deadline, Result};
use cognivium_external_sort::{
    ExternalSortIoTelemetry, ExternalSorter, ResidentSortedOutput, ResidentSorter, ScratchRoot,
    SharedSortedOutput, SharedSortedOutputIterator, SortRecord,
};

use super::{RetentionExternalTableBuildPlan, RetentionExternalTableSource};
use crate::build::RetentionBuildResources;
use crate::format::{RetentionRecord, RetentionTable};
use crate::{RetentionRecordCursor, RetentionRecordSource};

enum Sorter {
    Resident(Box<ResidentSorter>),
    External(Box<ExternalSorter>),
}

#[derive(Debug)]
enum Output {
    Resident(Arc<ResidentSortedOutput>),
    External(SharedSortedOutput),
}

impl Sorter {
    fn telemetry(&self) -> ExternalSortIoTelemetry {
        match self {
            Self::Resident(sorter) => sorter.io_telemetry(),
            Self::External(sorter) => sorter.io_telemetry(),
        }
    }
    fn push(&mut self, record: SortRecord) -> Result<()> {
        match self {
            Self::Resident(sorter) => sorter.push(record),
            Self::External(sorter) => sorter.push(record),
        }
    }
    fn finish(self) -> Result<Output> {
        match self {
            Self::Resident(sorter) => Ok(Output::Resident(Arc::new(sorter.finish()?))),
            Self::External(sorter) => Ok(Output::External(sorter.finish()?.into_shared())),
        }
    }
}

pub(super) fn sort_source(
    source: &RetentionExternalTableSource,
    expected: RetentionExternalTableBuildPlan,
    resources: &RetentionBuildResources,
    scratch: &ScratchRoot,
    emergency_reserve_bytes: u64,
    deadline: Deadline,
) -> Result<(Arc<dyn RetentionRecordSource>, ExternalSortIoTelemetry)> {
    deadline.check()?;
    let mut sorter = if ResidentSorter::supports(expected.sort) {
        Sorter::Resident(Box::new(ResidentSorter::create_with_runtime(
            expected.admission,
            resources.codecs(),
            resources.memory(),
            deadline,
        )?))
    } else {
        let sorter = if let Some(encryption) = resources.scratch_encryption() {
            ExternalSorter::create_encrypted_with_runtime(
                scratch,
                cognivium_external_sort::ExternalSortRuntimeAdmission::new(
                    expected.admission,
                    resources.codecs(),
                )?,
                resources.memory(),
                emergency_reserve_bytes,
                encryption.clone(),
                deadline,
            )?
        } else {
            ExternalSorter::create_with_runtime(
                scratch,
                expected.admission,
                resources.codecs(),
                resources.memory(),
                emergency_reserve_bytes,
            )?
        };
        Sorter::External(Box::new(sorter))
    };
    let telemetry = sorter.telemetry();
    source.records().scan(deadline, &mut |record| {
        deadline.check()?;
        if record.table() != expected.source.table {
            return Err(super::table::contract(
                "retention external emission contains the wrong table",
            ));
        }
        sorter.push(SortRecord::new(
            record.encode_key()?,
            record.encode_value()?,
        )?)?;
        Ok(true)
    })?;
    let output = sorter.finish()?;
    Ok((
        Arc::new(SortedRetentionSource {
            table: expected.source.table,
            deadline,
            output,
        }),
        telemetry,
    ))
}

#[derive(Debug)]
struct SortedRetentionSource {
    table: RetentionTable,
    deadline: Deadline,
    output: Output,
}

impl RetentionRecordSource for SortedRetentionSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        self.deadline.check()?;
        match &self.output {
            Output::Resident(output) => Ok(Box::new(ResidentRetentionCursor {
                table: self.table,
                deadline: self.deadline,
                output: output.clone(),
                next: 0,
            })),
            Output::External(output) => Ok(Box::new(ExternalRetentionCursor {
                table: self.table,
                records: output.open(self.deadline)?,
            })),
        }
    }
}

#[derive(Debug)]
struct ResidentRetentionCursor {
    table: RetentionTable,
    deadline: Deadline,
    output: Arc<ResidentSortedOutput>,
    next: usize,
}

impl RetentionRecordCursor for ResidentRetentionCursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        self.deadline.check()?;
        let Some(record) = self.output.get(self.next) else {
            return Ok(None);
        };
        let decoded = RetentionRecord::decode(self.table, record.key(), record.value())?;
        self.next += 1;
        Ok(Some(decoded))
    }
}

#[derive(Debug)]
struct ExternalRetentionCursor {
    table: RetentionTable,
    records: SharedSortedOutputIterator,
}

impl RetentionRecordCursor for ExternalRetentionCursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        self.records
            .next()
            .transpose()?
            .map(|record| RetentionRecord::decode(self.table, record.key(), record.value()))
            .transpose()
    }
}
