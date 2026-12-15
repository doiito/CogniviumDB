use super::*;
use event::{Change, Quarantine};

struct Previous {
    tenant: String,
    id: String,
    stamp: format::Stamp,
    quarantine: Option<Quarantine>,
}

pub(super) struct Projector {
    previous: Option<Previous>,
    source: ProjectionSourceDigest,
}

impl Projector {
    pub(super) fn new(source: ProjectionSourceDigest) -> Self {
        Self {
            previous: None,
            source,
        }
    }

    pub(super) fn map_record(
        &mut self,
        record: &SortRecord,
        sink: &mut dyn FnMut(SortRecord) -> Result<()>,
    ) -> Result<()> {
        let (bindings, event) = event::decode(record)?;
        if event.seq > self.source.head() {
            return Err(invalid_predecessor());
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|row| row.stamp.bindings.identity != bindings.identity)
        {
            self.previous = None;
        }
        let previous = self.previous.as_ref();
        if previous.is_some_and(|row| {
            row.stamp.bindings != bindings
                || row.tenant != event.tenant
                || row.id != event.id
                || row.stamp.commit_seq >= event.seq
        }) {
            return Err(invalid_predecessor());
        }
        let (status, created_at, quarantine) = match event.change {
            Change::Write {
                created_at,
                quarantine,
            } => {
                if previous.is_some_and(|row| {
                    row.stamp.created_at != created_at
                        || row.stamp.status != format::Status::ReviewRequired
                        || event.status != format::Status::Committed
                }) {
                    return Err(invalid_predecessor());
                }
                (event.status, created_at, quarantine)
            }
            Change::Expire {
                expected_seq,
                expected,
            } => {
                let row = previous.ok_or_else(invalid_predecessor)?;
                if row.stamp.commit_seq != expected_seq
                    || row.stamp.status != event.status
                    || row.quarantine != Some(expected)
                {
                    return Err(invalid_predecessor());
                }
                (format::Status::Expired, row.stamp.created_at, None)
            }
        };
        let stamp = format::Stamp {
            bindings,
            status,
            created_at,
            commit_seq: event.seq,
        };
        let key = format::Key::for_entry(bindings, status, created_at);
        let previous_key = previous
            .map(|row| format::Key::for_entry(bindings, row.stamp.status, row.stamp.created_at))
            .filter(|previous_key| *previous_key != key);
        let payload_bytes = format::payload_bytes(event.id.len()).map_err(|_| plan_error())?;
        let put = projection::locator_put(key, stamp, event.id, payload_bytes)?;
        if let Some(previous_key) = previous_key {
            physical::emit(
                HistoryMutation {
                    commit_seq: CommitSeq(event.seq),
                    mutation: projection::locator_delete(previous_key)?,
                },
                sink,
            )?;
        }
        physical::emit(
            HistoryMutation {
                commit_seq: CommitSeq(event.seq),
                mutation: put,
            },
            sink,
        )?;
        if let Some(previous) = self.previous.as_mut() {
            previous.stamp = stamp;
            previous.quarantine = quarantine;
        } else {
            self.previous = Some(Previous {
                tenant: copy_identity(event.tenant)?,
                id: copy_identity(event.id)?,
                stamp,
                quarantine,
            });
        }
        Ok(())
    }

    pub(super) fn emit_coverage(
        &self,
        sink: &mut dyn FnMut(SortRecord) -> Result<()>,
    ) -> Result<()> {
        physical::emit(
            HistoryMutation {
                commit_seq: CommitSeq(self.source.head()),
                mutation: coverage::coverage_mutation(self.source)?,
            },
            sink,
        )
    }
}

fn invalid_predecessor() -> Error {
    corrupt_message("review directory backfill predecessor differs from the validated event")
}

fn copy_identity(value: &str) -> Result<String> {
    let mut copy = String::new();
    copy.try_reserve_exact(value.len())
        .map_err(|_| memory_error())?;
    copy.push_str(value);
    Ok(copy)
}

impl SortedRecordMapper for Projector {
    fn map(
        &mut self,
        record: &SortRecord,
        sink: &mut TransformSink<'_>,
    ) -> cognivium_common::Result<()> {
        self.map_record(record, &mut |row| {
            sink.push(row).map_err(integration_corruption)
        })
        .map_err(history_error)
    }

    fn finish(&mut self, sink: &mut TransformSink<'_>) -> cognivium_common::Result<()> {
        self.emit_coverage(&mut |row| sink.push(row).map_err(integration_corruption))
            .map_err(history_error)
    }
}
