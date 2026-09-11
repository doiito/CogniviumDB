use std::cmp::Ordering;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_api::{Checkpoint, HistoryMutation, MutationBatch};
use cognivium_storage_columnar::PhysicalRow;
use cognivium_storage_delta::{DeltaMemTable, PhysicalMergeCursor};
use cognivium_types::CommitSeq;

use crate::{LocalStorage, checkpoint_writer, corrupt, lifecycle, manifest, publisher};

impl LocalStorage {
    /// Atomically add a strictly key/commit-sorted history at the current head.
    /// Existing versions are never overwritten; equal keys require byte identity.
    /// The caller owns semantic/WAL validation. Storage validates physical input,
    /// preserves all existing history, and publishes through the normal Manifest.
    pub fn augment_history(
        &self,
        expected_head: CommitSeq,
        history: impl IntoIterator<Item = Result<HistoryMutation>>,
    ) -> Result<Checkpoint> {
        let _maintenance = self.lock_maintenance()?;
        let _io_context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let (old_manifest, bases, runs, delta_rows) = {
            let state = self.read_state()?;
            if state.head != expected_head {
                return Err(StableError::new(
                    "HISTORY_HEAD_CHANGED",
                    "history augmentation requires the exact current storage head",
                ));
            }
            (
                state.file_view.manifest.clone(),
                state.file_view.bases.clone(),
                state.file_view.runs.clone(),
                state.delta.snapshot().cursor(),
            )
        };
        let generation = publisher::next_generation(
            &self.directory,
            old_manifest.generation,
            self.config.max_directory_entries,
            &self.device_io,
            &self.metadata_memory,
        )?;
        let readers = bases
            .iter()
            .map(Arc::as_ref)
            .chain(runs.iter().map(|run| run.reader()))
            .collect::<Vec<_>>();
        let mut existing = PhysicalMergeCursor::through_delta(&readers, delta_rows, expected_head)?;
        let mut history = history.into_iter();
        let mut previous = None;
        let mut next_history = || -> Result<Option<PhysicalRow>> {
            let Some(item) = history.next() else {
                return Ok(None);
            };
            let item = item?;
            let key = (item.mutation.resource_id.clone(), item.commit_seq);
            if item.commit_seq.0 == 0
                || item.commit_seq > expected_head
                || previous.as_ref().is_some_and(|previous| previous >= &key)
            {
                return Err(StableError::new(
                    "INVALID_HISTORY_ORDER",
                    "history must be strictly key/commit sorted within 1..=head",
                ));
            }
            let batch = MutationBatch {
                mutations: vec![item.mutation],
            };
            self.validate_batch(&batch)?;
            let mutation = batch.mutations.into_iter().next().expect("one mutation");
            previous = Some(key);
            Ok(Some(PhysicalRow {
                resource_id: mutation.resource_id,
                commit_seq: item.commit_seq,
                type_url: mutation.type_url,
                schema_version: mutation.schema_version,
                operation: crate::to_row_operation(mutation.operation),
                payload: mutation.payload,
            }))
        };
        let mut old = existing.next_row()?;
        let mut added = next_history()?;
        let merged = std::iter::from_fn(|| {
            let order = match (&old, &added) {
                (Some(old), Some(added)) => {
                    (&old.resource_id, old.commit_seq).cmp(&(&added.resource_id, added.commit_seq))
                }
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => return None,
            };
            Some((|| {
                let result = match order {
                    Ordering::Less => {
                        let result = old.take().expect("old row exists");
                        old = existing.next_row()?;
                        result
                    }
                    Ordering::Greater => {
                        let result = added.take().expect("added row exists");
                        added = next_history()?;
                        result
                    }
                    Ordering::Equal => {
                        if old != added {
                            return Err(corrupt(
                                "history augmentation conflicts with an existing version",
                            ));
                        }
                        let result = old.take().expect("equal rows exist");
                        old = existing.next_row()?;
                        added = next_history()?;
                        result
                    }
                };
                Ok(result)
            })())
        });
        let published = checkpoint_writer::publish_sorted_bases(
            merged,
            checkpoint_writer::BasePublishContext {
                directory: &self.directory,
                generation,
                config: &self.config,
                cache: &self.row_group_cache,
                codecs: &self.column_codecs,
                governor: &self.device_io,
                metadata_memory: &self.metadata_memory,
            },
        )?;
        let next_manifest = manifest::Manifest {
            format_version: old_manifest.format_version,
            generation,
            base_watermark: expected_head,
            durable_delta_watermark: expected_head,
            bases: published.bindings,
            runs: Vec::new(),
            range_watermarks: manifest::uniform_coverage(
                old_manifest.format_version,
                expected_head,
            ),
        };
        let retired = lifecycle::retired_between(&old_manifest, &bases, &runs, &next_manifest)?;
        let next_delta =
            DeltaMemTable::with_budget(self.config.delta_limits(), self.delta_budget.clone())?;
        let bytes = manifest::encode(&next_manifest, &self.config)?;
        let manifest_digest = Digest::blake3(&bytes);
        let next_view = self.next_file_view(next_manifest, published.readers, Vec::new())?;
        lifecycle::ensure_output_space(
            &self.directory,
            0,
            0,
            &self.config,
            &self.device_io,
            &self.metadata_memory,
        )?;
        // All fallible validation precedes publication. Keep the state guard
        // across the durable pointer switch, so no successful reader can observe
        // a published Manifest paired with an old in-process view.
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.head != expected_head
            || state.file_view.manifest.generation != old_manifest.generation
        {
            return Err(corrupt("storage state changed during history augmentation"));
        }
        state.retired.try_reserve(retired.len()).map_err(|_| {
            crate::source_policy::backpressure("history retirement allocation failed")
        })?;
        let publication = self.before_install(self.publish_manifest(&bytes)?)?;
        state.file_view = next_view;
        state.delta = next_delta;
        state.retired.extend(retired);
        state.last_checkpoint_input_rows = published.input_rows;
        state.last_checkpoint_output_segments = state.file_view.bases.len();
        state.last_checkpoint_max_buffered_rows = published.maximum_buffered_rows;
        state.last_checkpoint_max_buffered_bytes = published.maximum_buffered_bytes;
        state.last_checkpoint_encoded_bytes = published.encoded_bytes;
        self.complete_publication(publication)?;
        Ok(Checkpoint {
            commit_seq: expected_head,
            manifest_digest,
        })
    }
}
