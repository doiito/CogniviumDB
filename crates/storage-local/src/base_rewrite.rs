//! One-segment, reversible maintenance of an already checkpointed history.
//! Never consumes the delta, advances coverage, or exposes mutable row headers.
use super::*;
use cognivium_common::ResourceBudget;

/// Trusted storage adapter. Both functions must be deterministic and pure.
/// Only Put versions are offered. The inverse must recover the original payload
/// byte-for-byte, including any application-specific identity and provenance.
pub trait ReversibleBaseCodec {
    fn convert(&self, row: &PhysicalRow) -> Result<Option<Vec<u8>>>;
    fn restore(&self, converted: &PhysicalRow) -> Result<Vec<u8>>;
}

#[derive(Debug, Clone, Copy)]
pub struct BaseRewriteCursor {
    generation: u64,
    index: usize,
}

/// One input segment may split into several outputs. An unchanged segment
/// advances the cursor without creating any output or changing the generation.
#[derive(Debug, Default)]
pub struct BaseRewriteReport {
    pub generation: u64,
    pub input_rows: usize,
    pub input_bytes: usize,
    pub changed_rows: usize,
    pub original_payload_bytes: usize,
    pub replacement_payload_bytes: usize,
    pub output_segments: usize,
    pub output_bytes: usize,
    pub maximum_buffered_bytes: usize,
    pub next: Option<BaseRewriteCursor>,
}

fn checked_add_usize(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b)
        .ok_or_else(|| limit("base rewrite byte or row count overflow"))
}

fn stale() -> StableError {
    StableError::new(
        "BASE_REWRITE_CONFLICT",
        "checkpoint head or base generation changed",
    )
}

fn candidate(row: &PhysicalRow, codec: &dyn ReversibleBaseCodec) -> Result<Option<Vec<u8>>> {
    if row.operation != RowOperation::Put {
        return Ok(None);
    }
    Ok(codec.convert(row)?.filter(|data| *data != row.payload))
}

impl BaseRewriteReport {
    fn charge_scan(&self, budget: &mut ResourceBudget) -> Result<()> {
        budget.consume_candidates(self.input_rows)?;
        budget.consume_io(usize_to_u64(self.input_bytes)?)
    }

    fn map_row(
        &mut self,
        mut row: PhysicalRow,
        codec: &dyn ReversibleBaseCodec,
        budget: &mut ResourceBudget,
    ) -> Result<PhysicalRow> {
        budget.check_deadline()?;
        let replacement = candidate(&row, codec)?;
        let bytes = replacement.as_ref().unwrap_or(&row.payload).len();
        budget.consume_io(usize_to_u64(bytes)?)?;
        if let Some(replacement) = replacement {
            let original = std::mem::replace(&mut row.payload, replacement);
            if codec.restore(&row)? != original {
                return Err(corrupt("base rewrite failed byte-exact reverse check"));
            }
            self.changed_rows = checked_add_usize(self.changed_rows, 1)?;
            self.original_payload_bytes =
                checked_add_usize(self.original_payload_bytes, original.len())?;
            self.replacement_payload_bytes =
                checked_add_usize(self.replacement_payload_bytes, bytes)?;
        }
        Ok(row)
    }
}

impl LocalStorage {
    /// Host maintenance only. Start at None and pass back the returned cursor
    /// until next is None. A fresh pass after interruption skips converted data.
    /// Each pass charges the full input segment, then output payloads on rewrite.
    pub fn rewrite_next_base(
        &self,
        expected_head: CommitSeq,
        cursor: Option<BaseRewriteCursor>,
        codec: &dyn ReversibleBaseCodec,
        budget: &mut ResourceBudget,
    ) -> Result<BaseRewriteReport> {
        budget.check_deadline()?;
        self.require_writable()?;
        self.require_plaintext_maintenance()?;
        let _maintenance = self
            .maintenance
            .try_lock()
            .map_err(transaction::maintenance_lock_error)?;
        self.ensure_write_healthy()?;
        if self.prepared_gate.is_held() {
            return Err(transaction::pending());
        }
        let _io = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let previous = {
            let state = self.read_state()?;
            let view = &state.file_view;
            if state.head != expected_head
                || view.manifest.base_watermark != expected_head
                || view.manifest.durable_delta_watermark != expected_head
                || !view.runs.is_empty()
                || cursor.is_some_and(|c| {
                    c.generation != view.manifest.generation || c.index >= view.bases.len()
                })
            {
                return Err(stale());
            }
            view.clone()
        };
        let index = cursor.map_or(0, |c| c.index);
        let mut report = BaseRewriteReport {
            generation: previous.manifest.generation,
            ..Default::default()
        };
        let Some(base) = previous.bases.get(index) else {
            return Ok(report);
        };
        report.input_rows = base.row_count();
        report.input_bytes = base.encoded_len();
        if report.input_rows > self.config.max_range_checkpoint_input_rows
            || report.input_bytes > self.config.max_range_checkpoint_input_bytes
        {
            return Err(source_policy::backpressure(
                "base rewrite exceeds segment input budget",
            ));
        }
        report.charge_scan(budget)?;
        let changed = {
            let mut probe = base.cursor();
            loop {
                budget.check_deadline()?;
                let Some(row) = probe.next_row()? else {
                    break false;
                };
                if candidate(&row, codec)?.is_some() {
                    break true;
                }
            }
        };
        let has_more = index + 1 < previous.bases.len();
        let next_index = if changed {
            report.charge_scan(budget)?;
            self.replace_base(&previous, index, codec, budget, &mut report)?;
            index + report.output_segments
        } else {
            budget.check_deadline()?;
            index + 1
        };
        report.next = has_more.then_some(BaseRewriteCursor {
            generation: report.generation,
            index: next_index,
        });
        drop(previous);
        if changed {
            self.best_effort_reclaim_locked();
        }
        Ok(report)
    }

    fn replace_base(
        &self,
        previous: &FileReadView,
        index: usize,
        codec: &dyn ReversibleBaseCodec,
        budget: &mut ResourceBudget,
        report: &mut BaseRewriteReport,
    ) -> Result<()> {
        let mut inventory = self.output_inventory(previous.manifest.generation)?;
        let generation = inventory.next_generation();
        let mut scan = previous.bases[index].cursor();
        let rows = std::iter::from_fn(|| {
            scan.next_row()
                .transpose()
                .map(|item| item.and_then(|row| report.map_row(row, codec, budget)))
        });
        let published = checkpoint_writer::publish_sorted_bases(
            rows,
            checkpoint_writer::BasePublishContext {
                directory: &self.directory,
                generation,
                config: &self.config,
                cache: &self.row_group_cache,
                codecs: &self.column_codecs,
                governor: &self.device_io,
                inventory: &mut inventory,
            },
        )?;
        let prior = &previous.manifest.bases[index];
        if published.input_rows != report.input_rows
            || report.changed_rows == 0
            || published
                .bindings
                .first()
                .and_then(|b| b.min_resource_id.as_ref())
                != prior.min_resource_id.as_ref()
            || published
                .bindings
                .last()
                .and_then(|b| b.max_resource_id.as_ref())
                != prior.max_resource_id.as_ref()
        {
            return Err(corrupt("base rewrite did not preserve history boundaries"));
        }
        report.output_segments = published.bindings.len();
        report.output_bytes = published.encoded_bytes;
        report.maximum_buffered_bytes = published.maximum_buffered_bytes;
        let mut manifest = previous.manifest.clone();
        manifest.format_version = manifest::CURRENT_FORMAT_VERSION;
        manifest.range_watermarks = Some(previous.coverage.bands().to_vec());
        manifest.generation = generation;
        manifest.bases.splice(index..=index, published.bindings);
        let mut readers = previous.bases.clone();
        readers.splice(index..=index, published.readers);
        let bytes = manifest::encode(&manifest, &self.config)?;
        inventory.admit_manifest(bytes.len(), &self.config)?;
        let retired = lifecycle::retired_between(
            &previous.manifest,
            &previous.bases,
            &previous.runs,
            &manifest,
        )?;
        let next = self.next_file_view(manifest, readers, Vec::new())?;
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if state.head != previous.manifest.base_watermark
            || state.file_view.manifest.generation != previous.manifest.generation
        {
            return Err(stale());
        }
        state.retired.try_reserve(retired.len()).map_err(|_| {
            source_policy::backpressure("base rewrite retirement allocation failed")
        })?;
        budget.check_deadline()?;
        let publication = self.before_install(self.publish_manifest(&bytes)?)?;
        state.file_view = next;
        state.retired.extend(retired);
        self.complete_publication(publication)?;
        report.generation = generation;
        Ok(())
    }
}
