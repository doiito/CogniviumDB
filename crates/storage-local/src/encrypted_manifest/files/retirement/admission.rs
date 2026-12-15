use super::*;
use std::collections::BTreeSet;

impl EncryptedManifestFiles<'_> {
    pub(in crate::encrypted_manifest::files) fn retirement_context(
        &self,
    ) -> Result<RetirementContext<'_>> {
        Ok(RetirementContext {
            config: self.config,
            memory: self.memory,
            physical_metrics: &self.physical_metrics,
            parent: self.control_parent(),
            view: self.current_view.as_ref().ok_or_else(stale)?,
            pending: self.retired.pending(),
        })
    }

    pub(in crate::encrypted_manifest::files) fn admit_retirement(
        &self,
        previous: &EncryptedManifest,
        indices: impl Iterator<Item = usize> + Clone,
        next_bound: usize,
    ) -> Result<RetirementAdmission> {
        self.retirement_context()?
            .admit(previous, indices, next_bound)
    }

    pub(in crate::encrypted_manifest::files) fn admit_retirement_for_next(
        &self,
        previous: Option<&EncryptedManifest>,
        next: &EncryptedManifest,
    ) -> Result<RetirementAdmission> {
        let Some(previous) = previous else {
            if self.current_view.is_some() {
                return Err(stale());
            }
            return Ok(RetirementAdmission {
                origin: self.physical_metrics.clone(),
                account: self.memory.clone(),
                parent: self.control_parent(),
                view: None,
                batch: None,
                next_bound: next.physical.len(),
                _work: None,
                catalog: Default::default(),
            });
        };
        if preserved_prefix(&previous.logical, next) {
            return self.admit_retirement(previous, std::iter::empty(), next.physical.len());
        }
        let work = reserve_memory(self.memory, lookup_bytes(next.physical.len())?)?;
        let ids = next
            .physical
            .iter()
            .map(|p| p.file_id.as_str())
            .collect::<BTreeSet<_>>();
        let indices = previous
            .physical
            .iter()
            .enumerate()
            .filter_map(|(i, p)| (!ids.contains(p.file_id.as_str())).then_some(i));
        let mut admitted = self.admit_retirement(previous, indices, next.physical.len())?;
        drop(ids);
        if admitted._work.is_none() {
            admitted._work = Some(work);
        }
        Ok(admitted)
    }
}

impl RetirementAdmission {
    pub(in crate::encrypted_manifest::files) fn apply_catalog(&self, next: &mut EncryptedManifest) {
        next.retired = self.catalog.clone();
        if !next.retired.is_empty() {
            next.format_version = crate::encrypted_manifest::RETIREMENT_FORMAT_VERSION;
        }
    }
    pub(in crate::encrypted_manifest::files) fn matches_owner(
        &self,
        owner: &EncryptedManifestFiles<'_>,
    ) -> bool {
        let same_view = match (&self.view, &owner.current_view) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        same_view
            && Arc::ptr_eq(&self.origin, &owner.physical_metrics)
            && self.account.shares_account(owner.memory)
            && self.parent == owner.control_parent()
    }

    pub(in crate::encrypted_manifest::files) fn into_batch(
        mut self,
        owner: &EncryptedManifestFiles<'_>,
        next: &EncryptedManifest,
    ) -> Result<Option<Box<RetirementBatch>>> {
        if !self.matches_owner(owner)
            || next.physical.len() > self.next_bound
            || next.retired != self.catalog
            || !next.retired.is_paid_on(owner.memory)
        {
            return Err(stale());
        }
        let Some(view) = &self.view else {
            return if self.batch.is_none() {
                Ok(None)
            } else {
                Err(stale())
            };
        };
        if self.batch.is_none() && preserved_prefix(&view.manifest, next) {
            return Ok(None);
        }
        if self._work.is_none() {
            return Err(stale());
        }
        let ids = next
            .physical
            .iter()
            .map(|p| p.file_id.as_str())
            .collect::<BTreeSet<_>>();
        let mut entries = self
            .batch
            .as_ref()
            .map(|b| b.entries.iter())
            .into_iter()
            .flatten();
        for (index, logical) in view
            .manifest
            .bases
            .iter()
            .map(|b| &b.file)
            .chain(view.manifest.runs.iter().map(|r| &r.file))
            .enumerate()
        {
            if ids.contains(logical.file_id.as_str()) {
                continue;
            }
            let entry = entries.next().ok_or_else(stale)?;
            if entry.index != index
                || entry.name != logical.name
                || entry.physical.file_id != logical.file_id
                || entry.retired_generation != next.generation
                || entry.lease.as_ref().is_none_or(|lease| !lease.is_live())
            {
                return Err(stale());
            }
        }
        if entries.next().is_some() {
            return Err(stale());
        }
        let count = self.batch.as_ref().map_or(0, |b| b.entries.len());
        if owner
            .retired
            .pending()
            .checked_add(count)
            .is_none_or(|n| n > owner.config.max_directory_entries)
        {
            return Err(limit());
        }
        Ok(self.batch.take())
    }
}

impl RetirementContext<'_> {
    pub(in crate::encrypted_manifest::files) fn admit(
        &self,
        previous: &EncryptedManifest,
        indices: impl Iterator<Item = usize> + Clone,
        next_bound: usize,
    ) -> Result<RetirementAdmission> {
        let view = self.view;
        if view.manifest != previous.logical || !self.physical_metrics.shares_account(self.memory) {
            return Err(stale());
        }
        let maximum = self
            .config
            .max_directory_entries
            .checked_add(1)
            .ok_or_else(limit)?;
        let count = indices.clone().take(maximum).count();
        if self
            .pending
            .checked_add(count)
            .is_none_or(|n| n > self.config.max_directory_entries)
        {
            return Err(limit());
        }
        let mut admitted = RetirementAdmission {
            origin: Arc::clone(self.physical_metrics),
            account: self.memory.clone(),
            parent: self.parent,
            view: Some(view.clone()),
            batch: None,
            next_bound,
            _work: None,
            catalog: previous.retired.clone(),
        };
        if count == 0 {
            return Ok(admitted);
        }
        let work = reserve_memory(self.memory, lookup_bytes(next_bound)?)?;
        let memory = reserve_memory(
            self.memory,
            record_bytes(previous, indices.clone().take(count + 1))?,
        )?;
        let generation = previous.generation.checked_add(1).ok_or_else(limit)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|_| super::super::allocation_failed())?;
        for index in indices.take(count + 1) {
            if entries.len() >= count {
                return Err(stale());
            }
            if entries
                .last()
                .is_some_and(|old: &RetiredInput| old.index >= index)
            {
                return Err(stale());
            }
            let logical = logical_at(previous, index)?;
            let physical = previous.physical.get(index).ok_or_else(corrupt)?;
            let lease = if index < view.bases.len() {
                ReaderLease::Base(Arc::downgrade(&view.bases[index]))
            } else {
                ReaderLease::Run(Arc::downgrade(
                    view.runs.get(index - view.bases.len()).ok_or_else(stale)?,
                ))
            };
            entries.push(RetiredInput {
                index,
                name: logical.name.clone(),
                physical: physical.clone(),
                retired_generation: generation,
                lease: Some(lease),
            });
        }
        if entries.len() != count {
            return Err(stale());
        }
        admitted.catalog = previous.retired.append(
            self.memory,
            count,
            entries.iter().map(
                |entry| crate::encrypted_manifest::retired::RetirementRecord {
                    name: entry.name.clone(),
                    physical: entry.physical.clone(),
                    retired_generation: entry.retired_generation,
                    phase: crate::encrypted_manifest::retired::RetirementPhase::Published,
                },
            ),
        )?;
        admitted.batch = Some(Box::new(RetirementBatch {
            entries,
            next: None,
            _memory: memory,
        }));
        admitted._work = Some(work);
        Ok(admitted)
    }
}
