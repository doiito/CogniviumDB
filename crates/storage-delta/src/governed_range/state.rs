use super::*;

impl State {
    pub(super) fn new(
        readers: &[&SegmentReader],
        delta: &DeltaSnapshot,
        options: GovernedRangeMergeOptions<'_>,
        frame: MemoryReservation,
    ) -> Result<Self> {
        let mut state = Self {
            sources: Vec::new(),
            heap: BinaryHeap::new(),
            upper: options.upper.clone(),
            after: options.after.cloned(),
            snapshot: options.snapshot,
            work: options.work,
            memory: options.memory,
            _frame: frame,
        };
        let count = readers.len().checked_add(1).ok_or_else(limit)?;
        state
            .sources
            .try_reserve_exact(count)
            .map_err(|_| limit())?;
        state.heap.try_reserve_exact(count).map_err(|_| limit())?;
        let start = options.after.unwrap_or(options.lower);
        for reader in readers {
            // Enumeration is charged even for validated metadata-only pruning.
            state.admit(1)?;
            if reader
                .resource_range()
                .is_none_or(|(min, max)| max < start.as_str() || min >= options.upper.as_str())
            {
                continue;
            }
            let source = reader.governed_lazy_cursor_from(
                start,
                options.observer.clone(),
                state.work.clone(),
                state.memory.clone(),
            )?;
            state.push_source(Source::Columnar(Box::new(source)))?;
        }
        state.admit(1)?;
        if delta
            .resource_range()
            .is_some_and(|(min, max)| max >= start && min < options.upper)
        {
            state.admit(1)?;
            state.push_source(Source::Delta(delta.cursor_from(start)))?;
        }
        state.check()?;
        Ok(state)
    }

    fn admit(&self, units: usize) -> Result<()> {
        self.work
            .with_budget(|budget| budget.consume_candidates(units))
    }
    fn check(&self) -> Result<()> {
        self.work.with_budget(|budget| budget.check_deadline())
    }

    fn push_source(&mut self, source: Source) -> Result<()> {
        let index = self.sources.len();
        self.sources.push(Some(source));
        if let Some(row) = self.read_source(index)? {
            self.heap.push(HeapEntry { row, source: index });
        }
        Ok(())
    }
    fn read_source(&mut self, index: usize) -> Result<Option<GovernedRangeRow>> {
        self.check()?;
        let row = match self.sources[index].as_mut().expect("active merge source") {
            Source::Columnar(source) => source
                .next_row()?
                .map(|row| GovernedRangeRow::columnar(row, self.work.clone(), self.memory.clone())),
            Source::Delta(source) => {
                // Pay before persistent cursor access, including final EOF.
                self.work
                    .with_budget(|budget| budget.consume_candidates(1))?;
                source
                    .next()
                    .map(|row| GovernedRangeRow::delta(row, self.work.clone(), self.memory.clone()))
            }
        };
        self.check()?;
        if row
            .as_ref()
            .is_none_or(|row| row.resource_id() >= &self.upper)
        {
            self.sources[index] = None;
            return Ok(None);
        }
        Ok(row)
    }
    fn pop_row(&mut self) -> Result<Option<GovernedRangeRow>> {
        self.check()?;
        let Some(entry) = self.heap.pop() else {
            return Ok(None);
        };
        if self
            .heap
            .peek()
            .is_some_and(|next| next.row.key() == entry.row.key())
        {
            return Err(corrupt());
        }
        if let Some(next) = self.read_source(entry.source)? {
            if next.key() <= entry.row.key() {
                return Err(corrupt());
            }
            self.heap.push(HeapEntry {
                row: next,
                source: entry.source,
            });
        }
        Ok(Some(entry.row))
    }
    pub(super) fn next_id(&mut self) -> Result<Option<GovernedRangeStep>> {
        let Some(first) = self.pop_row()? else {
            return Ok(None);
        };
        let mut latest = None;
        // Keep one anchor instead of allocating/copying the logical ID or a
        // previous key. Only a constant number of row/group owners survive.
        while self
            .heap
            .peek()
            .is_some_and(|entry| entry.row.resource_id() == first.resource_id())
        {
            let row = self.pop_row()?.expect("heap entry exists");
            if row.commit_seq() <= self.snapshot {
                latest = Some(row);
            }
        }
        let excluded = self
            .after
            .as_ref()
            .is_some_and(|after| first.resource_id() <= after);
        let winner = latest
            .or_else(|| (first.commit_seq() <= self.snapshot).then_some(first))
            .filter(|row| !excluded && row.is_put());
        self.check()?;
        Ok(Some(GovernedRangeStep { winner }))
    }
}
