//! Direct packing of visible scalar attributes. No JSON projection or
//! serialization of unrelated fields is required for this path.
use super::*;

pub(in crate::engine) struct DirectBatch {
    schema: QueryBatchSchema,
    builders: Vec<ColumnBuilder>,
    rows: usize,
    capacity: usize,
}

impl DirectBatch {
    pub(in crate::engine) fn new(
        schema: &QueryBatchSchema,
        capacity: usize,
        mut charge: impl FnMut(usize) -> Result<()>,
    ) -> Result<Option<Self>> {
        if schema.columns.is_empty()
            || !schema
                .columns
                .iter()
                .all(|c| c.typed_attribute || c.name == "id")
        {
            return Ok(None);
        }
        // Reserve fixed-width buffers, validity bits, string offsets, column
        // names and builder metadata. SQL pages are bounded by AUTHORITY_BATCH_ROWS.
        let fixed = schema
            .columns
            .len()
            .saturating_mul(2048usize.saturating_add(capacity.saturating_mul(32)));
        charge(fixed)?;
        let builders = schema
            .columns
            .iter()
            .map(|c| ColumnBuilder::new(c.kind, capacity))
            .collect();
        Ok(Some(Self {
            schema: schema.clone(),
            builders,
            rows: 0,
            capacity,
        }))
    }

    pub(in crate::engine) fn len(&self) -> usize {
        self.rows
    }

    pub(in crate::engine) fn push(
        &mut self,
        id: &str,
        attrs: &BTreeMap<String, Value>,
        mut charge: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if self.rows >= self.capacity {
            return Err(Error::Conflict("SQL projection exceeded page size".into()));
        }
        for (column, builder) in self.schema.columns.iter().zip(&mut self.builders) {
            if let Some(key) = column.name.strip_prefix("attr.") {
                let v = attrs.get(key);
                if let Some(Value::String(s)) = v {
                    charge(s.len().saturating_mul(4))?;
                }
                builder.append_attribute(column.kind, v)?;
            } else if let ColumnBuilder::Utf8(ids) = builder {
                charge(id.len().saturating_mul(4))?;
                ids.append_value(id);
            } else {
                return Err(Error::Conflict("invalid SQL identity column".into()));
            }
        }
        self.rows += 1;
        Ok(())
    }
    pub(in crate::engine) fn finish(self) -> Result<RecordBatch> {
        self.schema.finish_builders(self.builders)
    }
}
