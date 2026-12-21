//! The host supplies the document scope. SQL cannot discover document IDs,
//! select a different tenant, or introduce remote contexts.
use super::*;
use crate::engine::{context_registration_memory, semantic::export, semantic_read};
use arrow_array::{ArrayRef, RecordBatchOptions, StringArray, UInt64Array};
use arrow_schema::{Field, Schema};
use std::collections::{BTreeMap, BTreeSet};

const MAX_DOCUMENTS: usize = 32;
const EDGE_BYTES: usize = 2 << 20;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlGraphScope {
    pub documents: Vec<String>,
    pub graph: Option<String>,
    pub subject: Option<String>,
    pub predicate: Option<String>,
}

impl SqlGraphScope {
    fn pattern(&self) -> crate::GraphPattern<'_> {
        crate::GraphPattern {
            graph: self.graph.as_deref(),
            subject: self.subject.as_deref(),
            predicate: self.predicate.as_deref(),
        }
    }

    fn validate(&self) -> Result<()> {
        if !(1..=MAX_DOCUMENTS).contains(&self.documents.len())
            || self.documents.iter().any(|s| {
                s.trim().is_empty()
                    || s.len() > MAX_LOGICAL_ID_BYTES
                    || s.chars().any(char::is_control)
            })
            || self.documents.iter().collect::<BTreeSet<_>>().len() != self.documents.len()
            || [&self.graph, &self.subject, &self.predicate]
                .into_iter()
                .flatten()
                .any(|t| t.len() > 2048)
        {
            return Err(Error::InvalidInput("invalid SQL graph scope".into()));
        }
        export::validate_pattern(self.pattern())
    }
}

struct Source {
    read: Arc<Read>,
    scope: SqlGraphScope,
    schema: SchemaRef,
    _lease: QueryResultLease,
}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GraphEdges")
    }
}

pub(super) fn table(read: Arc<Read>, scope: &SqlGraphScope) -> Result<sql::Table> {
    if read.guard.is_some() {
        return Err(Error::Forbidden);
    }
    scope.validate()?;
    let lease = read.db.query_result_memory.retain_serialized(scope)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("document_id", DataType::Utf8, false),
        Field::new("document_version", DataType::UInt64, false),
        Field::new("graph", DataType::Utf8, true),
        Field::new("subject", DataType::Utf8, false),
        Field::new("predicate", DataType::Utf8, false),
        Field::new("object_term", DataType::Utf8, false),
        Field::new("object_iri", DataType::Utf8, true),
    ]));
    let source = Source {
        read,
        scope: scope.clone(),
        schema: schema.clone(),
        _lease: lease,
    };
    Ok(sql::Table::snapshot(
        "graph_edges",
        schema,
        Arc::new(source),
    ))
}

struct Pin {
    id: String,
    version: u64,
    historical: Option<usize>,
}

// A full historical lookup walks the version directory once for all missing
// keys. Current reads only consult the primary map. No borrowed row escapes.
fn pin(read: &Read, scope: &SqlGraphScope) -> Result<Vec<Pin>> {
    let state = read.db.state.read().map_err(lock_error)?;
    let semantic = &state.semantic;
    let mut pending = BTreeMap::new();
    let mut pins = Vec::with_capacity(scope.documents.len());
    for id in &scope.documents {
        let current = semantic.semantic_documents.get(id).ok_or(Error::NotFound)?;
        if current.system_from <= read.snapshot {
            let row = semantic_read::visible_document(
                &state,
                read.tenant.as_str(),
                id,
                Some(read.snapshot),
                deadline(read)?,
            )?;
            pins.push(Pin {
                id: id.clone(),
                version: row.version,
                historical: None,
            });
        } else {
            pending.insert(id.as_str(), pins.len());
            pins.push(Pin {
                id: id.clone(),
                version: 0,
                historical: None,
            });
        }
    }
    if !pending.is_empty() {
        for (idx, row) in semantic.semantic_document_versions.iter().enumerate().rev() {
            query_deadline(read.started, read.timeout)?;
            if row.tenant_id == read.tenant.as_str()
                && row.system_from <= read.snapshot
                && row.system_to.is_none_or(|end| read.snapshot < end)
                && !row.deleted
                && let Some(i) = pending.remove(row.id.as_str())
            {
                pins[i].historical = Some(idx);
                pins[i].version = row.version;
                if pending.is_empty() {
                    break;
                }
            }
        }
    }
    if !pending.is_empty() {
        return Err(Error::NotFound);
    }
    Ok(pins)
}

fn deadline(read: &Read) -> Result<Deadline> {
    query_deadline(read.started, read.timeout)?;
    Ok(Deadline::after(
        read.timeout.saturating_sub(read.started.elapsed()),
    ))
}

// The caller has already pinned every requested document. Hints can
// remove work, never grant access to another graph or document.
fn narrow<'a>(
    pattern: &mut crate::GraphPattern<'a>,
    pins: &mut Vec<Pin>,
    filter: &'a sql::Predicate,
) {
    use sql::{Comparison, Condition, Literal};
    let values = match &filter.condition {
        Condition::Compare(Comparison::Equal, value @ Literal::Text(_)) => {
            std::slice::from_ref(value)
        }
        Condition::In(values) if values.iter().all(|v| matches!(v, Literal::Text(_))) => {
            values.as_slice()
        }
        _ => return,
    };
    let includes = |actual: &str| {
        values
            .iter()
            .any(|v| matches!(v, Literal::Text(text) if text == actual))
    };
    match filter.field.as_str() {
        "document_id" => pins.retain(|p| includes(&p.id)),
        // An unbound graph here means the default graph (SQL NULL).
        "graph" if !pattern.graph.is_some_and(includes) => pins.clear(),
        "subject" | "predicate" => {
            let mut next = *pattern;
            let field = if filter.field == "subject" {
                &mut next.subject
            } else {
                &mut next.predicate
            };
            if let Some(fixed) = field {
                if !includes(fixed) {
                    pins.clear();
                }
            } else if let [Literal::Text(value)] = values
                && value.len() <= 2048
            {
                *field = Some(value);
                if export::validate_pattern(next).is_ok() {
                    *pattern = next;
                }
            }
        }
        _ => {}
    }
}

impl sql::Snapshot for Source {
    fn open(&self, columns: &[usize], _: Option<&str>) -> sql::Result<sql::Pages> {
        self.open_scan(columns, &[], None)
    }

    fn open_scan(
        &self,
        columns: &[usize],
        filters: &[sql::Predicate],
        _: Option<usize>,
    ) -> sql::Result<sql::Pages> {
        let read = self.read.clone();
        let lease = read
            .db
            .query_result_memory
            .retain_serialized(&self.scope)
            .map_err(external)?;
        let mut pins = pin(&read, &self.scope).map_err(external)?;
        let mut pattern = self.scope.pattern();
        for filter in filters {
            narrow(&mut pattern, &mut pins, filter);
        }
        if pins.is_empty() {
            self.schema.project(columns)?;
            return Ok(Box::new(std::iter::empty()));
        }
        // Pins already own the document IDs. Copy only the final pattern.
        let added = pattern
            .subject
            .filter(|_| self.scope.subject.is_none())
            .map_or(0, str::len)
            + pattern
                .predicate
                .filter(|_| self.scope.predicate.is_none())
                .map_or(0, str::len);
        let terms = (added > 0)
            .then(|| read.db.query_result_memory.retain_bytes(added))
            .transpose()
            .map_err(external)?;
        let scope = SqlGraphScope {
            documents: Vec::new(),
            graph: pattern.graph.map(str::to_owned),
            subject: pattern.subject.map(str::to_owned),
            predicate: pattern.predicate.map(str::to_owned),
        };
        let schema = Arc::new(self.schema.project(columns)?);
        let columns = columns.to_vec();
        Ok(Box::new(pins.into_iter().map(move |pin| {
            let _hold = (&lease, &terms);
            page(&read, &scope, pin, &schema, &columns).map_err(external)
        })))
    }
}

fn page(
    read: &Arc<Read>,
    scope: &SqlGraphScope,
    pin: Pin,
    schema: &SchemaRef,
    columns: &[usize],
) -> Result<RecordBatch> {
    let until = deadline(read)?;
    let (processed, context, _scratch) = {
        let state = read.db.state.read().map_err(lock_error)?;
        let row = if let Some(index) = pin.historical {
            state
                .semantic
                .semantic_document_versions
                .get(index)
                .ok_or(Error::NotFound)?
        } else {
            // A newer version may have arrived after pinning.
            semantic_read::visible_document(
                &state,
                read.tenant.as_str(),
                &pin.id,
                Some(read.snapshot),
                until,
            )?
        };
        if row.id != pin.id
            || row.tenant_id != read.tenant.as_str()
            || row.version != pin.version
            || row.deleted
            || row.system_from > read.snapshot
            || row.system_to.is_some_and(|end| end <= read.snapshot)
        {
            return Err(Error::NotFound);
        }
        let context = state
            .semantic
            .document_context(
                read.tenant.as_str(),
                &row.context_hash,
                row.context_generation,
            )
            .ok_or_else(|| Error::Conflict("missing graph context".into()))?;
        let bytes = cognivium_semantic::processed_document_cloned_retained_bytes(&row.processed)
            .map_err(query_error)?
            .saturating_add(context_registration_memory::context_record_clone_bytes(
                context,
            )?);
        let charge = read
            .db
            .query_result_memory
            .retain_bytes(bytes.saturating_mul(3).saturating_add(EDGE_BYTES))?;
        (row.processed.clone(), context.clone(), charge)
    };
    let edges = export::edges(&processed, &context, scope.pattern(), EDGE_BYTES, until)?;
    let count = edges.len();
    ScanScope { read: read.clone() }.charge(count)?;
    read.counters
        .graph_documents
        .fetch_add(1, Ordering::Relaxed);
    read.counters
        .graph_edges
        .fetch_add(count, Ordering::Relaxed);
    let constant_bytes = pin.id.len() + scope.graph.as_ref().map_or(0, String::len);
    let _packing = read.db.query_result_memory.retain_bytes(
        (count
            .saturating_mul(constant_bytes)
            .saturating_add(EDGE_BYTES))
        .saturating_mul(2),
    )?;
    let mut arrays = Vec::<ArrayRef>::with_capacity(columns.len());
    for col in columns {
        query_deadline(read.started, read.timeout)?;
        if *col == 1 {
            arrays.push(Arc::new(UInt64Array::from(vec![pin.version; count])));
        } else {
            let values = edges.iter().map(|edge| match col {
                0 => Some(pin.id.as_str()),
                2 => scope.graph.as_deref(),
                3 => Some(edge.subject.as_str()),
                4 => Some(edge.predicate.as_str()),
                5 => Some(edge.object_term.as_str()),
                6 => edge.object_iri.as_deref(),
                _ => unreachable!("column indices validated at schema projection"),
            });
            arrays.push(Arc::new(StringArray::from_iter(values)));
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(count));
    RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
        .map_err(|_| Error::Conflict("invalid SQL graph batch".into()))
}
