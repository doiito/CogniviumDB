//! Two finite relations from the same strict retrieval response.
//! Edges must be present on the fact and backed by returned evidence.
use super::*;
use arrow_array::{ArrayRef, BooleanArray, Float64Array, StringArray, UInt64Array};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SqlRetrievalInfo {
    pub hits: usize,
    pub evidence: usize,
    pub links: usize,
    pub hits_without_evidence: usize,
    pub truncated: bool,
    pub degraded: bool,
}

const MAX_ROWS: usize = 10_000;
const MAX_TEXT: usize = 8 << 20;

pub(super) struct Source {
    read: Arc<Read>,
    request: RetrievalRequest,
    schemas: [SchemaRef; 2],
    info: std::sync::OnceLock<SqlRetrievalInfo>,
}

pub(super) fn prepare(read: Arc<Read>, request: &RetrievalRequest) -> Result<Arc<Source>> {
    if read.guard.is_some() {
        return Err(Error::Forbidden);
    }
    if request.mode != RetrievalMode::Strict
        || request.max_candidates > MAX_ROWS
        || request.snapshot_seq.is_some_and(|s| s != read.snapshot)
        || request.valid_time.is_some_and(|t| t != read.valid_time)
    {
        return Err(Error::InvalidInput(
            "SQL retrieval requires strict mode, matching times and up to 10000 candidates".into(),
        ));
    }
    crate::retrieval::validate_request(
        read.tenant.as_str(),
        request,
        read.db.config.max_text_bytes,
        read.db.config.max_embedding_dimensions,
    )?;
    let mut request = request.clone();
    request.snapshot_seq = Some(read.snapshot);
    request.valid_time = Some(read.valid_time);
    let schemas = batches(&[], &[])?.map(|b| b.schema());
    Ok(Arc::new(Source {
        read,
        request,
        schemas,
        info: Default::default(),
    }))
}

impl sql::RetrievalSource for Source {
    fn schemas(&self) -> [SchemaRef; 2] {
        self.schemas.clone()
    }

    fn retrieve(&self) -> sql::Result<[RecordBatch; 2]> {
        self.execute(None).map_err(external)
    }

    fn ranked_hits(&self) -> Option<&dyn sql::RankedHits> {
        Some(self)
    }
}

impl sql::RankedHits for Source {
    fn retrieve_hit_prefix(&self, end: usize) -> sql::Result<RecordBatch> {
        let [hits, _] = self.execute(Some(end)).map_err(external)?;
        Ok(hits)
    }
}

impl Source {
    pub(super) fn info(&self) -> Option<SqlRetrievalInfo> {
        self.info.get().cloned()
    }

    fn execute(&self, prefix: Option<usize>) -> Result<[RecordBatch; 2]> {
        let read = &self.read;
        let mut request = self.request.clone();
        let remaining = read
            .timeout
            .saturating_sub(read.started.elapsed())
            .as_millis() as u64;
        if remaining == 0 {
            return Err(Error::DeadlineExceeded);
        }
        request.deadline_ms = request.deadline_ms.min(remaining);
        let tenant = read.tenant.as_str();
        let bundle = read.db.retrieve(tenant, &request)?;
        if bundle.snapshot_seq != read.snapshot
            || bundle.valid_time != read.valid_time
            || bundle.facts.iter().any(|f| f.claim.tenant_id != tenant)
            || bundle.evidence.iter().any(|e| e.tenant_id != tenant)
        {
            return Err(Error::Conflict("SQL retrieval scope changed".into()));
        }
        let (batches, info) = convert(&bundle, prefix)?;
        query_deadline(read.started, read.timeout)?;
        self.info
            .set(info)
            .map_err(|_| Error::Conflict("duplicate SQL retrieval".into()))?;
        Ok(batches)
    }
}

fn convert(
    bundle: &EvidenceBundle,
    prefix: Option<usize>,
) -> Result<([RecordBatch; 2], SqlRetrievalInfo)> {
    let facts = &bundle.facts;
    let evidence: BTreeMap<_, _> = bundle.evidence.iter().map(|e| (e.id.as_str(), e)).collect();
    // The full retrieval receipt and access checks also apply to prefix pages.
    // Only the Arrow materialization and temporary edge list are pruned.
    let mut links = Vec::new();
    let mut link_count = 0;
    let mut remaining = MAX_TEXT;
    for fact in facts {
        let claim = &fact.claim;
        for value in [&claim.id, &claim.subject, &claim.predicate] {
            remaining = remaining
                .checked_sub(value.len())
                .ok_or_else(query_budget_exceeded)?;
        }
        for id in &claim.evidence_ids {
            let Some(&source) = evidence.get(id.as_str()) else {
                continue;
            };
            if link_count >= MAX_ROWS {
                return Err(query_budget_exceeded());
            }
            for value in [
                &claim.id,
                &source.id,
                &source.artifact_uri,
                &source.locator,
                &source.content_hash,
            ] {
                remaining = remaining
                    .checked_sub(value.len())
                    .ok_or_else(query_budget_exceeded)?;
            }
            link_count += 1;
            if prefix.is_none() {
                links.push((claim.id.as_str(), source));
            }
        }
    }
    let info = SqlRetrievalInfo {
        hits: facts.len(),
        evidence: evidence.len(),
        links: link_count,
        hits_without_evidence: bundle.missing_evidence.len(),
        truncated: bundle.truncated,
        degraded: !bundle.degradation.is_empty(),
    };
    let hits = &facts[..prefix.unwrap_or(facts.len()).min(facts.len())];
    Ok((batches(hits, &links)?, info))
}

fn batches(
    facts: &[crate::model::RankedFact],
    links: &[(&str, &crate::model::Evidence)],
) -> Result<[RecordBatch; 2]> {
    let channel = |name: &str| -> ArrayRef {
        Arc::new(BooleanArray::from_iter(
            facts
                .iter()
                .map(|f| Some(f.channels.iter().any(|c| c == name))),
        ))
    };
    let hits = table(vec![
        (
            "hit_rank",
            Arc::new(UInt64Array::from_iter_values(1..=facts.len() as u64)),
        ),
        (
            "id",
            Arc::new(StringArray::from_iter_values(
                facts.iter().map(|f| &f.claim.id),
            )),
        ),
        (
            "subject",
            Arc::new(StringArray::from_iter_values(
                facts.iter().map(|f| &f.claim.subject),
            )),
        ),
        (
            "predicate",
            Arc::new(StringArray::from_iter_values(
                facts.iter().map(|f| &f.claim.predicate),
            )),
        ),
        (
            "confidence",
            Arc::new(Float64Array::from_iter_values(
                facts.iter().map(|f| f64::from(f.claim.confidence)),
            )),
        ),
        (
            "score",
            Arc::new(Float64Array::from_iter_values(
                facts.iter().map(|f| f64::from(f.score)),
            )),
        ),
        ("fulltext", channel("fulltext")),
        ("vector_exact", channel("vector_exact")),
        ("learned_sparse", channel("learned_sparse")),
        ("graph_proximity", channel("graph_proximity")),
        ("entity_exact", channel("entity_exact")),
    ])?;
    let edges = table(vec![
        (
            "claim_id",
            Arc::new(StringArray::from_iter_values(links.iter().map(|l| l.0))),
        ),
        (
            "evidence_id",
            Arc::new(StringArray::from_iter_values(links.iter().map(|l| &l.1.id))),
        ),
        (
            "artifact_uri",
            Arc::new(StringArray::from_iter_values(
                links.iter().map(|l| &l.1.artifact_uri),
            )),
        ),
        (
            "content_hash",
            Arc::new(StringArray::from_iter_values(
                links.iter().map(|l| &l.1.content_hash),
            )),
        ),
        (
            "locator",
            Arc::new(StringArray::from_iter_values(
                links.iter().map(|l| &l.1.locator),
            )),
        ),
        (
            "trust",
            Arc::new(Float64Array::from_iter_values(
                links.iter().map(|l| f64::from(l.1.trust)),
            )),
        ),
    ])?;
    Ok([hits, edges])
}

fn table(fields: Vec<(&str, ArrayRef)>) -> Result<RecordBatch> {
    RecordBatch::try_from_iter(fields).map_err(|_| Error::Corruption {
        offset: 0,
        reason: "inconsistent SQL retrieval columns".into(),
    })
}
