//! Buffered BM25 bounds cover the final postings as well as analyzer output.
use cognivium_common::Result;
use cognivium_index_api::{
    AnalyzedToken, Analyzer, AnalyzerOutputShape, DeltaOperation, IndexDelta,
    memory::{
        BTREE_ENTRY_OVERHEAD_V1, IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul,
        contract_required, index_delta_memory_bytes, to_u64,
    },
};

pub(crate) fn planning(analyzer: &dyn Analyzer) -> Result<Option<IndexMemoryEstimate>> {
    match analyzer.output_shape_memory_bound() {
        Ok(plan) => plan.validate().map(Some),
        Err(error) if error == contract_required("analyzer output shape memory") => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn plan(analyzer: &dyn Analyzer, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    let shaped = planning(analyzer)?.is_some();
    let mut retained = MemoryEstimator::new();
    retained.add(2_048 + 256)?;
    let mut input = 0;
    let mut analyzer_peak = 0;
    for delta in deltas {
        input = checked_add(input, index_delta_memory_bytes(delta)?)?;
        if delta.operation != DeltaOperation::Upsert {
            continue;
        }
        let text = delta.text.as_deref().unwrap_or_default();
        let analyzed = analyzer.analyze_memory(text)?.validate()?;
        let shape = output_shape(analyzer, text, analyzed, shaped)?;
        analyzer_peak = analyzer_peak.max(analyzed.peak_bytes);
        // Each input may create one document and one tenant-statistics entry.
        retained.add_btree_entries(2)?;
        retained.add_string_len(delta.tenant.as_str().len())?;
        retained.add_string_len(delta.tenant.as_str().len())?;
        retained.add_string_len(delta.resource_id.as_str().len())?;
        retained.add(32 + 16)?;
        // Original token strings move through the document map to term keys.
        // Their capacities remain covered by the analyzer's output contract.
        retained.add(analyzed.retained_bytes)?;
        let terms = shape.distinct_term_count_upper_bound;
        let key_bytes = checked_add(
            to_u64(delta.tenant.as_str().len())?,
            to_u64(delta.resource_id.as_str().len())?,
        )?;
        // One entry per distinct term/document is conservative when documents
        // share terms. Vec<Posting> starts at four slots and grows geometrically.
        let per_term = checked_add(
            BTREE_ENTRY_OVERHEAD_V1 + 32 + 4 * 48 + 32 + 32 + 32,
            key_bytes,
        )?;
        retained.add_product(terms, per_term)?;
        // Position vectors start at four u32 slots. After growth their capacity
        // is below twice the emitted positions; deduplication keeps capacity.
        retained.add_product(
            checked_add(checked_mul(terms, 4)?, checked_mul(shape.token_count, 2)?)?,
            4,
        )?;
    }
    // Ingest may clone the document map. Finish moves records into the base,
    // then retains encoded artifacts whose Vec capacity can exceed their length.
    let peak = checked_add(
        checked_add(input, checked_mul(retained.bytes(), 4)?)?,
        checked_add(analyzer_peak, 2_048)?,
    )?;
    IndexMemoryEstimate::new(peak, retained.bytes())
}

fn output_shape(
    analyzer: &dyn Analyzer,
    text: &str,
    analyzed: IndexMemoryEstimate,
    shaped: bool,
) -> Result<AnalyzerOutputShape> {
    if shaped {
        match analyzer.analyze_output_shape(text) {
            Ok(shape) => return shape.validate(),
            Err(error) if error == contract_required("analyzer output shape") => {}
            Err(error) => return Err(error),
        }
    }
    // Older analyzers can continue using their original output ownership bound.
    // Every emitted token requires at least its inline size in that output.
    let tokens = analyzed.retained_bytes / to_u64(std::mem::size_of::<AnalyzedToken>())?;
    Ok(AnalyzerOutputShape {
        token_count: tokens,
        distinct_term_count_upper_bound: tokens,
        ..AnalyzerOutputShape::default()
    })
}
