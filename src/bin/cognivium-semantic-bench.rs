use std::time::{Duration, Instant};

use clap::Parser;
use cognivium_common::{Deadline, Digest};
use cognivium_semantic::{
    SemanticLimits, compile_context, compile_ontology, compile_projection, execute_projection,
    export_compacted_json_ld, export_nquads, infer_document, process_document,
};
use serde::Serialize;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value_t = 10_000)]
    iterations: usize,
}

#[derive(Debug, Serialize)]
struct Percentiles {
    p50_nanos: u128,
    p95_nanos: u128,
    p99_nanos: u128,
}

#[derive(Debug, Serialize)]
struct Report {
    iterations: usize,
    document_bytes: usize,
    canonicalization: Percentiles,
    ontology_inference: Percentiles,
    typed_projection: Percentiles,
    compacted_json_ld_export: Percentiles,
    n_quads_export: Percentiles,
    derived_statements: usize,
    projected_rows: usize,
    compacted_json_ld_bytes: usize,
    compacted_json_ld_digest: String,
    n_quads_bytes: usize,
    n_quads_digest: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.iterations < 100 {
        return Err("iterations must be at least 100".into());
    }
    let limits = SemanticLimits::default();
    let context_document = serde_json::json!({"@context": {
        "@vocab": "urn:type:",
        "name": "urn:name",
        "worksFor": {"@id": "urn:worksFor", "@type": "@id"},
        "tags": "urn:tag"
    }});
    let context = compile_context(&context_document, limits)?;
    let ontology = compile_ontology(
        &serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
            {"kind": "subclass", "subject": "urn:type:Person", "object": "urn:type:Agent"},
            {"kind": "subproperty", "subject": "urn:worksFor", "object": "urn:memberOf"},
            {"kind": "domain", "subject": "urn:memberOf", "object": "urn:type:Person"},
            {"kind": "range", "subject": "urn:memberOf", "object": "urn:type:Organization"}
        ]}),
        limits,
        deadline(),
    )?;
    let projection = compile_projection(
        &serde_json::json!({"rules": [{
            "rule_id": "person-v1",
            "target_type": "urn:type:Person",
            "target_kind": "entity",
            "fields": [
                {"source": "@id", "target": "id", "datatype": "iri", "cardinality": "one", "required": true},
                {"source": "urn:name", "target": "name", "datatype": "string", "cardinality": "one", "required": true},
                {"source": "urn:tag", "target": "tags", "datatype": "string", "cardinality": "many", "required": false}
            ]
        }]}),
        limits,
    )?;
    let tags: Vec<_> = (0..64).map(|index| format!("tag-{index}")).collect();
    let document = serde_json::json!({
        "@id": "urn:employee:1",
        "@type": "Employee",
        "name": "Ada",
        "worksFor": "urn:organization:1",
        "tags": tags
    });
    let document_bytes = serde_json::to_vec(&document)?.len();
    let mut canonicalization = Vec::with_capacity(args.iterations);
    let mut inference = Vec::with_capacity(args.iterations);
    let mut projections = Vec::with_capacity(args.iterations);
    let mut compacted_exports = Vec::with_capacity(args.iterations);
    let mut n_quads_exports = Vec::with_capacity(args.iterations);
    let mut derived_statements = 0;
    let mut projected_rows = 0;
    let mut compacted_proof = None;
    let mut n_quads_proof = None;
    for _ in 0..args.iterations {
        let started = Instant::now();
        let processed = process_document(&document, &context, limits, deadline())?;
        canonicalization.push(started.elapsed().as_nanos());

        let started = Instant::now();
        let derived = infer_document(&processed, &ontology, limits, deadline())?;
        inference.push(started.elapsed().as_nanos());
        derived_statements = derived.len();

        let started = Instant::now();
        let rows =
            execute_projection(&processed, Some(&ontology), &projection, limits, deadline())?;
        projections.push(started.elapsed().as_nanos());
        projected_rows = rows.len();

        let started = Instant::now();
        let compacted = export_compacted_json_ld(
            &processed,
            &context,
            &context_document,
            limits,
            4 * 1024 * 1024,
            deadline(),
        )?;
        verify_stable_output(&mut compacted_proof, &compacted)?;
        compacted_exports.push(started.elapsed().as_nanos());

        let started = Instant::now();
        let n_quads = export_nquads(&processed, &context, limits, 4 * 1024 * 1024, deadline())?;
        verify_stable_output(&mut n_quads_proof, &n_quads)?;
        n_quads_exports.push(started.elapsed().as_nanos());
    }
    if derived_statements < 4 || projected_rows != 1 {
        return Err("semantic benchmark correctness invariant failed".into());
    }
    let compacted_proof = compacted_proof.ok_or("missing compacted export proof")?;
    let n_quads_proof = n_quads_proof.ok_or("missing N-Quads export proof")?;
    let report = Report {
        iterations: args.iterations,
        document_bytes,
        canonicalization: percentiles(canonicalization),
        ontology_inference: percentiles(inference),
        typed_projection: percentiles(projections),
        compacted_json_ld_export: percentiles(compacted_exports),
        n_quads_export: percentiles(n_quads_exports),
        derived_statements,
        projected_rows,
        compacted_json_ld_bytes: compacted_proof.0,
        compacted_json_ld_digest: compacted_proof.1.value,
        n_quads_bytes: n_quads_proof.0,
        n_quads_digest: n_quads_proof.1.value,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn verify_stable_output(proof: &mut Option<(usize, Digest)>, output: &str) -> Result<(), String> {
    let current = (output.len(), Digest::blake3(output.as_bytes()));
    if let Some(expected) = proof {
        if *expected != current {
            return Err("semantic benchmark export was not deterministic".into());
        }
    } else {
        *proof = Some(current);
    }
    Ok(())
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(1))
}

fn percentiles(mut values: Vec<u128>) -> Percentiles {
    values.sort_unstable();
    let len = values.len();
    Percentiles {
        p50_nanos: values[len / 2],
        p95_nanos: values[len * 95 / 100],
        p99_nanos: values[len * 99 / 100],
    }
}
