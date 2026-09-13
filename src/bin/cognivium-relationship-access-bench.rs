use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use clap::Parser;
use cognivium_query::PhysicalOperator;
use cogniviumdb::model::{
    EvidenceInput, ObservationInput, QueryRequest, ResourcePayload, ResourceWriteRequest,
    TypedValue,
};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

const TENANT: &str = "relationship-benchmark";

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 10_000)]
    records: usize,
    #[arg(long, default_value_t = 100)]
    query_iterations: usize,
}

#[derive(Debug, Serialize)]
struct RelationshipMeasurement {
    p50_micros: u128,
    p95_micros: u128,
    p99_micros: u128,
    physical_operators: Vec<String>,
    actual_access_operator: String,
    candidate_rows: Option<usize>,
    candidate_rows_by_path: Vec<usize>,
    authoritative_rows_scanned: usize,
    join_build_rows: usize,
    join_probe_rows: usize,
}

#[derive(Debug, Serialize)]
struct Report {
    records_per_domain: usize,
    resource_write_seconds: f64,
    claim_write_seconds: f64,
    total_writes_per_second: f64,
    query_iterations: usize,
    subject_indexed: RelationshipMeasurement,
    subject_authority: RelationshipMeasurement,
    object_indexed: RelationshipMeasurement,
    object_authority: RelationshipMeasurement,
    database_bytes: u64,
    commit_seq: u64,
}

#[derive(Debug, Clone, Copy)]
enum ExpectedPlan {
    Indexed(PhysicalOperator),
    Authority(PhysicalOperator),
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.records < 2 || args.query_iterations == 0 {
        return Err("records must be at least 2 and query_iterations must be positive".into());
    }
    let db = Database::open(DatabaseConfig::new(&args.data_dir))?;

    let resource_started = Instant::now();
    for number in 0..args.records {
        let identity = resource_identity(number);
        db.upsert_resource(
            TENANT,
            &format!("resource-{number}"),
            &ResourceWriteRequest {
                id: Some(identity.clone()),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:relationship-benchmark:{number}"),
                    types: vec!["benchmark".into()],
                    scope: "performance".into(),
                },
                attributes: BTreeMap::from([(
                    "selectivity".into(),
                    serde_json::json!(if number == 0 { "rare" } else { "common" }),
                )]),
                expected_version: None,
            },
        )?;
    }
    let resource_write_seconds = resource_started.elapsed().as_secs_f64();

    let claim_started = Instant::now();
    for number in 0..args.records {
        let identity = resource_identity(number);
        db.ingest(
            TENANT,
            &format!("claim-{number}"),
            ObservationInput {
                subject: identity.clone(),
                predicate: "references".into(),
                object: TypedValue::Resource(identity),
                valid_from: 0,
                valid_to: None,
                confidence: 0.99,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: format!("urn:relationship-benchmark:evidence:{number}"),
                    content_hash: format!("sha256:{number:064x}"),
                    locator: "record:0".into(),
                    trust: 0.99,
                },
                text: format!("relationship benchmark event {number}"),
                embedding: Vec::new(),
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )?;
    }
    let claim_write_seconds = claim_started.elapsed().as_secs_f64();
    let metrics = db.metrics()?;
    let expected_commit = u64::try_from(args.records)?.saturating_mul(2);
    if metrics.commit_seq != expected_commit {
        return Err(format!(
            "expected commit sequence {expected_commit}, got {}",
            metrics.commit_seq
        )
        .into());
    }

    let target = resource_identity(0);
    let subject_indexed_query = format!(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = '{target}' RETURN c.id, r.id LIMIT 10"
    );
    let object_indexed_query = format!(
        "MATCH (c:Claim)-[:OBJECT]->(r:Resource) WHERE r.id = '{target}' RETURN c.id, r.id LIMIT 10"
    );
    let authority_snapshot = metrics.commit_seq.saturating_sub(1);
    let subject_authority_query = format!(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) AS OF SYSTEM TIME {authority_snapshot} WHERE c.subject = '{target}' RETURN c.id, r.id LIMIT 10"
    );
    let object_authority_query = format!(
        "MATCH (c:Claim)-[:OBJECT]->(r:Resource) AS OF SYSTEM TIME {authority_snapshot} WHERE r.id = '{target}' RETURN c.id, r.id LIMIT 10"
    );

    let subject_oracle = run_query(&db, args.records, &subject_authority_query)?;
    let object_oracle = run_query(&db, args.records, &object_authority_query)?;
    if subject_oracle.rows.len() != 1 || object_oracle.rows.len() != 1 {
        return Err("authority relationship oracle did not return exactly one row".into());
    }

    let subject_indexed = measure(
        &db,
        args.records,
        args.query_iterations,
        &subject_indexed_query,
        &subject_oracle.rows,
        ExpectedPlan::Indexed(PhysicalOperator::ClaimThenIdentityLookup),
    )?;
    let subject_authority = measure(
        &db,
        args.records,
        args.query_iterations,
        &subject_authority_query,
        &subject_oracle.rows,
        ExpectedPlan::Authority(PhysicalOperator::ClaimThenIdentityLookup),
    )?;
    let object_indexed = measure(
        &db,
        args.records,
        args.query_iterations,
        &object_indexed_query,
        &object_oracle.rows,
        ExpectedPlan::Indexed(PhysicalOperator::ResourceThenClaimAdjacency),
    )?;
    let object_authority = measure(
        &db,
        args.records,
        args.query_iterations,
        &object_authority_query,
        &object_oracle.rows,
        ExpectedPlan::Authority(PhysicalOperator::ResourceThenClaimAdjacency),
    )?;

    let total_seconds = resource_write_seconds + claim_write_seconds;
    let report = Report {
        records_per_domain: args.records,
        resource_write_seconds,
        claim_write_seconds,
        total_writes_per_second: args.records.saturating_mul(2) as f64 / total_seconds,
        query_iterations: args.query_iterations,
        subject_indexed,
        subject_authority,
        object_indexed,
        object_authority,
        database_bytes: directory_bytes(&args.data_dir)?,
        commit_seq: metrics.commit_seq,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn measure(
    db: &Database,
    records: usize,
    iterations: usize,
    cypher: &str,
    expected_rows: &[serde_json::Value],
    expected_plan: ExpectedPlan,
) -> Result<RelationshipMeasurement, Box<dyn std::error::Error>> {
    let mut latencies = Vec::with_capacity(iterations);
    let mut first = None;
    for _ in 0..iterations {
        let started = Instant::now();
        let result = run_query(db, records, cypher)?;
        latencies.push(started.elapsed().as_micros());
        if result.rows != expected_rows || result.plan.degraded {
            return Err("relationship benchmark correctness check failed".into());
        }
        validate_plan(&result.plan, expected_plan)?;
        first.get_or_insert(result.plan);
    }
    latencies.sort_unstable();
    let plan = first.ok_or("relationship benchmark did not execute")?;
    Ok(RelationshipMeasurement {
        p50_micros: percentile(&latencies, 50),
        p95_micros: percentile(&latencies, 95),
        p99_micros: percentile(&latencies, 99),
        physical_operators: plan
            .physical_operators
            .iter()
            .map(|operator| format!("{operator:?}"))
            .collect(),
        actual_access_operator: plan
            .actual_access_operator
            .map(|operator| format!("{operator:?}"))
            .ok_or("relationship benchmark did not report an actual operator")?,
        candidate_rows: plan.candidate_rows,
        candidate_rows_by_path: plan.candidate_rows_by_path,
        authoritative_rows_scanned: plan.scanned_rows.unwrap_or_default(),
        join_build_rows: plan.join_build_rows.unwrap_or_default(),
        join_probe_rows: plan.join_probe_rows.unwrap_or_default(),
    })
}

fn validate_plan(
    plan: &cogniviumdb::model::QueryPlanTrace,
    expected: ExpectedPlan,
) -> Result<(), Box<dyn std::error::Error>> {
    let (strategy, indexed) = match expected {
        ExpectedPlan::Indexed(strategy) => (strategy, true),
        ExpectedPlan::Authority(strategy) => (strategy, false),
    };
    if plan.physical_operators.first() != Some(&strategy) {
        return Err(format!(
            "unexpected relationship strategy: {:?}",
            plan.physical_operators
        )
        .into());
    }
    let has_endpoint = plan
        .physical_operators
        .contains(&PhysicalOperator::RelationshipEndpointLookup);
    if indexed {
        if !has_endpoint
            || !plan
                .physical_operators
                .contains(&PhysicalOperator::ExactIndexLookup)
            || plan.actual_access_operator != Some(PhysicalOperator::RelationshipEndpointLookup)
            || plan.candidate_rows_by_path != [1, 1]
            || plan.candidate_rows != Some(1)
        {
            return Err(format!("indexed relationship plan invariant failed: {plan:?}").into());
        }
    } else if has_endpoint
        || plan.actual_access_operator != Some(strategy)
        || plan.candidate_rows.is_some()
        || !plan.candidate_rows_by_path.is_empty()
    {
        return Err(format!("authority relationship plan invariant failed: {plan:?}").into());
    }
    Ok(())
}

fn run_query(
    db: &Database,
    records: usize,
    cypher: &str,
) -> Result<cogniviumdb::model::QueryResponse, Box<dyn std::error::Error>> {
    Ok(db.query(
        TENANT,
        &QueryRequest {
            cypher: cypher.into(),
            parameters: BTreeMap::new(),
            valid_time: Some(1),
            max_rows: 10,
            max_scan_rows: records.saturating_mul(4).clamp(1, 10_000_000),
            max_join_build_rows: records.saturating_mul(2).clamp(1, 1_000_000),
            max_path_frontier: 100,
            max_expanded_edges: 100,
            max_sort_rows: 100,
            deadline_ms: 30_000,
            consistency: "strict".into(),
        },
    )?)
}

fn resource_identity(number: usize) -> String {
    format!("relationship-resource-{number:012}")
}

fn percentile(values: &[u128], percentile: usize) -> u128 {
    values[values.len() * percentile / 100]
}

fn directory_bytes(path: &Path) -> std::io::Result<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            total += directory_bytes(&entry.path())?;
        } else {
            total += metadata.len();
        }
    }
    Ok(total)
}
