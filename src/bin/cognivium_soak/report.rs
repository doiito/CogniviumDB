use cognivium_soak_certification::SoakStore;

use crate::cli::ReportArgs;
use crate::error::Result;
use crate::identity::hex;
use crate::paths::RuntimeRoots;
use crate::runtime_config::{RuntimeConfig, validate_expected_formats};

pub fn run(args: &ReportArgs) -> Result<()> {
    let roots = RuntimeRoots::existing(&args.roots)?;
    let sparse = args.roots.learned_sparse.load(&Default::default())?;
    let environment = crate::environment::capture(&roots)?;
    let report =
        SoakStore::publish_final_report_checked(&roots.control, environment, |plan, workload| {
            validate_expected_formats(plan)?;
            RuntimeConfig::new(&roots, workload, sparse)
                .and_then(|runtime| runtime.validate_plan(plan))
                .map_err(cognivium_common::StableError::from)
        })?;
    crate::command::write_json(&serde_json::json!({
        "status":"sealed",
        "report_path":roots.control.join("report/FINAL.json"),
        "report_digest":hex(&report.digest()),
        "run_id":report.body().run.run_id,
        "event_count":report.body().integrity.event_count,
        "scope":report.body().verdict.scope,
        "certified":report.body().verdict.certified,
        "blockers":report.body().verdict.blockers,
    }))
}
