use cognivium_soak_certification::SoakStore;

use crate::cli::ReportArgs;
use crate::error::Result;
use crate::identity::hex;
use crate::paths::RuntimeRoots;
use crate::runtime_config::RuntimeConfig;

pub fn run(args: &ReportArgs) -> Result<()> {
    let roots = RuntimeRoots::existing(&args.roots)?;
    let inspection = SoakStore::inspect(&roots.control)?;
    RuntimeConfig::new(&roots, &inspection.workload)?.validate_plan(&inspection.plan)?;
    let environment = crate::environment::capture(&roots)?;
    let report = SoakStore::publish_final_report(&roots.control, environment)?;
    crate::command::write_json(&serde_json::json!({
        "status":"sealed",
        "report_path":roots.control.join("report/FINAL.json"),
        "report_digest":hex(&report.digest()),
        "run_id":hex(&inspection.plan.run_id),
        "event_count":report.body().integrity.event_count,
        "scope":report.body().verdict.scope,
        "certified":report.body().verdict.certified,
        "blockers":report.body().verdict.blockers,
    }))
}
