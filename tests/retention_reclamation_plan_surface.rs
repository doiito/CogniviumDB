use cogniviumdb::{
    Database, Deadline, RetentionManageScope, RetentionReclamationPlanPage,
    RetentionReclamationPlanRequest,
};

#[test]
fn public_reclamation_plan_is_provider_neutral_and_owned() {
    type Plan = fn(
        &Database,
        &str,
        &RetentionReclamationPlanRequest,
        &RetentionManageScope,
        Deadline,
    ) -> cogniviumdb::error::Result<RetentionReclamationPlanPage>;
    let _: Plan = Database::plan_retention_reclamation;
}
