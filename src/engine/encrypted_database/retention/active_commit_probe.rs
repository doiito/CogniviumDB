//! Test adapters reuse original native producers without changing their gates.
use super::super::*;

impl EncryptedDatabase {
    pub(in crate::engine) fn retention_visibility_scope_for_test<T>(
        &self,
        phase: u8,
        operation: impl FnOnce() -> T,
    ) -> Result<T> {
        self.runtime
            .test_retention_switch_visibility(phase, operation)
    }

    pub(in crate::engine) fn active_retention_runtime_for_test(
        &self,
    ) -> Arc<crate::engine::retention_runtime::ActiveRetentionRuntime> {
        self.runtime.active_retention_owner_for_test().unwrap()
    }

    pub(in crate::engine) fn active_retention_generation_for_test(&self) -> Option<u64> {
        self.runtime
            .retention_status_for_test()
            .unwrap()
            .unwrap()
            .generation
    }

    #[cfg(feature = "fault-injection")]
    pub(in crate::engine) fn active_retention_physical_probe_for_test(
        &self,
    ) -> (
        Arc<crate::engine::retention_runtime::ActiveRetentionRuntime>,
        cognivium_wal::FaultController,
    ) {
        (
            self.runtime.active_retention_owner_for_test().unwrap(),
            self.runtime.test_retention_wal_faults().unwrap(),
        )
    }

    pub(in crate::engine) fn active_resource_policy_for_test(&self) -> ManagedWriteResponse {
        resource_write_api_tests::publish_policy_record_for_kinds(
            self,
            &["resource", "artifact", "chunk"],
        )
    }
    pub(in crate::engine) fn active_resource_writer_for_test(
        &self,
    ) -> (
        Arc<QueryIdentityAuthority>,
        EncryptedResourceWriteCapability,
    ) {
        let authority = QueryIdentityAuthority::trusted_host();
        let writer = resource_write_api_tests::capability(self, &authority);
        (authority, writer)
    }
    pub(in crate::engine) fn active_retention_due_for_test(
        &self,
        tenant: &str,
        until: i64,
    ) -> Result<Vec<String>> {
        self.runtime.active_retention_due_for_test(tenant, until)
    }
    pub(in crate::engine) fn active_retention_accounts_for_test(
        &self,
    ) -> (
        cognivium_common::SharedMemoryBudget,
        cognivium_common::SharedMemoryBudget,
    ) {
        (
            self.runtime.test_retention_transaction_memory().unwrap(),
            self.runtime.active_retention_memory_for_test().unwrap(),
        )
    }
    pub(in crate::engine) fn replace_active_transaction_for_test(
        &self,
        memory: cognivium_common::SharedMemoryBudget,
    ) -> cognivium_common::SharedMemoryBudget {
        self.runtime
            .test_replace_retention_transaction_memory(memory)
            .unwrap()
    }
    pub(in crate::engine) fn active_retention_durable_scope_for_test(
        &self,
        hook: Arc<dyn Fn(Deadline) + Send + Sync>,
    ) -> impl Drop + use<> {
        self.runtime.test_retention_durable_scope(hook)
    }
    pub(in crate::engine) fn active_retention_window_for_test(&self) -> (bool, bool) {
        self.runtime.active_retention_window_for_test()
    }
    pub(in crate::engine) fn fence_active_retention_for_test(&self) -> Result<()> {
        self.runtime.fence_active_retention_for_test()
    }
    pub(in crate::engine) fn active_business_case_for_test(
        &self,
        index: usize,
    ) -> impl Fn(&Self, &str) -> Result<(u64, bool)> + use<> {
        use business_rotation_tests::cases::{Case, Kind};
        assert_eq!(Kind::ALL.len(), 10);
        let case = Case::setup_database(self, Kind::ALL[index]);
        move |db, key| case.execute(db, key)
    }
    pub(in crate::engine) fn active_semantic_case_for_test(
        &self,
        index: usize,
    ) -> impl Fn(&Self, &str) -> Result<(u64, bool)> + use<> {
        use semantic_rotation_tests::cases::{Case, Kind};
        assert_eq!(Kind::ALL.len(), 12);
        let case = Case::setup_database(self, Kind::ALL[index]);
        move |db, key| case.execute(db, key)
    }
    pub(in crate::engine) fn active_governance_case_for_test(
        &self,
        index: usize,
    ) -> impl Fn(&Self, &str) -> Result<(u64, bool)> + use<> {
        use governance_rotation_tests::cases::{Case, Kind};
        assert_eq!(Kind::ALL.len(), 11);
        let created = self
            .ingest(
                "tenant-a",
                "actual-governance-seed",
                crate::engine::tests::input(),
            )
            .unwrap();
        let case = Case::setup_database(
            self,
            &created.claim_ids[0],
            created.commit_seq,
            Kind::ALL[index],
        );
        move |db, key| case.execute(db, key)
    }
}
