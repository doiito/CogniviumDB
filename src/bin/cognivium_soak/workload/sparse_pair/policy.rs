//! Frozen acceptance policy, distinct from a source or native-run deadline.
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(super) struct AcceptancePolicy {
    pub version: u16,
    pub build_wall_limit_nanos: u64,
}

pub(super) const ACCEPTANCE_POLICY: AcceptancePolicy = AcceptancePolicy {
    version: 2,
    build_wall_limit_nanos: 60_000_000_000,
};

pub(super) fn build_wall_passed(elapsed: Option<u64>) -> bool {
    elapsed
        .is_some_and(|elapsed| elapsed > 0 && elapsed <= ACCEPTANCE_POLICY.build_wall_limit_nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cross_language_wall_policy_and_boundaries_match_golden() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/sparse-pair-wall-policy.json"
        )))
        .unwrap();
        assert_eq!(
            serde_json::to_value(ACCEPTANCE_POLICY).unwrap(),
            fixture["policy"]
        );
        for case in fixture["cases"].as_array().unwrap() {
            let accepted = serde_json::from_value::<Option<u64>>(case["value"].clone())
                .is_ok_and(build_wall_passed);
            assert_eq!(accepted, case["accepted"].as_bool().unwrap(), "{case}");
        }
    }
}
