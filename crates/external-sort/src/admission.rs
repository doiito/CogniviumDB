use cognivium_common::Result;
use cognivium_page_codec::PageCodecRuntime;
use serde::Serialize;

use crate::{RunCompression, SortPlan, limit};

/// Frozen pre-I/O resource proof for one external-sort codec policy.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ExternalSortAdmissionPlan {
    pub sort: SortPlan,
    pub main_memory_bytes: u64,
    pub codec_session_bytes: u64,
    pub maximum_encoded_candidate_bytes: u64,
    pub maximum_persisted_encoded_block_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct ExternalSortRuntimeAdmission<'a> {
    admission: ExternalSortAdmissionPlan,
    runtime: &'a PageCodecRuntime,
}

impl<'a> ExternalSortRuntimeAdmission<'a> {
    pub fn new(
        admission: ExternalSortAdmissionPlan,
        runtime: &'a PageCodecRuntime,
    ) -> Result<Self> {
        Ok(Self {
            admission: admission.validate(Some(runtime))?,
            runtime,
        })
    }

    pub const fn admission(self) -> ExternalSortAdmissionPlan {
        self.admission
    }

    pub const fn runtime(self) -> &'a PageCodecRuntime {
        self.runtime
    }
}

impl ExternalSortAdmissionPlan {
    pub fn build(plan: SortPlan, runtime: Option<&PageCodecRuntime>) -> Result<Self> {
        let plan = plan.validate()?;
        plan.policy.run_compression.validate(runtime)?;
        let maximum_decoded = usize::try_from(plan.maximum_decoded_block_bytes)
            .map_err(|_| limit("sort codec decoded bound exceeds address space"))?;
        let (candidate, sessions) = match plan.policy.run_compression {
            RunCompression::Raw => (maximum_decoded, 0_usize),
            RunCompression::Adaptive { codec, .. } => {
                let runtime = runtime.expect("adaptive policy validation requires runtime");
                let implementation = runtime.registry().require(codec.page_key())?;
                let candidate = implementation.maximum_encoded_bytes(maximum_decoded)?;
                let sessions = implementation
                    .encoder_session_memory_bound(maximum_decoded)?
                    .checked_add(implementation.decoder_session_memory_bound(maximum_decoded)?)
                    .ok_or_else(|| limit("sort codec session bound overflows"))?;
                (candidate, sessions)
            }
        };
        if (candidate == 0 && plan.shape.records != 0) || candidate > isize::MAX as usize {
            return Err(limit("sort codec candidate bound is invalid"));
        }
        let candidate_u64 = u64::try_from(candidate)
            .map_err(|_| limit("sort codec candidate bound exceeds u64"))?;
        let session_u64 =
            u64::try_from(sessions).map_err(|_| limit("sort codec session bound exceeds u64"))?;
        let extra_candidate = candidate_u64.saturating_sub(plan.maximum_decoded_block_bytes);
        let main_memory_bytes = plan
            .maximum_operation_memory_bytes
            .checked_add(extra_candidate)
            .ok_or_else(|| limit("sort codec main-memory admission overflows"))?;
        Ok(Self {
            sort: plan,
            main_memory_bytes,
            codec_session_bytes: session_u64,
            maximum_encoded_candidate_bytes: candidate_u64,
            maximum_persisted_encoded_block_bytes: plan.maximum_decoded_block_bytes,
        })
    }

    pub fn validate(self, runtime: Option<&PageCodecRuntime>) -> Result<Self> {
        let rebuilt = Self::build(self.sort, runtime)?;
        if rebuilt != self {
            return Err(crate::invalid(
                "external sort admission plan does not reproduce",
            ));
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use cognivium_common::SharedMemoryBudget;
    use cognivium_page_codec::CompressionProbeKey;

    use super::*;
    use crate::{RunCodecKey, SortPolicy, SourceShape};

    fn plan(compression: RunCompression) -> SortPlan {
        SortPlan::build(
            SourceShape {
                records: 2,
                key_bytes: 2,
                value_bytes: 40_000,
                maximum_key_bytes: 1,
                maximum_value_bytes: 20_000,
            },
            SortPolicy {
                run_block_bytes: 16 * 1024,
                run_compression: compression,
                ..SortPolicy::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn raw_needs_no_runtime_or_session_memory() {
        let plan = plan(RunCompression::Raw);
        let admission = ExternalSortAdmissionPlan::build(plan, None).unwrap();
        assert_eq!(
            admission.main_memory_bytes,
            plan.maximum_operation_memory_bytes
        );
        assert_eq!(admission.codec_session_bytes, 0);
        assert_eq!(
            admission.maximum_encoded_candidate_bytes,
            plan.maximum_decoded_block_bytes
        );
        assert_eq!(admission.validate(None).unwrap(), admission);

        let empty = SortPlan::build(
            SourceShape {
                records: 0,
                key_bytes: 0,
                value_bytes: 0,
                maximum_key_bytes: 0,
                maximum_value_bytes: 0,
            },
            SortPolicy::default(),
        )
        .unwrap();
        assert_eq!(
            ExternalSortAdmissionPlan::build(empty, None)
                .unwrap()
                .maximum_encoded_candidate_bytes,
            0
        );
    }

    #[test]
    fn adaptive_binds_registered_candidate_and_session_bounds() {
        let compression = RunCompression::Adaptive {
            codec: RunCodecKey::lz4_fast(),
            probe: CompressionProbeKey::sampled_correlation(),
            minimum_savings_bps: 1_250,
        };
        let plan = plan(compression);
        assert!(ExternalSortAdmissionPlan::build(plan, None).is_err());
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
        let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
        assert!(admission.codec_session_bytes > 0);
        assert!(
            admission.maximum_encoded_candidate_bytes
                >= admission.maximum_persisted_encoded_block_bytes
        );
        assert!(admission.main_memory_bytes >= plan.maximum_operation_memory_bytes);
        assert_eq!(admission.validate(Some(&runtime)).unwrap(), admission);
    }
}
