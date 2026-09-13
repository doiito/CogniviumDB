use std::io::Read;
use std::sync::{Arc, Mutex, MutexGuard};

use cognivium_common::Result;
use cognivium_page_codec::PageCodecRuntime;

use crate::run_block::EncodedRunPayload;
use crate::telemetry::ExternalSortIoTelemetry;
use crate::{
    DecodedRunFrame, EncodedRunFrame, ExternalSortAdmissionPlan, ExternalSortCodecStats,
    RunBlockDecoder, RunBlockEncoder, SortPlan, StableError, limit,
};

#[derive(Debug)]
struct EncoderState {
    codec: RunBlockEncoder,
    published: ExternalSortCodecStats,
}

#[derive(Debug)]
struct DecoderState {
    codec: RunBlockDecoder,
    published: ExternalSortCodecStats,
}

#[derive(Debug, Clone)]
pub(crate) struct RunCodecCapability {
    plan: SortPlan,
    encoder: Option<Arc<Mutex<EncoderState>>>,
    decoder: Option<Arc<Mutex<DecoderState>>>,
    telemetry: ExternalSortIoTelemetry,
}

impl RunCodecCapability {
    #[cfg(test)]
    pub(crate) fn new(
        admission: ExternalSortAdmissionPlan,
        runtime: Option<&PageCodecRuntime>,
    ) -> Result<Self> {
        Self::new_metered(admission, runtime, ExternalSortIoTelemetry::new())
    }

    pub(crate) fn new_metered(
        admission: ExternalSortAdmissionPlan,
        runtime: Option<&PageCodecRuntime>,
        telemetry: ExternalSortIoTelemetry,
    ) -> Result<Self> {
        let admission = admission.validate(runtime)?;
        let plan = admission.sort;
        if plan.shape.records == 0 {
            return Ok(Self {
                plan,
                encoder: None,
                decoder: None,
                telemetry,
            });
        }
        let maximum = usize::try_from(plan.maximum_decoded_block_bytes)
            .map_err(|_| limit("run codec capability limit exceeds address space"))?;
        let runtime = runtime.cloned();
        // Construction prepares and retains both sessions. This method is
        // called before scratch acquisition or namespace creation.
        let encoder = RunBlockEncoder::new(plan.policy.run_compression, maximum, runtime.clone())?;
        let decoder = RunBlockDecoder::new(
            plan.policy.run_compression,
            maximum,
            maximum,
            1 << 20,
            runtime,
        )?;
        Ok(Self {
            plan,
            encoder: Some(Arc::new(Mutex::new(EncoderState {
                codec: encoder,
                published: ExternalSortCodecStats::default(),
            }))),
            decoder: Some(Arc::new(Mutex::new(DecoderState {
                codec: decoder,
                published: ExternalSortCodecStats::default(),
            }))),
            telemetry,
        })
    }

    #[cfg(test)]
    pub(crate) fn raw(plan: SortPlan) -> Result<Self> {
        Self::raw_metered(plan, ExternalSortIoTelemetry::new())
    }

    pub(crate) fn raw_metered(plan: SortPlan, telemetry: ExternalSortIoTelemetry) -> Result<Self> {
        let admission = ExternalSortAdmissionPlan::build(plan, None)?;
        Self::new_metered(admission, None, telemetry)
    }

    pub(crate) fn belongs_to(&self, plan: SortPlan) -> bool {
        self.plan == plan
    }

    pub(crate) fn encode(
        &self,
        decoded: &[u8],
        record_count: u32,
        first_key: &[u8],
        last_key: &[u8],
        dedicated: bool,
    ) -> Result<EncodedRunFrame> {
        let mut state = self.encoder()?;
        let result = state
            .codec
            .encode(decoded, record_count, first_key, last_key, dedicated);
        let current = state.codec.stats();
        let delta = current.saturating_difference(state.published);
        state.published = current;
        drop(state);
        self.telemetry.merge_codec(delta);
        result
    }

    pub(crate) fn read(
        &self,
        reader: &mut impl Read,
        remaining_body_bytes: u64,
        digest: Option<&mut blake3::Hasher>,
    ) -> Result<DecodedRunFrame> {
        let maximum = usize::try_from(self.plan.maximum_decoded_block_bytes)
            .map_err(|_| limit("run codec capability limit exceeds address space"))?;
        // File/governor work deliberately happens before taking the shared
        // decoder lock. Only stateful codec and decoded CRC work is serialized.
        let encoded =
            RunBlockDecoder::read_encoded(reader, remaining_body_bytes, maximum, maximum, digest)?;
        self.decode(encoded)
    }

    fn decode(&self, encoded: EncodedRunPayload) -> Result<DecodedRunFrame> {
        let mut state = self.decoder()?;
        let result = state.codec.decode_encoded(encoded);
        let current = state.codec.stats();
        let delta = current.saturating_difference(state.published);
        state.published = current;
        drop(state);
        self.telemetry.merge_codec(delta);
        result
    }

    fn encoder(&self) -> Result<MutexGuard<'_, EncoderState>> {
        self.encoder
            .as_ref()
            .ok_or_else(|| invalid("empty sort codec capability has no encoder"))?
            .lock()
            .map_err(|_| invalid("external sort encoder capability is poisoned"))
    }

    fn decoder(&self) -> Result<MutexGuard<'_, DecoderState>> {
        self.decoder
            .as_ref()
            .ok_or_else(|| invalid("empty sort codec capability has no decoder"))?
            .lock()
            .map_err(|_| invalid("external sort decoder capability is poisoned"))
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_CODEC_CAPABILITY", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::SharedMemoryBudget;
    use cognivium_page_codec::{CompressionProbeKey, PageCodecRuntime};

    use super::*;
    use crate::{RunCodecKey, RunCompression, SortPolicy, SourceShape};

    #[test]
    fn adaptive_sessions_are_prepared_once_and_released_with_capability() {
        let plan = SortPlan::build(
            SourceShape {
                records: 1,
                key_bytes: 1,
                value_bytes: 32 * 1024,
                maximum_key_bytes: 1,
                maximum_value_bytes: 32 * 1024,
            },
            SortPolicy {
                run_compression: RunCompression::Adaptive {
                    codec: RunCodecKey::lz4_fast(),
                    probe: CompressionProbeKey::sampled_correlation(),
                    minimum_savings_bps: 1_250,
                },
                ..SortPolicy::default()
            },
        )
        .unwrap();
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
        let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
        let capability = RunCodecCapability::new(admission, Some(&runtime)).unwrap();
        let active = runtime.memory_snapshot();
        assert_eq!(active.sessions.used as u64, admission.codec_session_bytes);
        let clone = capability.clone();
        drop(capability);
        assert_eq!(
            runtime.memory_snapshot().sessions.used,
            active.sessions.used
        );
        drop(clone);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }
}
