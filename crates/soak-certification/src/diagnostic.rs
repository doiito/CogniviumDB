use cognivium_common::Result;

use crate::SoakPlan;
use crate::error::{corrupt, invalid, limit};

pub const MAX_DIAGNOSTIC_ERROR_CODE_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum FailureStage {
    RequestPublication = 1,
    WorkerSpawn = 2,
    WorkerWait = 3,
    WorkerTimeout = 4,
    WorkerExit = 5,
    ReceiptRead = 6,
    ReceiptDecode = 7,
    ReceiptValidation = 8,
    EventPublication = 9,
}

impl FailureStage {
    pub(crate) fn from_u16(value: u16) -> Result<Self> {
        match value {
            1 => Ok(Self::RequestPublication),
            2 => Ok(Self::WorkerSpawn),
            3 => Ok(Self::WorkerWait),
            4 => Ok(Self::WorkerTimeout),
            5 => Ok(Self::WorkerExit),
            6 => Ok(Self::ReceiptRead),
            7 => Ok(Self::ReceiptDecode),
            8 => Ok(Self::ReceiptValidation),
            9 => Ok(Self::EventPublication),
            _ => Err(corrupt("soak diagnostic failure stage is unknown")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptDiagnostic {
    pub run_id: [u8; 16],
    pub plan_digest: [u8; 32],
    pub request_digest: [u8; 32],
    pub previous_diagnostic_digest: [u8; 32],
    pub sequence: u64,
    pub attempt: u32,
    pub stage: FailureStage,
    pub error_code: String,
    pub exit_code: Option<i32>,
    pub terminating_signal: Option<i32>,
    pub timed_out: bool,
    pub started_unix_ms: u64,
    pub finished_unix_ms: u64,
    pub stderr_observed_bytes: u64,
    pub stderr_digest: [u8; 32],
    pub stderr_truncated: bool,
}

impl AttemptDiagnostic {
    pub fn validate(&self, plan: &SoakPlan) -> Result<()> {
        plan.validate()?;
        if self.run_id != plan.run_id || self.plan_digest != plan.digest()? {
            return Err(invalid("soak diagnostic belongs to another plan"));
        }
        if self.request_digest == [0; 32]
            || self.sequence >= plan.limits.max_events
            || self.attempt == 0
            || self.attempt > plan.limits.max_attempts_per_event
        {
            return Err(invalid(
                "soak diagnostic request, sequence, or attempt is invalid",
            ));
        }
        validate_error_code(&self.error_code)?;
        if self.exit_code.is_some_and(|value| value < 0)
            || self
                .terminating_signal
                .is_some_and(|value| !(1..=255).contains(&value))
            || (self.exit_code.is_some() && self.terminating_signal.is_some())
        {
            return Err(invalid("soak diagnostic exit fact is noncanonical"));
        }
        if self.timed_out != (self.stage == FailureStage::WorkerTimeout)
            || (self.stage == FailureStage::WorkerExit
                && self.exit_code.is_none()
                && self.terminating_signal.is_none())
        {
            return Err(invalid("soak diagnostic stage and process facts disagree"));
        }
        if self.started_unix_ms == 0 || self.finished_unix_ms < self.started_unix_ms {
            return Err(invalid("soak diagnostic time range is invalid"));
        }
        if self.stderr_observed_bytes > 1_u64 << 50 {
            return Err(limit("soak diagnostic stderr byte count exceeds 1 PiB"));
        }
        if (self.stderr_observed_bytes == 0 && self.stderr_digest != *blake3::hash(&[]).as_bytes())
            || (self.stderr_observed_bytes != 0 && self.stderr_digest == [0; 32])
            || (self.stderr_truncated && self.stderr_observed_bytes == 0)
        {
            return Err(invalid("soak diagnostic stderr evidence is noncanonical"));
        }
        Ok(())
    }

    pub fn encode(&self, plan: &SoakPlan) -> Result<Vec<u8>> {
        self.validate(plan)?;
        crate::diagnostic_wire::encode(self)
    }

    pub fn decode(plan: &SoakPlan, bytes: &[u8]) -> Result<VerifiedDiagnostic> {
        let (diagnostic, digest) = crate::diagnostic_wire::decode(bytes)?;
        diagnostic
            .validate(plan)
            .map_err(|_| corrupt("soak diagnostic semantic contract is invalid"))?;
        Ok(VerifiedDiagnostic { diagnostic, digest })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDiagnostic {
    diagnostic: AttemptDiagnostic,
    digest: [u8; 32],
}

impl VerifiedDiagnostic {
    pub const fn diagnostic(&self) -> &AttemptDiagnostic {
        &self.diagnostic
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

pub(crate) fn validate_error_code(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_DIAGNOSTIC_ERROR_CODE_BYTES
        || !value.as_bytes()[0].is_ascii_uppercase()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(invalid("soak diagnostic error code is not canonical"));
    }
    Ok(())
}
