use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegerKernelPolicy {
    #[default]
    Auto,
    Portable,
    Hardware,
}

impl std::str::FromStr for IntegerKernelPolicy {
    type Err = StableError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "auto" => Ok(Self::Auto),
            "portable" => Ok(Self::Portable),
            "hardware" => Ok(Self::Hardware),
            _ => Err(StableError::new(
                "INVALID_INTEGER_KERNEL",
                "integer kernel must be auto, portable or hardware",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct IntegerKernelInfo {
    pub policy: IntegerKernelPolicy,
    pub backend: &'static str,
    pub hardware_available: bool,
    pub fallback_reason: Option<&'static str>,
}

#[derive(Debug, Clone, Copy)]
pub struct IntegerKernelRuntime {
    policy: IntegerKernelPolicy,
}

impl IntegerKernelRuntime {
    pub fn new(policy: IntegerKernelPolicy) -> Result<Self> {
        if policy == IntegerKernelPolicy::Hardware {
            return Err(StableError::new(
                "INTEGER_HARDWARE_UNAVAILABLE",
                "no integer SIMD kernel has passed the native production gate",
            ));
        }
        Ok(Self { policy })
    }

    pub const fn info(self) -> IntegerKernelInfo {
        IntegerKernelInfo {
            policy: self.policy,
            backend: "portable_scalar",
            hardware_available: false,
            fallback_reason: match self.policy {
                IntegerKernelPolicy::Auto => Some("validated_simd_kernel_unavailable"),
                IntegerKernelPolicy::Portable => Some("explicit_portable_policy"),
                IntegerKernelPolicy::Hardware => None,
            },
        }
    }
}

impl Default for IntegerKernelRuntime {
    fn default() -> Self {
        Self::new(IntegerKernelPolicy::Auto).expect("auto has a portable fallback")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hardware_policy_fails_closed_and_auto_is_honest() {
        assert_eq!(
            IntegerKernelRuntime::new(IntegerKernelPolicy::Hardware)
                .unwrap_err()
                .code,
            "INTEGER_HARDWARE_UNAVAILABLE"
        );
        let info = IntegerKernelRuntime::default().info();
        assert_eq!(info.backend, "portable_scalar");
        assert!(!info.hardware_available);
        assert!(info.fallback_reason.is_some());
    }
}
