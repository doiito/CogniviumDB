//! Format-stable CRC-32/ISO-HDLC kernels. Not CRC32C or an authentication code.
mod portable;

use std::sync::OnceLock;

use serde::Serialize;

use crate::{Result, StableError};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Crc32Mode {
    #[default]
    Auto,
    Portable,
    Hardware,
}

impl std::str::FromStr for Crc32Mode {
    type Err = StableError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "auto" => Ok(Self::Auto),
            "portable" => Ok(Self::Portable),
            "hardware" => Ok(Self::Hardware),
            _ => Err(StableError::new(
                "INVALID_CRC32_KERNEL",
                "CRC32 kernel must be auto, portable or hardware",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    Portable,
    DependencyBaseline,
    #[cfg(target_arch = "x86_64")]
    X86Pclmulqdq,
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    ArmCrc,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Crc32KernelInfo {
    pub policy: Crc32Mode,
    pub backend: &'static str,
    pub hardware_available: bool,
    pub fallback_reason: Option<&'static str>,
}

/// An immutable adapter, also usable independently of process configuration.
#[derive(Debug, Clone, Copy)]
pub struct Crc32Kernel {
    mode: Crc32Mode,
    backend: Backend,
    hardware: Option<Backend>,
    fallback_reason: Option<&'static str>,
}

impl Crc32Kernel {
    pub fn new(mode: Crc32Mode) -> Result<Self> {
        let mut kernel = Self::select(mode, hardware_backend())?;
        // No hidden dependency API and no hardware instructions in product code.
        // The dependency performs its own dispatch; this checks its IEEE contract.
        if kernel.backend != Backend::Portable && !kernel.self_check() {
            if mode == Crc32Mode::Hardware {
                return Err(StableError::new(
                    "CRC32_SELF_CHECK_FAILED",
                    "hardware CRC32 kernel disagrees with portable IEEE authority",
                ));
            }
            kernel.backend = Backend::Portable;
            kernel.fallback_reason = Some("dependency_self_check_failed");
        }
        Ok(kernel)
    }

    fn select(mode: Crc32Mode, hardware: Option<Backend>) -> Result<Self> {
        let (backend, fallback_reason) = match (mode, hardware) {
            (Crc32Mode::Portable, _) => (Backend::Portable, Some("explicit_portable_policy")),
            (_, Some(backend)) => (backend, None),
            (Crc32Mode::Auto, None) => (
                Backend::DependencyBaseline,
                Some("optional_cpu_features_unavailable"),
            ),
            (Crc32Mode::Hardware, None) => {
                return Err(StableError::new(
                    "CRC32_HARDWARE_UNAVAILABLE",
                    "required CRC32 hardware features are unavailable",
                ));
            }
        };
        Ok(Self {
            mode,
            backend,
            hardware,
            fallback_reason,
        })
    }

    pub fn info(self) -> Crc32KernelInfo {
        Crc32KernelInfo {
            policy: self.mode,
            backend: match self.backend {
                Backend::Portable => "portable_slicing_by_8",
                Backend::DependencyBaseline => "dependency_baseline",
                #[cfg(target_arch = "x86_64")]
                Backend::X86Pclmulqdq => "x86_pclmulqdq",
                #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
                Backend::ArmCrc => "aarch64_crc",
            },
            hardware_available: self.hardware.is_some(),
            fallback_reason: self.fallback_reason,
        }
    }

    #[inline]
    pub fn hash(self, bytes: &[u8]) -> u32 {
        match self.backend {
            Backend::Portable => !portable::update(u32::MAX, bytes),
            _ => crc32fast::hash(bytes),
        }
    }

    pub fn hasher(self) -> Hasher {
        Hasher(match self.backend {
            Backend::Portable => State::Portable(u32::MAX),
            _ => State::Dependency(crc32fast::Hasher::new()),
        })
    }

    fn self_check(self) -> bool {
        let mut bytes = [0; 521];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = (index.wrapping_mul(197) ^ (index >> 2)) as u8;
        }
        [b"123456789".as_slice(), &[], &bytes[1..], &bytes[7..136]]
            .into_iter()
            .all(|input| {
                let expected = !portable::update(u32::MAX, input);
                let mut streamed = self.hasher();
                for chunk in input.chunks(31) {
                    streamed.update(chunk);
                }
                self.hash(input) == expected && streamed.finalize() == expected
            })
    }
}

// Kept in lockstep with the pinned dependency's public implementation contract.
fn hardware_backend() -> Option<Backend> {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse2")
        && std::arch::is_x86_feature_detected!("sse4.1")
        && std::arch::is_x86_feature_detected!("pclmulqdq")
    {
        return Some(Backend::X86Pclmulqdq);
    }
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if std::arch::is_aarch64_feature_detected!("crc") {
        return Some(Backend::ArmCrc);
    }
    None
}

static PROCESS_KERNEL: OnceLock<Crc32Kernel> = OnceLock::new();

/// Configure before opening any database. A different later policy is rejected.
pub fn configure(mode: Crc32Mode) -> Result<Crc32KernelInfo> {
    configure_once(&PROCESS_KERNEL, mode)
}

fn configure_once(slot: &OnceLock<Crc32Kernel>, mode: Crc32Mode) -> Result<Crc32KernelInfo> {
    let requested = Crc32Kernel::new(mode)?;
    let actual = slot.get_or_init(|| requested);
    if actual.mode != mode {
        return Err(StableError::new(
            "CRC32_KERNEL_ALREADY_CONFIGURED",
            "CRC32 policy cannot change after process initialization",
        ));
    }
    Ok(actual.info())
}

pub fn process_kernel() -> &'static Crc32Kernel {
    PROCESS_KERNEL.get_or_init(|| {
        Crc32Kernel::new(Crc32Mode::Auto).expect("auto always has a portable fallback")
    })
}

#[inline]
pub fn hash(bytes: &[u8]) -> u32 {
    process_kernel().hash(bytes)
}

#[derive(Debug, Clone)]
enum State {
    Portable(u32),
    Dependency(crc32fast::Hasher),
}

#[derive(Debug, Clone)]
pub struct Hasher(State);

impl Hasher {
    pub fn new() -> Self {
        process_kernel().hasher()
    }

    pub fn update(&mut self, bytes: &[u8]) {
        match &mut self.0 {
            State::Portable(crc) => *crc = portable::update(*crc, bytes),
            State::Dependency(state) => state.update(bytes),
        }
    }

    pub fn finalize(self) -> u32 {
        match self.0 {
            State::Portable(crc) => !crc,
            State::Dependency(state) => state.finalize(),
        }
    }
}

impl Default for Hasher {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
