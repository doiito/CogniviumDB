//! Audited, runtime-dispatched kernels for Extended RaBitQ bit-plane queries.
//!
//! Safe callers provide validated slices. Architecture-specific `unsafe` is
//! isolated in `x86` and `arm`; the portable implementation is the oracle.

mod portable;

#[cfg(target_arch = "aarch64")]
mod arm;
#[cfg(target_arch = "x86_64")]
mod x86;

use std::fmt::{Display, Formatter};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum KernelKind {
    Portable,
    X86Avx2,
    ArmNeon,
}

impl KernelKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Portable => "portable",
            Self::X86Avx2 => "x86_avx2",
            Self::ArmNeon => "arm_neon",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KernelError {
    pub code: &'static str,
    pub message: String,
}

impl KernelError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl Display for KernelError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for KernelError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryKernel {
    backend: Backend,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    Portable,
    #[cfg(target_arch = "x86_64")]
    X86Avx2(x86::Avx2Token),
    #[cfg(target_arch = "aarch64")]
    ArmNeon(arm::NeonToken),
}

#[derive(Clone, Copy)]
pub(crate) struct ValidatedInput<'a> {
    query: &'a [f32],
    planes: &'a [u8],
    bits: u8,
}

impl QueryKernel {
    #[must_use]
    pub const fn portable() -> Self {
        Self {
            backend: Backend::Portable,
        }
    }

    #[must_use]
    pub const fn kind(self) -> KernelKind {
        match self.backend {
            Backend::Portable => KernelKind::Portable,
            #[cfg(target_arch = "x86_64")]
            Backend::X86Avx2(_) => KernelKind::X86Avx2,
            #[cfg(target_arch = "aarch64")]
            Backend::ArmNeon(_) => KernelKind::ArmNeon,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.kind().as_str()
    }

    pub fn centered_dot(self, query: &[f32], planes: &[u8], bits: u8) -> Result<f64, KernelError> {
        validate(query, planes, bits)?;
        let input = ValidatedInput {
            query,
            planes,
            bits,
        };
        match self.backend {
            Backend::Portable => Ok(portable::centered_dot(input)),
            #[cfg(target_arch = "x86_64")]
            Backend::X86Avx2(token) => Ok(x86::centered_dot_avx2(token, input)),
            #[cfg(target_arch = "aarch64")]
            Backend::ArmNeon(token) => Ok(arm::centered_dot_neon(token, input)),
        }
    }
}

#[must_use]
pub fn auto_kernel() -> QueryKernel {
    #[cfg(target_arch = "x86_64")]
    if let Some(token) = x86::Avx2Token::detect() {
        return QueryKernel {
            backend: Backend::X86Avx2(token),
        };
    }
    #[cfg(target_arch = "aarch64")]
    if let Some(token) = arm::NeonToken::detect() {
        return QueryKernel {
            backend: Backend::ArmNeon(token),
        };
    }
    QueryKernel::portable()
}

pub fn select_kernel(kind: KernelKind) -> Result<QueryKernel, KernelError> {
    match kind {
        KernelKind::Portable => Ok(QueryKernel::portable()),
        KernelKind::X86Avx2 => {
            #[cfg(target_arch = "x86_64")]
            {
                x86::Avx2Token::detect()
                    .map(|token| QueryKernel {
                        backend: Backend::X86Avx2(token),
                    })
                    .ok_or_else(|| unavailable(kind))
            }
            #[cfg(not(target_arch = "x86_64"))]
            {
                Err(unavailable(kind))
            }
        }
        KernelKind::ArmNeon => {
            #[cfg(target_arch = "aarch64")]
            {
                arm::NeonToken::detect()
                    .map(|token| QueryKernel {
                        backend: Backend::ArmNeon(token),
                    })
                    .ok_or_else(|| unavailable(kind))
            }
            #[cfg(not(target_arch = "aarch64"))]
            {
                Err(unavailable(kind))
            }
        }
    }
}

fn unavailable(kind: KernelKind) -> KernelError {
    KernelError::new(
        "RABITQ_KERNEL_UNAVAILABLE",
        format!("query kernel {} is unavailable", kind.as_str()),
    )
}

fn validate(query: &[f32], planes: &[u8], bits: u8) -> Result<(), KernelError> {
    if !matches!(bits, 4 | 7) {
        return Err(KernelError::new(
            "RABITQ_KERNEL_SHAPE",
            "only 4-bit and 7-bit planes are supported",
        ));
    }
    if query.is_empty() || !query.len().is_multiple_of(8) {
        return Err(KernelError::new(
            "RABITQ_KERNEL_SHAPE",
            "query length must be a positive multiple of eight",
        ));
    }
    let expected = query
        .len()
        .checked_div(8)
        .and_then(|bytes| bytes.checked_mul(usize::from(bits)))
        .ok_or_else(|| KernelError::new("RABITQ_KERNEL_LIMIT", "plane size overflows"))?;
    if planes.len() != expected {
        return Err(KernelError::new(
            "RABITQ_KERNEL_SHAPE",
            "bit-plane length does not match query and bit width",
        ));
    }
    if query.iter().any(|value| !value.is_finite()) {
        return Err(KernelError::new(
            "RABITQ_KERNEL_NUMERIC",
            "query values must be finite",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn corpus(dimension: usize, bits: u8, seed: u64) -> (Vec<f32>, Vec<u8>) {
        let mut state = seed;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let query = (0..dimension)
            .map(|_| {
                let signed = (next() as i64) as f64 / i64::MAX as f64;
                signed as f32
            })
            .collect::<Vec<_>>();
        let planes = (0..dimension / 8 * usize::from(bits))
            .map(|_| next() as u8)
            .collect::<Vec<_>>();
        (query, planes)
    }

    #[test]
    fn validation_and_unavailable_kernels_fail_closed() {
        assert_eq!(
            QueryKernel::portable()
                .centered_dot(&[1.0; 8], &[0; 4], 3)
                .unwrap_err()
                .code,
            "RABITQ_KERNEL_SHAPE"
        );
        assert!(
            QueryKernel::portable()
                .centered_dot(&[f32::NAN; 8], &[0; 4], 4)
                .is_err()
        );
        let foreign = if cfg!(target_arch = "x86_64") {
            KernelKind::ArmNeon
        } else {
            KernelKind::X86Avx2
        };
        assert_eq!(
            select_kernel(foreign).unwrap_err().code,
            "RABITQ_KERNEL_UNAVAILABLE"
        );
    }

    #[test]
    fn auto_is_bit_exact_to_portable_for_random_and_numeric_edges() {
        for bits in [4, 7] {
            let portable_kernel = QueryKernel::portable();
            let automatic_kernel = auto_kernel();
            for dimension in [8, 64, 128, 768] {
                for seed in 0..32 {
                    let (query, planes) = corpus(dimension, bits, seed);
                    let portable = portable_kernel
                        .centered_dot(&query, &planes, bits)
                        .unwrap()
                        .to_bits();
                    let automatic = automatic_kernel
                        .centered_dot(&query, &planes, bits)
                        .unwrap()
                        .to_bits();
                    assert_eq!(automatic, portable);
                }
            }
            let edges = [
                0.0_f32,
                -0.0,
                f32::MIN_POSITIVE,
                -f32::MIN_POSITIVE,
                f32::from_bits(1),
                -f32::from_bits(1),
                f32::MAX,
                -f32::MAX,
            ];
            let planes = vec![0xa5; usize::from(bits)];
            assert_eq!(
                portable_kernel
                    .centered_dot(&edges, &planes, bits)
                    .unwrap()
                    .to_bits(),
                automatic_kernel
                    .centered_dot(&edges, &planes, bits)
                    .unwrap()
                    .to_bits()
            );
        }
    }

    #[test]
    fn every_plane_byte_is_bit_exact_on_one_block() {
        let query = [0.25_f32, -0.5, 1.0, -2.0, 4.0, -8.0, 16.0, -32.0];
        let portable_kernel = QueryKernel::portable();
        let automatic_kernel = auto_kernel();
        for bits in [4, 7] {
            for byte in 0_u8..=u8::MAX {
                let planes = vec![byte; usize::from(bits)];
                assert_eq!(
                    portable_kernel
                        .centered_dot(&query, &planes, bits)
                        .unwrap()
                        .to_bits(),
                    automatic_kernel
                        .centered_dot(&query, &planes, bits)
                        .unwrap()
                        .to_bits()
                );
            }
        }
    }
}
