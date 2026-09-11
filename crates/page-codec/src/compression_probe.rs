use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

pub const COMPRESSION_PROBE_SAMPLED_CORRELATION: u16 = 1;
pub const BUILTIN_COMPRESSION_PROBE_VERSION: u16 = 1;
pub const FIRST_EXTENSION_PROBE_ID: u16 = 1024;
const MAX_REGISTERED_PROBES: usize = 256;
const MAX_PROBE_NAME_BYTES: usize = 48;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CompressionProbeKey {
    pub id: u16,
    pub version: u16,
}

impl CompressionProbeKey {
    pub const fn new(id: u16, version: u16) -> Self {
        Self { id, version }
    }

    pub const fn sampled_correlation() -> Self {
        Self::new(
            COMPRESSION_PROBE_SAMPLED_CORRELATION,
            BUILTIN_COMPRESSION_PROBE_VERSION,
        )
    }
}

pub trait CompressionProbe: Debug + Send + Sync {
    fn key(&self) -> CompressionProbeKey;

    fn name(&self) -> &'static str;

    fn should_attempt(&self, decoded: &[u8]) -> bool;
}

#[derive(Debug, Clone)]
pub struct CompressionProbeRegistry {
    probes: BTreeMap<CompressionProbeKey, Arc<dyn CompressionProbe>>,
    maximum_probes: usize,
}

impl Default for CompressionProbeRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl CompressionProbeRegistry {
    pub fn new() -> Self {
        Self {
            probes: BTreeMap::new(),
            maximum_probes: MAX_REGISTERED_PROBES,
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry
            .register_builtin(Arc::new(SampledCorrelationProbe))
            .expect("built-in compression probe contract is valid");
        registry
    }

    pub fn register(&mut self, probe: Arc<dyn CompressionProbe>) -> Result<()> {
        if probe.key().id < FIRST_EXTENSION_PROBE_ID {
            return Err(invalid(
                "extension compression probe ID is in the reserved built-in range",
            ));
        }
        self.register_checked(probe)
    }

    pub fn probe(&self, key: CompressionProbeKey) -> Option<&Arc<dyn CompressionProbe>> {
        self.probes.get(&key)
    }

    pub fn require(&self, key: CompressionProbeKey) -> Result<&dyn CompressionProbe> {
        self.probe(key).map(Arc::as_ref).ok_or_else(|| {
            StableError::new(
                "COMPRESSION_PROBE_UNAVAILABLE",
                format!(
                    "compression probe ({}, {}) is not registered",
                    key.id, key.version
                ),
            )
        })
    }

    pub fn len(&self) -> usize {
        self.probes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.probes.is_empty()
    }

    fn register_builtin(&mut self, probe: Arc<dyn CompressionProbe>) -> Result<()> {
        self.register_checked(probe)
    }

    fn register_checked(&mut self, probe: Arc<dyn CompressionProbe>) -> Result<()> {
        let key = probe.key();
        if key.id == 0 || key.version == 0 {
            return Err(invalid("compression probe ID and version must be non-zero"));
        }
        validate_name(probe.name())?;
        if self.probes.len() >= self.maximum_probes {
            return Err(invalid("compression probe registry capacity is exhausted"));
        }
        if self.probes.contains_key(&key) {
            return Err(invalid(
                "compression probe ID and version are already registered",
            ));
        }
        self.probes.insert(key, probe);
        Ok(())
    }
}

#[derive(Debug)]
struct SampledCorrelationProbe;

impl CompressionProbe for SampledCorrelationProbe {
    fn key(&self) -> CompressionProbeKey {
        CompressionProbeKey::sampled_correlation()
    }

    fn name(&self) -> &'static str {
        "sampled_correlation"
    }

    fn should_attempt(&self, decoded: &[u8]) -> bool {
        sampled_correlation_should_attempt(decoded)
    }
}

fn sampled_correlation_should_attempt(decoded: &[u8]) -> bool {
    const MINIMUM_BYTES: usize = 128;
    const OBSERVATION_WINDOW_BYTES: usize = 64;
    const MAX_HIGH_ENTROPY_SYMBOLS: usize = 144;
    const WINDOW_BYTES: usize = 512;

    if decoded.len() < MINIMUM_BYTES {
        return false;
    }
    let last_start = decoded.len() - OBSERVATION_WINDOW_BYTES;
    let one_third = last_start / 3;
    let two_thirds = one_third * 2 + (last_start % 3) * 2 / 3;
    let mut symbols = [false; 256];
    let mut unique = 0usize;
    for start in [0, one_third, two_thirds, last_start] {
        for byte in &decoded[start..start + OBSERVATION_WINDOW_BYTES] {
            if !symbols[usize::from(*byte)] {
                symbols[usize::from(*byte)] = true;
                unique += 1;
            }
        }
    }
    if unique <= MAX_HIGH_ENTROPY_SYMBOLS {
        return true;
    }

    let window_bytes = decoded.len().min(WINDOW_BYTES);
    if window_has_correlation(&decoded[..window_bytes]) {
        return true;
    }
    let tail_start = decoded.len() - window_bytes;
    tail_start != 0 && window_has_correlation(&decoded[tail_start..])
}

fn window_has_correlation(window: &[u8]) -> bool {
    const MAX_CANDIDATES: usize = 8;

    if window.len() < 2 {
        return false;
    }
    let anchor = [window[0], window[1]];
    let mut candidates = 0usize;
    for position in 1..window.len() - 1 {
        if window[position] == anchor[0] && window[position + 1] == anchor[1] {
            if correlation_is_strong(window, position) {
                return true;
            }
            candidates += 1;
            if candidates == MAX_CANDIDATES {
                return false;
            }
        }
    }
    false
}

fn correlation_is_strong(window: &[u8], lag: usize) -> bool {
    const SAMPLES: usize = 64;
    const REQUIRED_MATCHES: usize = 36;

    let comparable = window.len().saturating_sub(lag);
    if lag == 0 || comparable < SAMPLES {
        return false;
    }
    let stride = comparable.div_ceil(SAMPLES);
    let mut matches = 0usize;
    let mut samples = 0usize;
    for position in (lag..window.len()).step_by(stride).take(SAMPLES) {
        matches += usize::from(window[position] == window[position - lag]);
        samples += 1;
    }
    matches * SAMPLES >= samples * REQUIRED_MATCHES
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > MAX_PROBE_NAME_BYTES
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte))
    {
        return Err(invalid(
            "compression probe name is not a bounded stable token",
        ));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_COMPRESSION_PROBE", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct ExtensionProbe(CompressionProbeKey);

    impl CompressionProbe for ExtensionProbe {
        fn key(&self) -> CompressionProbeKey {
            self.0
        }

        fn name(&self) -> &'static str {
            "extension_probe"
        }

        fn should_attempt(&self, decoded: &[u8]) -> bool {
            !decoded.is_empty()
        }
    }

    #[test]
    fn sampled_probe_handles_boundaries_periodic_and_stride_aliasing_inputs() {
        let probe = SampledCorrelationProbe;
        assert!(!probe.should_attempt(&[]));
        assert!(!probe.should_attempt(&[0; 127]));
        assert!(probe.should_attempt(&[0; 128]));
        assert!(!probe.should_attempt(&(0..=u8::MAX).collect::<Vec<_>>()));
        let repeated_alphabet = (0..512).map(|index| index as u8).collect::<Vec<_>>();
        assert!(probe.should_attempt(&repeated_alphabet));
        for size in [16 * 1024, 32 * 1024, 64 * 1024] {
            let periodic251 = (0..size)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>();
            assert!(probe.should_attempt(&periodic251));

            let mut state = 0x83d2_ea71_9945_60bfu64;
            let mixed = (0..size)
                .map(|index| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    if index % 4 == 0 {
                        state as u8
                    } else {
                        (index % 64) as u8
                    }
                })
                .collect::<Vec<_>>();
            assert!(probe.should_attempt(&mixed));
        }
    }

    #[test]
    fn sampled_probe_checks_tail_window_and_caps_false_candidates() {
        let probe = SampledCorrelationProbe;
        let mut state = 0xf137_2c09_5bd4_8a61u64;
        let mut tail_periodic = (0..16 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect::<Vec<_>>();
        let tail_start = tail_periodic.len() - 512;
        for (index, byte) in tail_periodic[tail_start..].iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        assert!(probe.should_attempt(&tail_periodic));

        let periodic = (0..512)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        assert!(window_has_correlation(&periodic));
        let mut capped = periodic;
        for position in [16, 32, 48, 64, 80, 96, 112, 128] {
            capped[position] = capped[0];
            capped[position + 1] = capped[1];
        }
        assert!(!window_has_correlation(&capped));
    }

    #[test]
    fn sampled_probe_rejects_deterministic_random_pages() {
        let probe = SampledCorrelationProbe;
        for size in [16 * 1024, 32 * 1024, 64 * 1024] {
            for seed in 1..=16u64 {
                let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let random = (0..size)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        state as u8
                    })
                    .collect::<Vec<_>>();
                assert!(!probe.should_attempt(&random), "size={size} seed={seed}");
            }
        }
    }

    #[test]
    fn sampled_probe_is_deterministic_across_threads() {
        let cases = [
            (0..64 * 1024)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
            (0usize..64 * 1024)
                .map(|index| index.wrapping_mul(157) as u8)
                .collect::<Vec<_>>(),
        ];
        let expected: [bool; 2] =
            std::array::from_fn(|index| SampledCorrelationProbe.should_attempt(&cases[index]));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..1_000 {
                        for (case, decision) in cases.iter().zip(expected) {
                            assert_eq!(SampledCorrelationProbe.should_attempt(case), decision);
                        }
                    }
                });
            }
        });
    }

    #[test]
    fn registry_is_bounded_versioned_and_extension_safe() {
        let mut registry = CompressionProbeRegistry::with_builtins();
        let builtin = CompressionProbeKey::sampled_correlation();
        assert!(registry.require(builtin).unwrap().should_attempt(&[1; 128]));
        assert_eq!(registry.len(), 1);
        assert_eq!(
            registry
                .register(Arc::new(ExtensionProbe(builtin)))
                .unwrap_err()
                .code,
            "INVALID_COMPRESSION_PROBE"
        );
        let extension = CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 7);
        registry
            .register(Arc::new(ExtensionProbe(extension)))
            .unwrap();
        assert!(registry.require(extension).unwrap().should_attempt(b"x"));
        assert_eq!(
            registry
                .require(CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID + 1, 1))
                .unwrap_err()
                .code,
            "COMPRESSION_PROBE_UNAVAILABLE"
        );
        for offset in 1..MAX_REGISTERED_PROBES as u16 - 1 {
            registry
                .register(Arc::new(ExtensionProbe(CompressionProbeKey::new(
                    FIRST_EXTENSION_PROBE_ID + offset,
                    1,
                ))))
                .unwrap();
        }
        assert_eq!(registry.len(), MAX_REGISTERED_PROBES);
        assert_eq!(
            registry
                .register(Arc::new(ExtensionProbe(CompressionProbeKey::new(
                    FIRST_EXTENSION_PROBE_ID + MAX_REGISTERED_PROBES as u16,
                    1,
                ))))
                .unwrap_err()
                .code,
            "INVALID_COMPRESSION_PROBE"
        );
    }
}
