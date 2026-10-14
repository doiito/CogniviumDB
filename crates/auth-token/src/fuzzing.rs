//! Narrow entry points that exercise production parsers from external fuzz targets.

use crate::SignatureAlgorithmRegistry;
use crate::json::parse_strict_json;
use crate::jws::parse_compact;
use crate::trust::TrustSnapshot;

const MAXIMUM_FUZZ_BYTES: usize = 1_048_576;

/// Exercises the duplicate-safe JSON parser at input-derived structural limits.
pub fn exercise_json(data: &[u8]) {
    if data.len() > MAXIMUM_FUZZ_BYTES {
        return;
    }
    let selector = data.iter().fold(0_usize, |state, byte| {
        state.rotate_left(5) ^ usize::from(*byte)
    });
    let maximum_depth = selector % 32 + 1;
    let maximum_nodes = selector.rotate_left(7) % 8_192 + 1;
    let _ = parse_strict_json(data, MAXIMUM_FUZZ_BYTES, maximum_depth, maximum_nodes);
}

/// Exercises compact JWS framing and the complete bounded trust decoder.
pub fn exercise_token_and_trust(data: &[u8]) {
    if data.len() > MAXIMUM_FUZZ_BYTES {
        return;
    }
    if let Ok(token) = std::str::from_utf8(data) {
        let _ = parse_compact(token);
    }
    let algorithms = SignatureAlgorithmRegistry::production()
        .expect("production signature registry is compile-time valid");
    let _ = TrustSnapshot::from_json(data, &algorithms);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn harnesses_accept_seed_shapes_without_panicking() {
        for seed in [
            br#"{}"#.as_slice(),
            br#"{"a":1,"a":2}"#.as_slice(),
            b"e30.e30.AA".as_slice(),
            br#"{"format":"cognivium.authorization-trust.v1","policy_generation":1,"issuers":[]}"#
                .as_slice(),
        ] {
            exercise_json(seed);
            exercise_token_and_trust(seed);
        }
    }
}
