#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    cognivium_oidc_jwks::fuzzing::exercise_jwks_and_cache(data);
});
