#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    cognivium_oidc_jwks::fuzzing::exercise_config_and_discovery(data);
});
