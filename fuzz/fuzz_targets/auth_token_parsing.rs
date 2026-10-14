#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    cognivium_auth_token::fuzzing::exercise_json(data);
    cognivium_auth_token::fuzzing::exercise_token_and_trust(data);
});
