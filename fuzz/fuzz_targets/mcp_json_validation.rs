#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    cognivium_mcp::fuzzing::exercise_json_validation(data);
});
