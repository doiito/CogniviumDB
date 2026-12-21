#![no_main]

mod support;

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    support::exercise_input(
        data,
        cognivium_transport_tls::fuzzing::exercise_config_material,
    );
});
