use base64::{Engine as _, engine::general_purpose::STANDARD};

const ARMORED_PREFIX: &[u8] = b"B64:";

pub fn exercise_input(data: &[u8], exercise: impl Fn(&[u8])) {
    exercise(data);
    // Committed text seeds end in LF. Keep the original bytes as a fuzz input
    // too; only the optional seed envelope is normalized.
    let armored = data.strip_suffix(b"\n").unwrap_or(data);
    if let Some(encoded) = armored.strip_prefix(ARMORED_PREFIX)
        && let Ok(decoded) = STANDARD.decode(encoded)
    {
        exercise(&decoded);
    }
}
