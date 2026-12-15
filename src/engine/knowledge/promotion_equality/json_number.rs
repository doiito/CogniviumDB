//! Feature-unified Number equality without coercing arbitrary-precision text.
use std::fmt;

use serde_json::Number;

use super::{Deadline, Error, Result, check, overflow};

// Two short Number probes (including optional owned strings) and the bounded
// formatting/control workspace. This is paid before either probe is created.
pub(super) const FIXED_WORKSPACE: usize = 512;

pub(super) fn uses_lexical_equality() -> bool {
    // The pinned serde_json represents Number as String under
    // arbitrary_precision. Observe its actual equality: a downstream Cargo
    // feature can enable that representation without a feature in this crate.
    Number::from_f64(0.0) != Number::from_f64(-0.0)
}

pub(super) fn encode_lexical(
    hash: &mut blake3::Hasher,
    number: &Number,
    deadline: Option<Deadline>,
) -> Result<()> {
    let mut counter = NumberWriter {
        hash: None,
        bytes: 0,
        deadline,
        failure: None,
    };
    render(&mut counter, number)?;
    let bytes = u64::try_from(counter.bytes).map_err(|_| overflow())?;
    hash.update(&bytes.to_le_bytes());
    let mut writer = NumberWriter {
        hash: Some(hash),
        bytes: 0,
        deadline,
        failure: None,
    };
    render(&mut writer, number)
}

struct NumberWriter<'a> {
    hash: Option<&'a mut blake3::Hasher>,
    bytes: usize,
    deadline: Option<Deadline>,
    failure: Option<Error>,
}

impl NumberWriter<'_> {
    fn write_checked(&mut self, text: &str) -> Result<()> {
        check(self.deadline)?;
        self.bytes = self.bytes.checked_add(text.len()).ok_or_else(overflow)?;
        if self.hash.is_some() {
            for chunk in text.as_bytes().chunks(64 * 1024) {
                check(self.deadline)?;
                if let Some(hash) = self.hash.as_mut() {
                    hash.update(chunk);
                }
            }
        }
        check(self.deadline)
    }
}

impl fmt::Write for NumberWriter<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        match self.write_checked(text) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.failure = Some(error);
                Err(fmt::Error)
            }
        }
    }
}

fn render(writer: &mut NumberWriter<'_>, number: &Number) -> Result<()> {
    // Number::Display streams its original String in lexical mode. Counting
    // and hashing use the same borrowed value; neither creates to_string/JSON.
    fmt::write(writer, format_args!("{number}")).map_err(|_| {
        writer
            .failure
            .take()
            .unwrap_or_else(|| Error::InvalidInput("private JSON number rendering failed".into()))
    })
}
