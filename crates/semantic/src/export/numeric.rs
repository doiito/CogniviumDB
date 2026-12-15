//! Native JSON number conversion for JSON-LD 1.1 Object to RDF (§8.5–8.6).
use serde_json::Number;
use std::fmt;

use super::*;

pub const NUMERIC_EXPORT_PROFILE: &str = "cognivium-semantic-safe-export-6";

pub(super) fn needs_numeric_profile(object: &Map<String, Value>) -> bool {
    let Some(Value::Number(number)) = object.get("@value") else {
        return false;
    };
    number.is_f64() || optional_type(object.get("@type")) == Ok(Some(XSD_DOUBLE))
}

pub(super) fn lexical(number: &Number, datatype: Option<&str>) -> Result<(String, &'static str)> {
    let (text, datatype) = lexical_inline(number, datatype)?;
    Ok((text.as_str().to_owned(), datatype))
}

/// Finite integer and scientific forms fit in 32 ASCII bytes, including sign
/// and a three-digit binary64 exponent. Keep keys independent of heap strings.
#[derive(Clone, Copy, Default)]
pub(crate) struct NumericLexical {
    bytes: [u8; 32],
    len: u8,
}

impl NumericLexical {
    pub(crate) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..usize::from(self.len)])
            .expect("numeric formatters write UTF-8")
    }
}

impl fmt::Write for NumericLexical {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let start = usize::from(self.len);
        let end = start.checked_add(text.len()).ok_or(fmt::Error)?;
        let target = self.bytes.get_mut(start..end).ok_or(fmt::Error)?;
        target.copy_from_slice(text.as_bytes());
        self.len = u8::try_from(end).map_err(|_| fmt::Error)?;
        Ok(())
    }
}

pub(crate) fn lexical_inline(
    number: &Number,
    datatype: Option<&str>,
) -> Result<(NumericLexical, &'static str)> {
    let double = datatype == Some(XSD_DOUBLE);
    let mut text = NumericLexical::default();
    if !double && (number.is_i64() || number.is_u64()) {
        write!(&mut text, "{number}").map_err(|_| lexical_overflow())?;
        return Ok((text, XSD_INTEGER));
    }
    let value = number
        .as_f64()
        .filter(|n| n.is_finite())
        .ok_or_else(|| nquads_unsupported("RDF numeric conversion requires a finite number"))?;
    if double || value.fract() != 0.0 || value.abs() >= 1e21 {
        return Ok((canonical_double(value)?, XSD_DOUBLE));
    }
    if value == 0.0 {
        text.write_str("0").map_err(|_| lexical_overflow())?;
    } else {
        write!(&mut text, "{value:.0}").map_err(|_| lexical_overflow())?;
    }
    Ok((text, XSD_INTEGER))
}

fn canonical_double(value: f64) -> Result<NumericLexical> {
    let mut text = NumericLexical::default();
    if value == 0.0 {
        text.write_str("0.0E0").map_err(|_| lexical_overflow())?;
        return Ok(text);
    }
    let mut scientific = NumericLexical::default();
    write!(&mut scientific, "{value:.15E}").map_err(|_| lexical_overflow())?;
    let (mantissa, exponent) = scientific
        .as_str()
        .split_once('E')
        .expect("finite scientific notation");
    let mantissa = mantissa.trim_end_matches('0');
    let last_digit = if mantissa.ends_with('.') { "0" } else { "" };
    write!(&mut text, "{mantissa}{last_digit}E{exponent}").map_err(|_| lexical_overflow())?;
    Ok(text)
}

fn lexical_overflow() -> StableError {
    nquads_unsupported("finite numeric lexical form exceeds its proven buffer bound")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{compile_context, process_document};
    use serde_json::json;

    #[test]
    fn rdf_numbers_keep_integer_precision_and_round_the_double_mantissa() {
        for (raw, dt, expected, ty) in [
            (
                "18446744073709551615",
                None,
                "18446744073709551615",
                XSD_INTEGER,
            ),
            (
                "-9223372036854775808",
                None,
                "-9223372036854775808",
                XSD_INTEGER,
            ),
            ("9007199254740993", None, "9007199254740993", XSD_INTEGER),
            ("-0.0", None, "0", XSD_INTEGER),
            ("2.0", None, "2", XSD_INTEGER),
            ("1e20", None, "100000000000000000000", XSD_INTEGER),
            ("-1e21", None, "-1.0E21", XSD_DOUBLE),
            ("1.5", None, "1.5E0", XSD_DOUBLE),
            ("0", Some(XSD_DOUBLE), "0.0E0", XSD_DOUBLE),
            ("-0.0", Some(XSD_DOUBLE), "0.0E0", XSD_DOUBLE),
            ("2", Some(XSD_DOUBLE), "2.0E0", XSD_DOUBLE),
            (
                "1.2345678901234567",
                None,
                "1.234567890123457E0",
                XSD_DOUBLE,
            ),
            ("5e-324", None, "4.940656458412465E-324", XSD_DOUBLE),
            (
                "1.7976931348623157e308",
                None,
                "1.797693134862316E308",
                XSD_DOUBLE,
            ),
        ] {
            let number: Number = serde_json::from_str(raw).unwrap();
            assert_eq!(
                lexical(&number, dt).unwrap(),
                (expected.to_owned(), ty),
                "{raw}"
            );
        }
    }

    #[test]
    fn numeric_export_preserves_lexical_strings_and_bounds_after_deduplication() {
        let limits = SemanticLimits::default();
        let deadline = Deadline::unbounded();
        let ctx = compile_context(&json!({"@context":{"p":"urn:p"}}), limits).unwrap();
        let src = json!({"@id":"urn:g","@graph":[{"@id":"urn:x","p":[1.5,1.5,
            {"@value":2,"@type":XSD_DOUBLE},{"@value":"2.00","@type":XSD_DOUBLE}]}]});
        for profile in [ProcessingProfile::Legacy, ProcessingProfile::Typed] {
            let d = process_document_for_profile(&src, &ctx, limits, deadline, profile).unwrap();
            let wire = export_nquads(&d, &ctx, limits, 8192, deadline).unwrap();
            assert_eq!(wire.lines().count(), 3);
            for spelling in ["1.5E0", "2.0E0", "2.00"] {
                assert!(wire.contains(&format!(
                    "<urn:x> <urn:p> \"{spelling}\"^^<{XSD_DOUBLE}> <urn:g> ."
                )));
            }
            assert_eq!(
                semantic_export_profile(&d, &ctx, false),
                NUMERIC_EXPORT_PROFILE
            );
            assert_eq!(
                export_nquads(&d, &ctx, limits, wire.len(), deadline).unwrap(),
                wire
            );
            assert_eq!(
                export_nquads(&d, &ctx, limits, wire.len() - 1, deadline)
                    .unwrap_err()
                    .code,
                "SEMANTIC_EXPORT_LIMIT"
            );
        }
        let ordinary =
            process_document(&json!({"@id":"urn:x","p":42}), &ctx, limits, deadline).unwrap();
        assert_eq!(
            semantic_export_profile(&ordinary, &ctx, false),
            SEMANTIC_EXPORT_PROFILE
        );
    }
}
