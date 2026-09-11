#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::fmt;

use cognivium_common::{Result, StableError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OrderedNumber {
    negative: bool,
    digits: String,
    exponent: i64,
}

impl OrderedNumber {
    pub fn parse(input: &str) -> Result<Self> {
        let (negative, unsigned) = input
            .strip_prefix('-')
            .map_or((false, input), |value| (true, value));
        if unsigned.is_empty() || unsigned.starts_with('+') {
            return Err(invalid_number());
        }
        let (mantissa, explicit_exponent) = if let Some(index) = unsigned.find(['e', 'E']) {
            let (mantissa, exponent) = unsigned.split_at(index);
            let exponent = &exponent[1..];
            if exponent.contains(['e', 'E']) {
                return Err(invalid_number());
            }
            (
                mantissa,
                parse_exponent(exponent).ok_or_else(invalid_number)?,
            )
        } else {
            (unsigned, 0_i64)
        };
        if mantissa.is_empty() {
            return Err(invalid_number());
        }
        let mut parts = mantissa.split('.');
        let integer = parts.next().unwrap_or_default();
        let fraction = parts.next();
        if parts.next().is_some()
            || integer.is_empty()
            || !integer.bytes().all(|value| value.is_ascii_digit())
            || integer.len() > 1 && integer.starts_with('0')
            || fraction.is_some_and(|value| {
                value.is_empty() || !value.bytes().all(|digit| digit.is_ascii_digit())
            })
        {
            return Err(invalid_number());
        }
        let fraction = fraction.unwrap_or_default();
        let fraction_len = i64::try_from(fraction.len()).map_err(|_| invalid_number())?;
        let mut exponent = explicit_exponent
            .checked_sub(fraction_len)
            .ok_or_else(invalid_number)?;
        let combined = format!("{integer}{fraction}");
        let significant = combined.trim_start_matches('0');
        if significant.is_empty() {
            return Ok(Self::zero());
        }
        let mut digits = significant.to_owned();
        while digits.len() > 1 && digits.ends_with('0') {
            digits.pop();
            exponent = exponent.checked_add(1).ok_or_else(invalid_number)?;
        }
        Ok(Self {
            negative,
            digits,
            exponent,
        })
    }

    pub fn from_json(number: &serde_json::Number) -> Result<Self> {
        Self::parse(&number.to_string())
    }

    pub fn zero() -> Self {
        Self {
            negative: false,
            digits: "0".into(),
            exponent: 0,
        }
    }

    pub fn is_zero(&self) -> bool {
        self.digits == "0"
    }

    /// Heap payload owned by this canonical number. Runtime accounting adds
    /// collection-node and allocator overhead at the owning layer.
    pub fn allocation_bytes(&self) -> usize {
        self.digits.capacity()
    }

    fn canonical(&self) -> String {
        if self.is_zero() {
            return "0".into();
        }
        let sign = if self.negative { "-" } else { "" };
        if self.exponent == 0 {
            format!("{sign}{}", self.digits)
        } else {
            format!("{sign}{}e{}", self.digits, self.exponent)
        }
    }

    fn compare_absolute(&self, other: &Self) -> Ordering {
        let left_magnitude = self.digits.len() as i128 + self.exponent as i128;
        let right_magnitude = other.digits.len() as i128 + other.exponent as i128;
        left_magnitude
            .cmp(&right_magnitude)
            .then_with(|| compare_significant_digits(&self.digits, &other.digits))
    }
}

impl Ord for OrderedNumber {
    fn cmp(&self, other: &Self) -> Ordering {
        let sign = |value: &Self| {
            if value.is_zero() {
                0_i8
            } else if value.negative {
                -1
            } else {
                1
            }
        };
        let left_sign = sign(self);
        let right_sign = sign(other);
        match left_sign.cmp(&right_sign) {
            Ordering::Equal if left_sign < 0 => other.compare_absolute(self),
            Ordering::Equal if left_sign > 0 => self.compare_absolute(other),
            ordering => ordering,
        }
    }
}

impl PartialOrd for OrderedNumber {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for OrderedNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.canonical())
    }
}

impl Serialize for OrderedNumber {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.canonical())
    }
}

impl<'de> Deserialize<'de> for OrderedNumber {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        Self::parse(&encoded).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum OrderedScalar {
    Number(OrderedNumber),
    String(String),
}

impl OrderedScalar {
    /// Heap payload owned by the scalar value, excluding its inline enum.
    pub fn allocation_bytes(&self) -> usize {
        match self {
            Self::Number(value) => value.allocation_bytes(),
            Self::String(value) => value.capacity(),
        }
    }

    pub fn from_json(value: &serde_json::Value) -> Result<Option<Self>> {
        match value {
            serde_json::Value::Number(number) => {
                OrderedNumber::from_json(number).map(Self::Number).map(Some)
            }
            serde_json::Value::String(value) => Ok(Some(Self::String(value.clone()))),
            serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_) => Ok(None),
        }
    }

    pub const fn same_type(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Number(_), Self::Number(_)) | (Self::String(_), Self::String(_))
        )
    }
}

/// Returns the exclusive upper bound for all valid UTF-8 strings beginning
/// with `prefix`. `None` represents an unbounded upper range.
pub fn lexical_prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut characters: Vec<char> = prefix.chars().collect();
    while let Some(last) = characters.pop() {
        let code = u32::from(last);
        let next = if code < 0xD7FF {
            char::from_u32(code + 1)
        } else if code == 0xD7FF {
            char::from_u32(0xE000)
        } else if code < 0x10FFFF {
            char::from_u32(code + 1)
        } else {
            None
        };
        if let Some(next) = next {
            characters.push(next);
            return Some(characters.into_iter().collect());
        }
    }
    None
}

fn parse_exponent(value: &str) -> Option<i64> {
    let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
    (!digits.is_empty() && digits.bytes().all(|digit| digit.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

fn compare_significant_digits(left: &str, right: &str) -> Ordering {
    let maximum = left.len().max(right.len());
    (0..maximum)
        .map(|index| {
            left.as_bytes()
                .get(index)
                .copied()
                .unwrap_or(b'0')
                .cmp(&right.as_bytes().get(index).copied().unwrap_or(b'0'))
        })
        .find(|ordering| *ordering != Ordering::Equal)
        .unwrap_or(Ordering::Equal)
}

fn invalid_number() -> StableError {
    StableError::new(
        "INVALID_ORDERED_NUMBER",
        "value is not a supported finite JSON number",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(value: &str) -> OrderedNumber {
        OrderedNumber::parse(value).unwrap()
    }

    #[test]
    fn numeric_order_is_exact_across_sign_scale_exponent_and_integer_boundaries() {
        let ordered = [
            "-1e30",
            "-18446744073709551615",
            "-10",
            "-1.01",
            "-1",
            "-0.01",
            "-0",
            "0.000",
            "0.01",
            "1",
            "1.01",
            "10",
            "9007199254740992",
            "9007199254740993",
            "18446744073709551615",
            "1e30",
        ]
        .map(number);
        for pair in ordered.windows(2) {
            assert!(pair[0] <= pair[1], "{} <= {}", pair[0], pair[1]);
        }
        assert_eq!(number("1"), number("1.0"));
        assert_eq!(number("1.0"), number("1e0"));
        assert_eq!(number("-0"), number("0"));
        assert!(number("9007199254740992") < number("9007199254740993"));
    }

    #[test]
    fn ordering_is_transitive_and_type_domains_do_not_mix() {
        let values = ["-100", "-1.5", "0", "0.01", "1", "10", "1e20"].map(number);
        for left in &values {
            for middle in &values {
                for right in &values {
                    if left <= middle && middle <= right {
                        assert!(left <= right);
                    }
                }
            }
        }
        assert!(!OrderedScalar::Number(number("1")).same_type(&OrderedScalar::String("1".into())));
    }

    #[test]
    fn parser_rejects_non_json_or_unbounded_forms_and_serde_revalidates() {
        for invalid in ["", "+1", "01", ".1", "1.", "1e", "1e+", "--1", "NaN"] {
            assert!(OrderedNumber::parse(invalid).is_err(), "{invalid}");
        }
        let value = number("-123.4500e2");
        let encoded = serde_json::to_string(&value).unwrap();
        assert_eq!(
            serde_json::from_str::<OrderedNumber>(&encoded).unwrap(),
            value
        );
        assert!(serde_json::from_str::<OrderedNumber>("\"01\"").is_err());
    }

    #[test]
    fn lexical_prefix_bounds_match_string_oracle_at_unicode_edges() {
        assert_eq!(lexical_prefix_upper_bound(""), None);
        assert_eq!(lexical_prefix_upper_bound("abc"), Some("abd".into()));
        assert_eq!(lexical_prefix_upper_bound("a\u{10ffff}"), Some("b".into()));
        assert_eq!(
            lexical_prefix_upper_bound("\u{d7ff}"),
            Some("\u{e000}".into())
        );
        assert_eq!(lexical_prefix_upper_bound("\u{10ffff}"), None);

        let values = [
            "",
            "a",
            "abc",
            "abc\0",
            "abd",
            "中文",
            "中文后缀",
            "\u{d7ff}",
            "\u{d7ff}x",
            "\u{e000}",
            "\u{10ffff}",
            "\u{10ffff}x",
        ];
        for prefix in ["", "a", "abc", "中文", "\u{d7ff}", "\u{10ffff}"] {
            let upper = lexical_prefix_upper_bound(prefix);
            for value in values {
                let in_range =
                    value >= prefix && upper.as_ref().is_none_or(|end| value < end.as_str());
                assert_eq!(
                    value.starts_with(prefix),
                    in_range,
                    "{value:?} / {prefix:?}"
                );
            }
        }
    }
}
