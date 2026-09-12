#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul};
use cognivium_index_api::{
    AnalyzedToken, Analyzer, AnalyzerLimits, AnalyzerOutputShape, FormatVersion,
};
use cognivium_types::ProviderId;

pub const DEFAULT_LIMITS: AnalyzerLimits = AnalyzerLimits {
    max_input_bytes: 4 * 1024 * 1024,
    max_tokens: 1_000_000,
    max_term_bytes: 4_096,
};

const DISTINCT_TRACKER_TERMS: usize = 4_096;
const DISTINCT_TRACKER_TERM_BYTES: u64 = 256 * 1024;
const OUTPUT_SHAPE_BASE_MEMORY_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug)]
pub struct UnicodeAnalyzer {
    id: ProviderId,
    limits: AnalyzerLimits,
    config_digest: Digest,
}

impl UnicodeAnalyzer {
    pub fn new(id: ProviderId, limits: AnalyzerLimits) -> Result<Self> {
        validate_limits(limits)?;
        let config = serde_json::to_vec(&(FormatVersion { major: 1, minor: 0 }, limits))
            .map_err(|value| StableError::new("ANALYZER_CONFIG", value.to_string()))?;
        Ok(Self {
            id,
            limits,
            config_digest: Digest::blake3(&config),
        })
    }

    pub fn standard(id: ProviderId) -> Result<Self> {
        Self::new(id, DEFAULT_LIMITS)
    }

    fn push(&self, output: &mut Vec<AnalyzedToken>, token: AnalyzedToken) -> Result<()> {
        if token.term.len() > usize::try_from(self.limits.max_term_bytes).unwrap_or(usize::MAX) {
            return Err(StableError::new(
                "ANALYZER_TERM_LIMIT",
                "analyzed term exceeds byte limit",
            ));
        }
        if output.len() >= usize::try_from(self.limits.max_tokens).unwrap_or(usize::MAX) {
            return Err(StableError::new(
                "ANALYZER_TOKEN_LIMIT",
                "analyzed token count exceeds limit",
            ));
        }
        output.push(token);
        Ok(())
    }

    fn scan(
        &self,
        text: &str,
        mut emit: impl FnMut(&str, u32, u32, u32) -> Result<()>,
    ) -> Result<()> {
        if u64::try_from(text.len()).unwrap_or(u64::MAX) > self.limits.max_input_bytes {
            return Err(StableError::new(
                "ANALYZER_INPUT_LIMIT",
                "analyzer input exceeds byte limit",
            ));
        }
        let mut latin = String::new();
        let mut latin_start = 0_usize;
        let mut latin_end = 0_usize;
        let mut latin_position = 0_u32;
        let mut position = 0_u32;
        let mut previous_cjk: Option<(char, usize, u32)> = None;

        let flush_latin = |emit: &mut dyn FnMut(&str, u32, u32, u32) -> Result<()>,
                           latin: &mut String,
                           start: usize,
                           end: usize,
                           token_position: u32|
         -> Result<()> {
            if !latin.is_empty() {
                emit(latin, token_position, offset(start)?, offset(end)?)?;
                latin.clear();
            }
            Ok(())
        };

        for (start, character) in text.char_indices() {
            let end = start + character.len_utf8();
            if is_cjk(character) {
                if !latin.is_empty() {
                    flush_latin(
                        &mut emit,
                        &mut latin,
                        latin_start,
                        latin_end,
                        latin_position,
                    )?;
                    position = position.checked_add(1).ok_or_else(position_overflow)?;
                }
                let mut term = [0_u8; 4];
                emit(
                    character.encode_utf8(&mut term),
                    position,
                    offset(start)?,
                    offset(end)?,
                )?;
                if let Some((previous, previous_start, previous_position)) = previous_cjk {
                    let mut term =
                        String::with_capacity(previous.len_utf8() + character.len_utf8());
                    term.push(previous);
                    term.push(character);
                    emit(
                        &term,
                        previous_position,
                        offset(previous_start)?,
                        offset(end)?,
                    )?;
                }
                previous_cjk = Some((character, start, position));
                position = position.checked_add(1).ok_or_else(position_overflow)?;
            } else if character.is_alphanumeric() || matches!(character, '_' | '-') {
                previous_cjk = None;
                if latin.is_empty() {
                    latin_start = start;
                    latin_position = position;
                }
                latin.extend(character.to_lowercase());
                latin_end = end;
                if latin.len() > usize::try_from(self.limits.max_term_bytes).unwrap_or(usize::MAX) {
                    return Err(StableError::new(
                        "ANALYZER_TERM_LIMIT",
                        "analyzed term exceeds byte limit",
                    ));
                }
            } else {
                previous_cjk = None;
                if !latin.is_empty() {
                    flush_latin(
                        &mut emit,
                        &mut latin,
                        latin_start,
                        latin_end,
                        latin_position,
                    )?;
                    position = position.checked_add(1).ok_or_else(position_overflow)?;
                }
            }
        }
        flush_latin(
            &mut emit,
            &mut latin,
            latin_start,
            latin_end,
            latin_position,
        )
    }
}

impl Analyzer for UnicodeAnalyzer {
    fn analyzer_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn version(&self) -> FormatVersion {
        FormatVersion { major: 1, minor: 0 }
    }

    fn config_digest(&self) -> Digest {
        self.config_digest.clone()
    }

    fn analyze_memory(&self, text: &str) -> Result<IndexMemoryEstimate> {
        self.analyze_memory_bound(u64::try_from(text.len()).unwrap_or(u64::MAX))
    }

    fn analyze_memory_bound(&self, maximum_input_bytes: u64) -> Result<IndexMemoryEstimate> {
        if maximum_input_bytes > self.limits.max_input_bytes {
            return Err(StableError::new(
                "ANALYZER_INPUT_LIMIT",
                "analyzer input exceeds byte limit",
            ));
        }
        let input = maximum_input_bytes;
        // Latin-like runs consume at least one byte per token. A CJK character
        // consumes at least three UTF-8 bytes and contributes at most one
        // unigram plus one adjacent bigram, so its token count is also bounded
        // by the input byte length.
        let token_bound = input.min(u64::from(self.limits.max_tokens));
        let mut retained = MemoryEstimator::new();
        retained.add(512)?;
        retained.add_allocation(checked_mul(token_bound, 128)?)?;
        retained.add_product(token_bound, 32)?;
        retained.add_allocation(checked_mul(input, 6)?)?;
        let peak = checked_add(
            retained.bytes(),
            checked_add(checked_mul(input, 4)?, 4_096)?,
        )?;
        IndexMemoryEstimate::new(peak, retained.bytes())
    }

    fn analyze_output_shape(&self, text: &str) -> Result<AnalyzerOutputShape> {
        let mut shape = AnalyzerOutputShape::default();
        let mut distinct = DistinctTracker::default();
        self.scan(text, |term, _, _, _| {
            shape_term(&mut shape, &mut distinct, term, self.limits)
        })?;
        distinct.finish(&mut shape);
        shape.validate()
    }

    fn output_shape_memory_bound(&self) -> Result<IndexMemoryEstimate> {
        let latin = self
            .limits
            .max_input_bytes
            .min(u64::from(self.limits.max_term_bytes));
        IndexMemoryEstimate::new(
            checked_add(OUTPUT_SHAPE_BASE_MEMORY_BYTES, checked_mul(latin, 2)?)?,
            0,
        )
    }

    fn analyze(&self, text: &str) -> Result<Vec<AnalyzedToken>> {
        let mut output = Vec::new();
        self.scan(text, |term, position, start_offset, end_offset| {
            self.push(
                &mut output,
                AnalyzedToken {
                    term: term.to_owned(),
                    position,
                    start_offset,
                    end_offset,
                },
            )
        })?;
        Ok(output)
    }
}

fn validate_limits(limits: AnalyzerLimits) -> Result<()> {
    if limits.max_input_bytes == 0 || limits.max_tokens == 0 || limits.max_term_bytes == 0 {
        Err(StableError::new(
            "INVALID_ANALYZER_LIMIT",
            "all analyzer limits must be positive",
        ))
    } else {
        Ok(())
    }
}

fn offset(value: usize) -> Result<u32> {
    u32::try_from(value)
        .map_err(|_| StableError::new("ANALYZER_OFFSET_LIMIT", "token offset exceeds u32"))
}

fn position_overflow() -> StableError {
    StableError::new("ANALYZER_POSITION_LIMIT", "token position exceeds u32")
}

fn shape_term(
    shape: &mut AnalyzerOutputShape,
    distinct: &mut DistinctTracker,
    term: &str,
    limits: AnalyzerLimits,
) -> Result<()> {
    let term_bytes = term.len() as u64;
    if term_bytes > u64::from(limits.max_term_bytes) {
        return Err(StableError::new(
            "ANALYZER_TERM_LIMIT",
            "analyzed term exceeds byte limit",
        ));
    }
    shape.token_count = shape
        .token_count
        .checked_add(1)
        .filter(|count| *count <= u64::from(limits.max_tokens))
        .ok_or_else(|| {
            StableError::new("ANALYZER_TOKEN_LIMIT", "analyzed token count exceeds limit")
        })?;
    shape.token_term_bytes = shape
        .token_term_bytes
        .checked_add(term_bytes)
        .ok_or_else(|| shape_overflow("token term byte count"))?;
    shape.maximum_term_bytes = shape.maximum_term_bytes.max(term_bytes);
    distinct.observe(term)?;
    Ok(())
}

#[derive(Debug, Default)]
struct DistinctTracker {
    terms: BTreeSet<String>,
    term_bytes: u64,
    fallback: bool,
}

impl DistinctTracker {
    fn observe(&mut self, term: &str) -> Result<()> {
        if self.fallback || self.terms.contains(term) {
            return Ok(());
        }
        let term_bytes = term.len() as u64;
        let next_bytes = self
            .term_bytes
            .checked_add(term_bytes)
            .ok_or_else(|| shape_overflow("distinct term byte count"))?;
        if self.terms.len() == DISTINCT_TRACKER_TERMS || next_bytes > DISTINCT_TRACKER_TERM_BYTES {
            self.terms.clear();
            self.term_bytes = 0;
            self.fallback = true;
            return Ok(());
        }
        self.terms.insert(term.to_owned());
        self.term_bytes = next_bytes;
        Ok(())
    }

    fn finish(self, shape: &mut AnalyzerOutputShape) {
        if self.fallback {
            shape.distinct_term_count_upper_bound = shape.token_count;
            shape.distinct_term_bytes_upper_bound = shape.token_term_bytes;
        } else {
            shape.distinct_term_count_upper_bound = self.terms.len() as u64;
            shape.distinct_term_bytes_upper_bound = self.term_bytes;
        }
    }
}

fn shape_overflow(field: &str) -> StableError {
    StableError::new(
        "ANALYZER_OUTPUT_SHAPE",
        format!("analyzer {field} overflow"),
    )
}

fn is_cjk(character: char) -> bool {
    matches!(
        character as u32,
        0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xF900..=0xFAFF
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn analyzer() -> UnicodeAnalyzer {
        UnicodeAnalyzer::standard(ProviderId::parse("unicode.cjk-latin").unwrap()).unwrap()
    }

    #[test]
    fn emits_lowercase_latin_and_cjk_unigrams_bigrams_with_offsets() {
        let tokens = analyzer().analyze("知识 DB-Agent").unwrap();
        assert_eq!(
            tokens,
            vec![
                AnalyzedToken {
                    term: "知".into(),
                    position: 0,
                    start_offset: 0,
                    end_offset: 3,
                },
                AnalyzedToken {
                    term: "识".into(),
                    position: 1,
                    start_offset: 3,
                    end_offset: 6,
                },
                AnalyzedToken {
                    term: "知识".into(),
                    position: 0,
                    start_offset: 0,
                    end_offset: 6,
                },
                AnalyzedToken {
                    term: "db-agent".into(),
                    position: 2,
                    start_offset: 7,
                    end_offset: 15,
                },
            ]
        );
    }

    #[test]
    fn punctuation_breaks_cjk_bigrams_and_positions_are_deterministic() {
        let tokens = analyzer().analyze("知，识 A B").unwrap();
        assert_eq!(
            tokens
                .iter()
                .map(|token| token.term.as_str())
                .collect::<Vec<_>>(),
            vec!["知", "识", "a", "b"]
        );
        assert_eq!(
            tokens
                .iter()
                .map(|token| token.position)
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );
    }

    #[test]
    fn output_shape_matches_materialized_tokens() {
        let analyzer = analyzer();
        for input in [
            "",
            "知识 DB-Agent",
            "知，识 A B",
            "İSTANBUL_42 café 数据库系统",
            "a-a a_a 证据链",
        ] {
            let tokens = analyzer.analyze(input).unwrap();
            let shape = analyzer.analyze_output_shape(input).unwrap();
            assert_eq!(shape.token_count, tokens.len() as u64, "{input}");
            assert_eq!(
                shape.token_term_bytes,
                tokens
                    .iter()
                    .map(|token| token.term.len() as u64)
                    .sum::<u64>(),
                "{input}"
            );
            assert_eq!(
                shape.maximum_term_bytes,
                tokens
                    .iter()
                    .map(|token| token.term.len() as u64)
                    .max()
                    .unwrap_or(0),
                "{input}"
            );
            let distinct = tokens
                .iter()
                .map(|token| token.term.as_str())
                .collect::<BTreeSet<_>>();
            assert_eq!(
                shape.distinct_term_count_upper_bound,
                distinct.len() as u64,
                "{input}"
            );
            assert_eq!(
                shape.distinct_term_bytes_upper_bound,
                distinct.iter().map(|term| term.len() as u64).sum::<u64>(),
                "{input}"
            );
        }
    }

    #[test]
    fn distinct_shape_falls_back_to_token_bounds_after_the_fixed_cap() {
        let analyzer = analyzer();
        let mut input = String::new();
        for ordinal in 0..=DISTINCT_TRACKER_TERMS {
            input.push_str(&format!("t{ordinal:04} "));
        }
        input.push_str("t0000 t0000");
        let tokens = analyzer.analyze(&input).unwrap();
        let shape = analyzer.analyze_output_shape(&input).unwrap();
        assert_eq!(shape.token_count, tokens.len() as u64);
        assert_eq!(shape.distinct_term_count_upper_bound, shape.token_count);
        assert_eq!(
            shape.distinct_term_bytes_upper_bound,
            shape.token_term_bytes
        );
        assert_eq!(
            analyzer.output_shape_memory_bound().unwrap(),
            IndexMemoryEstimate::new(
                OUTPUT_SHAPE_BASE_MEMORY_BYTES + 2 * u64::from(DEFAULT_LIMITS.max_term_bytes),
                0,
            )
            .unwrap()
        );
    }

    #[test]
    fn memory_contract_covers_unicode_terms_and_is_input_monotonic() {
        let analyzer = analyzer();
        let small = analyzer.analyze_memory("a").unwrap();
        let input = "知识 Database-AGENT，证据链".repeat(64);
        let plan = analyzer.analyze_memory(&input).unwrap();
        let tokens = analyzer.analyze(&input).unwrap();
        let mut actual = MemoryEstimator::new();
        actual.add(512).unwrap();
        actual.add_vec_capacity(tokens.capacity(), 64).unwrap();
        for token in tokens {
            actual.add_string_capacity(token.term.capacity()).unwrap();
        }
        assert!(plan.retained_bytes >= actual.bytes());
        assert!(plan.peak_bytes >= plan.retained_bytes);
        assert!(plan.retained_bytes > small.retained_bytes);
        assert_eq!(
            analyzer.analyze_memory_bound(input.len() as u64).unwrap(),
            plan
        );
        let larger = analyzer
            .analyze_memory_bound(input.len() as u64 + 1)
            .unwrap();
        assert!(larger.peak_bytes >= plan.peak_bytes);
        assert!(larger.retained_bytes >= plan.retained_bytes);
    }

    #[test]
    fn token_count_never_exceeds_the_utf8_input_byte_bound() {
        let analyzer = analyzer();
        for input in [
            "",
            "a",
            "a b c d e",
            "知",
            "知识数据库证据链",
            "知，识；数。据",
            "知识 Database-AGENT_42，证据 chain",
        ] {
            assert!(analyzer.analyze(input).unwrap().len() <= input.len());
        }
        for length in 1..256 {
            let input = "知".repeat(length);
            assert!(analyzer.analyze(&input).unwrap().len() <= input.len());
        }
    }

    #[test]
    fn limits_fail_closed_and_digest_binds_limits() {
        let id = ProviderId::parse("unicode.cjk-latin").unwrap();
        let input_limited = UnicodeAnalyzer::new(
            id.clone(),
            AnalyzerLimits {
                max_input_bytes: 2,
                max_tokens: 10,
                max_term_bytes: 10,
            },
        )
        .unwrap();
        assert_eq!(
            input_limited.analyze("abc").unwrap_err().code,
            "ANALYZER_INPUT_LIMIT"
        );
        let token_limited = UnicodeAnalyzer::new(
            id.clone(),
            AnalyzerLimits {
                max_input_bytes: 100,
                max_tokens: 1,
                max_term_bytes: 10,
            },
        )
        .unwrap();
        assert_eq!(
            token_limited.analyze("知识").unwrap_err().code,
            "ANALYZER_TOKEN_LIMIT"
        );
        let term_limited = UnicodeAnalyzer::new(
            id.clone(),
            AnalyzerLimits {
                max_input_bytes: 100,
                max_tokens: 10,
                max_term_bytes: 2,
            },
        )
        .unwrap();
        assert_eq!(
            term_limited.analyze("abc").unwrap_err().code,
            "ANALYZER_TERM_LIMIT"
        );
        assert_ne!(analyzer().config_digest(), input_limited.config_digest());
    }
}
