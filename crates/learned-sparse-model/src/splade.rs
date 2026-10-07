use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::sparse::SparseEntry;

const MAXIMUM_VOCABULARY_SIZE: u32 = 4_194_304;

#[cfg(test)]
mod kernel_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpladePostprocessPlan {
    pub token_count: u32,
    pub vocabulary_size: u32,
    pub maximum_non_zero: u32,
}

impl SpladePostprocessPlan {
    pub fn validate(self) -> Result<Self> {
        if self.token_count == 0
            || self.vocabulary_size == 0
            || self.vocabulary_size > MAXIMUM_VOCABULARY_SIZE
            || self.maximum_non_zero == 0
            || self.maximum_non_zero > self.vocabulary_size
        {
            return Err(postprocess_error("SPLADE postprocess plan is invalid"));
        }
        self.logit_count()?;
        self.maximum_memory_bytes()?;
        Ok(self)
    }

    pub fn logit_count(self) -> Result<usize> {
        let count = u64::from(self.token_count)
            .checked_mul(u64::from(self.vocabulary_size))
            .ok_or_else(|| postprocess_error("SPLADE logit shape overflow"))?;
        usize::try_from(count)
            .map_err(|_| postprocess_error("SPLADE logits exceed this architecture"))
    }

    /// Conservative owned memory for the pooled vocabulary vector and the
    /// final sparse entries. Input logits and attention mask remain caller-owned.
    pub fn maximum_memory_bytes(self) -> Result<u64> {
        let allocation_overhead = (8 * std::mem::size_of::<usize>()) as u64;
        u64::from(self.vocabulary_size)
            .checked_mul(std::mem::size_of::<f32>() as u64)
            .and_then(|bytes| {
                u64::from(self.maximum_non_zero)
                    .checked_mul(std::mem::size_of::<SparseEntry>() as u64)
                    .and_then(|output| bytes.checked_add(output))
            })
            .and_then(|bytes| bytes.checked_add(allocation_overhead))
            .ok_or_else(|| postprocess_error("SPLADE postprocess memory size overflow"))
    }
}

/// Applies the SPLADE document/query output transform in safe Rust:
/// `max_token(log1p(relu(logit)) * attention_mask)`.
///
/// The ONNX output is row-major `[token, vocabulary]`. All logits, including
/// masked padding rows, must be finite so a broken runtime cannot be hidden by
/// the mask. The returned entries are strictly ordered by vocabulary ordinal.
pub fn splade_max_log1p_relu(
    logits: &[f32],
    attention_mask: &[u8],
    plan: SpladePostprocessPlan,
    budget: &mut ResourceBudget,
) -> Result<Vec<SparseEntry>> {
    let plan = plan.validate()?;
    budget.check_deadline()?;
    let token_count = usize::try_from(plan.token_count)
        .map_err(|_| postprocess_error("SPLADE token count exceeds this architecture"))?;
    let vocabulary_size = usize::try_from(plan.vocabulary_size)
        .map_err(|_| postprocess_error("SPLADE vocabulary exceeds this architecture"))?;
    if logits.len() != plan.logit_count()? || attention_mask.len() != token_count {
        return Err(postprocess_error(
            "SPLADE logits or attention mask shape does not match the plan",
        ));
    }
    if attention_mask.iter().any(|value| !matches!(value, 0 | 1)) {
        return Err(postprocess_error(
            "SPLADE attention mask must contain only zero or one",
        ));
    }

    let mut pooled = vec![0.0_f32; vocabulary_size];
    for (token, &mask) in attention_mask.iter().enumerate() {
        budget.check_deadline()?;
        let start = token
            .checked_mul(vocabulary_size)
            .ok_or_else(|| postprocess_error("SPLADE row offset overflow"))?;
        let row = &logits[start..start + vocabulary_size];
        for (&logit, maximum) in row.iter().zip(&mut pooled) {
            if !logit.is_finite() {
                return Err(postprocess_error("SPLADE logits must be finite"));
            }
            // log1p(relu(x)) is monotone for finite x. Pool raw positive logits
            // first, then transform only the final nonzero vocabulary entries.
            if mask == 1 && logit > *maximum {
                *maximum = logit;
            }
        }
    }

    let non_zero = pooled.iter().filter(|weight| **weight > 0.0).count();
    if non_zero > usize::try_from(plan.maximum_non_zero).unwrap_or(usize::MAX) {
        return Err(postprocess_error(
            "SPLADE output exceeds the configured non-zero limit",
        ));
    }
    budget.consume_candidates(non_zero)?;
    let mut entries = Vec::with_capacity(non_zero);
    for (term_id, weight) in pooled.into_iter().enumerate() {
        if term_id.is_multiple_of(1_024) {
            budget.check_deadline()?;
        }
        if weight > 0.0 {
            entries.push(SparseEntry {
                term_id: u32::try_from(term_id)
                    .map_err(|_| postprocess_error("SPLADE term ordinal overflow"))?,
                weight: weight.ln_1p(),
            });
        }
    }
    budget.check_deadline()?;
    Ok(entries)
}

fn postprocess_error(message: impl Into<String>) -> StableError {
    StableError::new("SPLADE_POSTPROCESS", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::*;

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(1)))
    }

    #[test]
    fn fixed_oracle_matches_relu_log1p_and_token_max_pooling() {
        let plan = SpladePostprocessPlan {
            token_count: 2,
            vocabulary_size: 4,
            maximum_non_zero: 4,
        };
        let logits = [-1.0, 0.0, 1.0, 3.0, 2.0, 0.5, 0.0, -2.0];
        let mut budget = budget(4);
        let output = splade_max_log1p_relu(&logits, &[1, 1], plan, &mut budget).unwrap();
        let expected = [
            (0, 1.098_612_3_f32),
            (1, 0.405_465_1_f32),
            (2, std::f32::consts::LN_2),
            (3, 1.386_294_4_f32),
        ];
        assert_eq!(output.len(), expected.len());
        for (actual, (term_id, weight)) in output.iter().zip(expected) {
            assert_eq!(actual.term_id, term_id);
            assert!((actual.weight - weight).abs() <= 2.0e-7);
        }
        assert_eq!(budget.remaining_candidates(), 0);
    }

    #[test]
    fn mask_removes_padding_before_max_pooling() {
        let plan = SpladePostprocessPlan {
            token_count: 2,
            vocabulary_size: 4,
            maximum_non_zero: 4,
        };
        let logits = [-1.0, 0.0, 1.0, 3.0, 100.0, 100.0, 100.0, 100.0];
        let output = splade_max_log1p_relu(&logits, &[1, 0], plan, &mut budget(2)).unwrap();
        assert_eq!(
            output.iter().map(|entry| entry.term_id).collect::<Vec<_>>(),
            vec![2, 3]
        );
    }

    #[test]
    fn rejects_bad_shape_mask_non_finite_cap_and_budget() {
        let plan = SpladePostprocessPlan {
            token_count: 1,
            vocabulary_size: 2,
            maximum_non_zero: 1,
        };
        assert!(splade_max_log1p_relu(&[1.0], &[1], plan, &mut budget(1)).is_err());
        assert!(splade_max_log1p_relu(&[1.0, 2.0], &[2], plan, &mut budget(1)).is_err());
        assert!(splade_max_log1p_relu(&[f32::NAN, 0.0], &[0], plan, &mut budget(1)).is_err());
        assert!(splade_max_log1p_relu(&[1.0, 2.0], &[1], plan, &mut budget(2)).is_err());

        let two = SpladePostprocessPlan {
            maximum_non_zero: 2,
            ..plan
        };
        assert_eq!(
            splade_max_log1p_relu(&[1.0, 2.0], &[1], two, &mut budget(1))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
    }

    #[test]
    fn plan_reports_checked_memory_bound() {
        let plan = SpladePostprocessPlan {
            token_count: 512,
            vocabulary_size: 30_522,
            maximum_non_zero: 2_048,
        };
        assert_eq!(plan.logit_count().unwrap(), 15_627_264);
        assert_eq!(plan.maximum_memory_bytes().unwrap(), 138_536);
        assert!(
            SpladePostprocessPlan {
                vocabulary_size: MAXIMUM_VOCABULARY_SIZE + 1,
                ..plan
            }
            .validate()
            .is_err()
        );
    }
}
