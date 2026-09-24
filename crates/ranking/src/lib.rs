#![forbid(unsafe_code)]

//! Scale-independent, bounded rank fusion primitives.

use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RrfLimits {
    pub rank_constant: u32,
    pub maximum_channels: u16,
    pub maximum_items_per_channel: u32,
    pub maximum_unique_candidates: u32,
}

impl RrfLimits {
    pub fn validate(self) -> Result<Self> {
        if self.rank_constant == 0
            || self.maximum_channels == 0
            || self.maximum_items_per_channel == 0
            || self.maximum_unique_candidates == 0
        {
            return Err(contract("RRF limits must all be positive"));
        }
        Ok(self)
    }
}

impl Default for RrfLimits {
    fn default() -> Self {
        Self {
            rank_constant: 60,
            maximum_channels: 8,
            maximum_items_per_channel: 10_000,
            maximum_unique_candidates: 50_000,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RankedChannel<'a, K> {
    pub name: &'a str,
    pub weight: f32,
    /// Best item first. Raw channel scores are intentionally absent.
    pub items: &'a [K],
}

#[derive(Debug, Clone, PartialEq)]
pub struct RrfContribution {
    pub channel: String,
    pub rank: u32,
    pub score: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RrfResult<K> {
    pub id: K,
    pub score: f32,
    pub contributions: Vec<RrfContribution>,
}

pub fn reciprocal_rank_fusion<K: Ord + Clone>(
    channels: &[RankedChannel<'_, K>],
    limits: RrfLimits,
) -> Result<Vec<RrfResult<K>>> {
    let limits = limits.validate()?;
    if channels.is_empty() || channels.len() > usize::from(limits.maximum_channels) {
        return Err(contract("RRF channel count is outside its limit"));
    }
    let mut ordered = channels.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.name.cmp(right.name));
    if ordered.windows(2).any(|pair| pair[0].name == pair[1].name) {
        return Err(contract("RRF channel names must be unique"));
    }
    let mut accumulated = BTreeMap::<K, (f64, Vec<RrfContribution>)>::new();
    for channel in ordered {
        validate_channel(channel, limits)?;
        let mut seen = BTreeSet::new();
        for (offset, id) in channel.items.iter().enumerate() {
            if !seen.insert(id) {
                return Err(contract("an RRF channel contains a duplicate candidate"));
            }
            if !accumulated.contains_key(id)
                && accumulated.len() >= limits.maximum_unique_candidates as usize
            {
                return Err(contract("RRF unique candidate limit is exceeded"));
            }
            let rank = u32::try_from(offset)
                .ok()
                .and_then(|value| value.checked_add(1))
                .ok_or_else(|| contract("RRF rank overflows"))?;
            let denominator = limits
                .rank_constant
                .checked_add(rank)
                .ok_or_else(|| contract("RRF denominator overflows"))?;
            let contribution = f64::from(channel.weight) / f64::from(denominator);
            let entry = accumulated.entry(id.clone()).or_default();
            entry.0 += contribution;
            if !entry.0.is_finite() {
                return Err(contract("RRF accumulated score is non-finite"));
            }
            entry.1.push(RrfContribution {
                channel: channel.name.to_owned(),
                rank,
                score: finite_f32(contribution)?,
            });
        }
    }
    let mut results = accumulated
        .into_iter()
        .map(|(id, (score, contributions))| {
            Ok(RrfResult {
                id,
                score: finite_f32(score)?,
                contributions,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    results.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.id.cmp(&right.id))
    });
    Ok(results)
}

fn validate_channel<K>(channel: &RankedChannel<'_, K>, limits: RrfLimits) -> Result<()> {
    if channel.name.is_empty()
        || channel.name.len() > 128
        || channel.name.chars().any(char::is_control)
        || !channel.weight.is_finite()
        || channel.weight <= 0.0
        || channel.items.is_empty()
        || channel.items.len() > limits.maximum_items_per_channel as usize
    {
        return Err(contract(
            "RRF channel identity, weight or item count is invalid",
        ));
    }
    Ok(())
}

fn finite_f32(value: f64) -> Result<f32> {
    let value = value as f32;
    if value.is_finite() && value >= 0.0 {
        Ok(value)
    } else {
        Err(contract("RRF score is outside finite f32 range"))
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("RRF_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fusion_uses_only_rank_and_is_channel_order_independent() {
        let lexical = vec!["a", "b", "c"];
        let dense = vec!["b", "d", "a"];
        let left = reciprocal_rank_fusion(
            &[
                RankedChannel {
                    name: "lexical",
                    weight: 1.0,
                    items: &lexical,
                },
                RankedChannel {
                    name: "dense",
                    weight: 1.0,
                    items: &dense,
                },
            ],
            RrfLimits::default(),
        )
        .unwrap();
        let right = reciprocal_rank_fusion(
            &[
                RankedChannel {
                    name: "dense",
                    weight: 1.0,
                    items: &dense,
                },
                RankedChannel {
                    name: "lexical",
                    weight: 1.0,
                    items: &lexical,
                },
            ],
            RrfLimits::default(),
        )
        .unwrap();
        assert_eq!(left, right);
        assert_eq!(left[0].id, "b");
        assert_eq!(left[1].id, "a");
        assert_eq!(left[0].contributions[0].channel, "dense");
        assert_eq!(left[0].contributions[1].channel, "lexical");
    }

    #[test]
    fn duplicate_names_items_invalid_weights_and_limits_fail_closed() {
        let items = vec!["a", "a"];
        let channel = RankedChannel {
            name: "sparse",
            weight: 1.0,
            items: &items,
        };
        assert!(reciprocal_rank_fusion(&[channel], RrfLimits::default()).is_err());
        let unique = vec!["a"];
        let invalid = RankedChannel {
            name: "sparse",
            weight: f32::NAN,
            items: &unique,
        };
        assert!(reciprocal_rank_fusion(&[invalid], RrfLimits::default()).is_err());
        let duplicates = [
            RankedChannel {
                name: "same",
                weight: 1.0,
                items: &unique,
            },
            RankedChannel {
                name: "same",
                weight: 1.0,
                items: &unique,
            },
        ];
        assert!(reciprocal_rank_fusion(&duplicates, RrfLimits::default()).is_err());
    }

    #[test]
    fn weighted_score_has_a_stable_oracle() {
        let ids = vec![1_u64, 2];
        let result = reciprocal_rank_fusion(
            &[RankedChannel {
                name: "learned_sparse",
                weight: 2.0,
                items: &ids,
            }],
            RrfLimits::default(),
        )
        .unwrap();
        assert_eq!(result[0].score.to_bits(), (2.0_f32 / 61.0).to_bits());
        assert_eq!(result[1].score.to_bits(), (2.0_f32 / 62.0).to_bits());
    }
}
