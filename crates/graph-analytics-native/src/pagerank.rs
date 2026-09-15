use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{GraphProjection, PageRankConfig, Score, SeedWeight};

use crate::util::ordinal;

pub(crate) fn validate_config(config: &PageRankConfig) -> Result<()> {
    if !config.damping.is_finite()
        || !(0.0..1.0).contains(&config.damping)
        || !config.tolerance.is_finite()
        || config.tolerance <= 0.0
        || config.max_iterations == 0
        || config.max_iterations > 100_000
    {
        return Err(StableError::new(
            "INVALID_GRAPH_ANALYTICS_REQUEST",
            "PageRank configuration is outside allowed bounds",
        ));
    }
    Ok(())
}

pub(crate) fn page_rank(
    graph: &GraphProjection,
    config: &PageRankConfig,
    seeds: Option<&[SeedWeight]>,
    budget: &mut ResourceBudget,
) -> Result<(Vec<Score>, u32)> {
    let count = graph.vertex_count();
    budget.consume_candidates(count)?;
    if count == 0 {
        return Ok((Vec::new(), 0));
    }
    let restart = restart_vector(count, seeds)?;
    let mut rank = restart.clone();
    let mut next = vec![0.0_f64; count];
    for iteration in 0..config.max_iterations {
        budget.check_deadline()?;
        let mut dangling = 0.0;
        for (source, value) in rank.iter().copied().enumerate() {
            let outgoing = graph.outgoing(ordinal(source)?)?;
            if outgoing.is_empty() {
                dangling += value;
            } else {
                let contribution = config.damping * value / outgoing.len() as f64;
                for destination in outgoing {
                    next[*destination as usize] += contribution;
                }
            }
        }
        let restart_mass = (1.0 - config.damping) + config.damping * dangling;
        let mut residual = 0.0;
        for index in 0..count {
            next[index] += restart_mass * restart[index];
            if !next[index].is_finite() {
                return Err(numeric("PageRank produced a non-finite score"));
            }
            residual += (next[index] - rank[index]).abs();
        }
        std::mem::swap(&mut rank, &mut next);
        next.fill(0.0);
        if residual <= config.tolerance {
            return Ok((scores(rank)?, iteration.saturating_add(1)));
        }
    }
    Err(StableError::new(
        "GRAPH_ANALYTICS_NOT_CONVERGED",
        "PageRank did not converge within max_iterations",
    ))
}

fn restart_vector(count: usize, seeds: Option<&[SeedWeight]>) -> Result<Vec<f64>> {
    if let Some(seeds) = seeds {
        let mut restart = vec![0.0_f64; count];
        let mut total = 0.0;
        for seed in seeds {
            let slot = restart.get_mut(seed.ordinal as usize).ok_or_else(|| {
                StableError::new(
                    "INVALID_GRAPH_ANALYTICS_REQUEST",
                    "PPR seed ordinal is outside the graph",
                )
            })?;
            *slot += seed.weight;
            total += seed.weight;
        }
        if !total.is_finite() || total <= 0.0 {
            return Err(numeric("PPR seed weight total is invalid"));
        }
        for value in &mut restart {
            *value /= total;
        }
        Ok(restart)
    } else {
        Ok(vec![1.0 / count as f64; count])
    }
}

fn scores(values: Vec<f64>) -> Result<Vec<Score>> {
    values
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            Ok(Score {
                ordinal: ordinal(index)?,
                value,
            })
        })
        .collect()
}

fn numeric(message: &str) -> StableError {
    StableError::new("GRAPH_ANALYTICS_NUMERIC", message)
}
