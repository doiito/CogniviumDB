use cognivium_common::Result;

use crate::OperationCounts;
use crate::error::{invalid, limit};

pub const LATENCY_ALGORITHM: &str = "binary_significand_4_v1";
pub const LATENCY_BUCKETS: usize = 64 * 16;
pub const LATENCY_MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM: u32 = 62_500;
const MAX_WINDOW_SAMPLES: u64 = 10_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationLatencyClass {
    Query,
    Write,
    Maintenance,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatencyHistogram {
    count: u64,
    sum_ns: u64,
    minimum_ns: u64,
    maximum_ns: u64,
    buckets: Box<[u32; LATENCY_BUCKETS]>,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            count: 0,
            sum_ns: 0,
            minimum_ns: 0,
            maximum_ns: 0,
            buckets: Box::new([0; LATENCY_BUCKETS]),
        }
    }
}

// Only prepared and consumed within one exclusive recording operation. This
// token stays private so it cannot be stored, replayed, or applied after a write.
struct PreparedSample {
    index: usize,
    bucket: u32,
    count: u64,
    sum_ns: u64,
    minimum_ns: u64,
    maximum_ns: u64,
}

impl LatencyHistogram {
    pub fn record_ns(&mut self, elapsed_ns: u64) -> Result<()> {
        let prepared = self.prepare_record(elapsed_ns)?;
        self.apply_record(prepared);
        Ok(())
    }

    fn prepare_record(&self, elapsed_ns: u64) -> Result<PreparedSample> {
        let value = elapsed_ns.max(1);
        let index = bucket_index(value);
        let bucket = self.buckets[index]
            .checked_add(1)
            .ok_or_else(|| limit("soak latency bucket count overflows"))?;
        let count = self
            .count
            .checked_add(1)
            .ok_or_else(|| limit("soak latency sample count overflows"))?;
        if count > MAX_WINDOW_SAMPLES {
            return Err(limit("soak latency samples exceed the window bound"));
        }
        let sum_ns = self
            .sum_ns
            .checked_add(value)
            .ok_or_else(|| limit("soak latency sample sum overflows"))?;
        let (minimum_ns, maximum_ns) = if count == 1 {
            (value, value)
        } else {
            (self.minimum_ns.min(value), self.maximum_ns.max(value))
        };
        Ok(PreparedSample {
            index,
            bucket,
            count,
            sum_ns,
            minimum_ns,
            maximum_ns,
        })
    }

    fn apply_record(&mut self, prepared: PreparedSample) {
        self.buckets[prepared.index] = prepared.bucket;
        self.count = prepared.count;
        self.sum_ns = prepared.sum_ns;
        self.minimum_ns = prepared.minimum_ns;
        self.maximum_ns = prepared.maximum_ns;
    }

    pub const fn count(&self) -> u64 {
        self.count
    }

    pub const fn sum_ns(&self) -> u64 {
        self.sum_ns
    }

    pub const fn minimum_ns(&self) -> u64 {
        self.minimum_ns
    }

    pub const fn maximum_ns(&self) -> u64 {
        self.maximum_ns
    }

    pub fn buckets(&self) -> &[u32; LATENCY_BUCKETS] {
        &self.buckets
    }

    pub fn validate(&self) -> Result<()> {
        if self.count == 0 {
            if self.sum_ns != 0
                || self.minimum_ns != 0
                || self.maximum_ns != 0
                || self.buckets.iter().any(|value| *value != 0)
            {
                return Err(invalid("empty soak latency histogram is noncanonical"));
            }
            return Ok(());
        }
        if self.count > MAX_WINDOW_SAMPLES
            || self.minimum_ns == 0
            || self.maximum_ns < self.minimum_ns
        {
            return Err(invalid("soak latency histogram summary is invalid"));
        }
        let mut bucket_count = 0_u64;
        let mut bucket_minimum_sum = 0_u128;
        let mut bucket_maximum_sum = 0_u128;
        let mut first = None;
        let mut last = None;
        for (index, value) in self.buckets.iter().copied().enumerate() {
            bucket_count = bucket_count
                .checked_add(u64::from(value))
                .ok_or_else(|| limit("soak latency bucket total overflows"))?;
            if value != 0 {
                if !bucket_is_reachable(index) {
                    return Err(invalid("soak latency histogram uses an unreachable bucket"));
                }
                first.get_or_insert(index);
                last = Some(index);
                bucket_minimum_sum = bucket_minimum_sum
                    .checked_add(u128::from(value) * u128::from(bucket_lower(index)))
                    .ok_or_else(|| limit("soak latency bucket minimum sum overflows"))?;
                bucket_maximum_sum = bucket_maximum_sum
                    .checked_add(u128::from(value) * u128::from(bucket_upper(index)))
                    .ok_or_else(|| limit("soak latency bucket maximum sum overflows"))?;
            }
        }
        let expected_first = bucket_index(self.minimum_ns);
        let expected_last = bucket_index(self.maximum_ns);
        if bucket_count != self.count
            || first != Some(expected_first)
            || last != Some(expected_last)
        {
            return Err(invalid("soak latency histogram buckets are inconsistent"));
        }
        let (feasible_minimum_sum, feasible_maximum_sum) = if expected_first == expected_last {
            if self.count == 1 {
                if self.minimum_ns != self.maximum_ns {
                    return Err(invalid("single soak latency sample has two endpoints"));
                }
                (u128::from(self.minimum_ns), u128::from(self.minimum_ns))
            } else if self.minimum_ns == self.maximum_ns {
                let exact = u128::from(self.count) * u128::from(self.minimum_ns);
                (exact, exact)
            } else {
                endpoint_adjusted_sums(
                    bucket_minimum_sum,
                    bucket_maximum_sum,
                    [bucket_lower(expected_first), bucket_lower(expected_last)],
                    [bucket_upper(expected_first), bucket_upper(expected_last)],
                    self.minimum_ns,
                    self.maximum_ns,
                )?
            }
        } else {
            endpoint_adjusted_sums(
                bucket_minimum_sum,
                bucket_maximum_sum,
                [bucket_lower(expected_first), bucket_lower(expected_last)],
                [bucket_upper(expected_first), bucket_upper(expected_last)],
                self.minimum_ns,
                self.maximum_ns,
            )?
        };
        if !(feasible_minimum_sum..=feasible_maximum_sum).contains(&u128::from(self.sum_ns)) {
            return Err(invalid(
                "soak latency histogram sum cannot contain its endpoints",
            ));
        }
        Ok(())
    }

    pub(crate) fn from_wire(
        count: u64,
        sum_ns: u64,
        minimum_ns: u64,
        maximum_ns: u64,
        buckets: Box<[u32; LATENCY_BUCKETS]>,
    ) -> Result<Self> {
        let value = Self {
            count,
            sum_ns,
            minimum_ns,
            maximum_ns,
            buckets,
        };
        value.validate()?;
        Ok(value)
    }
}

fn endpoint_adjusted_sums(
    minimum_sum: u128,
    maximum_sum: u128,
    lower: [u64; 2],
    upper: [u64; 2],
    minimum_ns: u64,
    maximum_ns: u64,
) -> Result<(u128, u128)> {
    let endpoints = u128::from(minimum_ns) + u128::from(maximum_ns);
    let feasible_minimum = minimum_sum
        .checked_sub(u128::from(lower[0]) + u128::from(lower[1]))
        .and_then(|value| value.checked_add(endpoints))
        .ok_or_else(|| invalid("soak latency minimum endpoint sum is invalid"))?;
    let feasible_maximum = maximum_sum
        .checked_sub(u128::from(upper[0]) + u128::from(upper[1]))
        .and_then(|value| value.checked_add(endpoints))
        .ok_or_else(|| invalid("soak latency maximum endpoint sum is invalid"))?;
    Ok((feasible_minimum, feasible_maximum))
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OperationLatencySet {
    query: LatencyHistogram,
    write: LatencyHistogram,
    maintenance: LatencyHistogram,
}

impl OperationLatencySet {
    pub fn record_ns(&mut self, class: OperationLatencyClass, elapsed_ns: u64) -> Result<()> {
        self.histogram_mut(class).record_ns(elapsed_ns)
    }

    /// Records two distinct logical operation classes, or leaves both unchanged.
    /// Successful recording uses constant work and no additional heap allocation.
    /// Durations may overlap; their sums are not a wall-time or CPU-time total.
    pub fn record_pair_ns(
        &mut self,
        first_class: OperationLatencyClass,
        first_ns: u64,
        second_class: OperationLatencyClass,
        second_ns: u64,
    ) -> Result<()> {
        if first_class == second_class {
            return Err(invalid(
                "soak latency pair requires distinct operation classes",
            ));
        }
        let first = self.histogram(first_class).prepare_record(first_ns)?;
        let second = self.histogram(second_class).prepare_record(second_ns)?;
        // Distinct histograms and the exclusive borrow keep both preparations
        // valid. Every fallible check is complete before either update is applied.
        self.histogram_mut(first_class).apply_record(first);
        self.histogram_mut(second_class).apply_record(second);
        Ok(())
    }

    pub const fn query(&self) -> &LatencyHistogram {
        &self.query
    }

    pub const fn write(&self) -> &LatencyHistogram {
        &self.write
    }

    pub const fn maintenance(&self) -> &LatencyHistogram {
        &self.maintenance
    }

    pub fn validate_against(&self, operations: OperationCounts) -> Result<()> {
        self.query.validate()?;
        self.write.validate()?;
        self.maintenance.validate()?;
        let expected = OperationLatencyCounts::from_operations(operations)?;
        if self.counts() != expected {
            return Err(invalid(
                "soak latency sample counts disagree with operation counts",
            ));
        }
        Ok(())
    }

    pub fn validate_maximum(&self, maximum_ns: u64) -> Result<()> {
        if maximum_ns == 0
            || [self.query(), self.write(), self.maintenance()]
                .into_iter()
                .any(|histogram| histogram.maximum_ns() > maximum_ns)
        {
            return Err(invalid("soak latency exceeds the window duration bound"));
        }
        Ok(())
    }

    pub(crate) fn from_wire(
        query: LatencyHistogram,
        write: LatencyHistogram,
        maintenance: LatencyHistogram,
    ) -> Self {
        Self {
            query,
            write,
            maintenance,
        }
    }

    pub(crate) const fn counts(&self) -> OperationLatencyCounts {
        OperationLatencyCounts {
            query: self.query.count(),
            write: self.write.count(),
            maintenance: self.maintenance.count(),
        }
    }

    fn histogram(&self, class: OperationLatencyClass) -> &LatencyHistogram {
        match class {
            OperationLatencyClass::Query => &self.query,
            OperationLatencyClass::Write => &self.write,
            OperationLatencyClass::Maintenance => &self.maintenance,
        }
    }

    fn histogram_mut(&mut self, class: OperationLatencyClass) -> &mut LatencyHistogram {
        match class {
            OperationLatencyClass::Query => &mut self.query,
            OperationLatencyClass::Write => &mut self.write,
            OperationLatencyClass::Maintenance => &mut self.maintenance,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationLatencyCounts {
    pub(crate) query: u64,
    pub(crate) write: u64,
    pub(crate) maintenance: u64,
}

impl OperationLatencyCounts {
    pub(crate) fn from_operations(value: OperationCounts) -> Result<Self> {
        let query = value
            .query
            .checked_add(value.historical_query)
            .and_then(|count| count.checked_add(value.graph_query))
            .ok_or_else(|| limit("soak query latency sample count overflows"))?;
        let write = value
            .ingest
            .checked_add(value.memory_operation)
            .ok_or_else(|| limit("soak write latency sample count overflows"))?;
        let maintenance = [
            value.checkpoint,
            value.verify,
            value.backup,
            value.restore,
            value.index_operation,
            value.fault_recovery,
        ]
        .into_iter()
        .try_fold(0_u64, |total, count| total.checked_add(count))
        .ok_or_else(|| limit("soak maintenance latency sample count overflows"))?;
        Ok(Self {
            query,
            write,
            maintenance,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LatencyDistribution {
    pub(crate) count: u64,
    pub(crate) sum_ns: u64,
    pub(crate) minimum_ns: u64,
    pub(crate) maximum_ns: u64,
    pub(crate) p50_upper_ns: u64,
    pub(crate) p95_upper_ns: u64,
    pub(crate) p99_upper_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OperationLatencyDistributions {
    pub(crate) query: Option<LatencyDistribution>,
    pub(crate) write: Option<LatencyDistribution>,
    pub(crate) maintenance: Option<LatencyDistribution>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MergedLatencyHistogram {
    count: u64,
    sum_ns: u64,
    minimum_ns: u64,
    maximum_ns: u64,
    buckets: Box<[u64; LATENCY_BUCKETS]>,
}

impl Default for MergedLatencyHistogram {
    fn default() -> Self {
        Self {
            count: 0,
            sum_ns: 0,
            minimum_ns: 0,
            maximum_ns: 0,
            buckets: Box::new([0; LATENCY_BUCKETS]),
        }
    }
}

impl MergedLatencyHistogram {
    fn merge(&mut self, value: &LatencyHistogram) -> Result<()> {
        value.validate()?;
        if value.count == 0 {
            return Ok(());
        }
        let count = self
            .count
            .checked_add(value.count)
            .ok_or_else(|| limit("soak merged latency count overflows"))?;
        let sum_ns = self
            .sum_ns
            .checked_add(value.sum_ns)
            .ok_or_else(|| limit("soak merged latency sum overflows"))?;
        for (total, additional) in self.buckets.iter().zip(value.buckets.iter()) {
            total
                .checked_add(u64::from(*additional))
                .ok_or_else(|| limit("soak merged latency bucket overflows"))?;
        }
        let (minimum_ns, maximum_ns) = if self.minimum_ns == 0 {
            (value.minimum_ns, value.maximum_ns)
        } else {
            (
                self.minimum_ns.min(value.minimum_ns),
                self.maximum_ns.max(value.maximum_ns),
            )
        };

        self.count = count;
        self.sum_ns = sum_ns;
        self.minimum_ns = minimum_ns;
        self.maximum_ns = maximum_ns;
        for (total, additional) in self.buckets.iter_mut().zip(value.buckets.iter()) {
            *total += u64::from(*additional);
        }
        Ok(())
    }

    fn finish(self) -> Result<Option<LatencyDistribution>> {
        if self.count == 0 {
            return Ok(None);
        }
        let percentile = |percent: u64| -> Result<u64> {
            let target =
                u64::try_from((u128::from(self.count) * u128::from(percent)).div_ceil(100))
                    .map_err(|_| limit("soak latency percentile rank overflows"))?;
            let mut seen = 0_u64;
            for (index, count) in self.buckets.iter().copied().enumerate() {
                seen = seen
                    .checked_add(count)
                    .ok_or_else(|| limit("soak latency percentile count overflows"))?;
                if seen >= target {
                    return Ok(bucket_upper(index).min(self.maximum_ns));
                }
            }
            Err(invalid("soak merged latency histogram is inconsistent"))
        };
        Ok(Some(LatencyDistribution {
            count: self.count,
            sum_ns: self.sum_ns,
            minimum_ns: self.minimum_ns,
            maximum_ns: self.maximum_ns,
            p50_upper_ns: percentile(50)?.max(self.minimum_ns),
            p95_upper_ns: percentile(95)?.max(self.minimum_ns),
            p99_upper_ns: percentile(99)?.max(self.minimum_ns),
        }))
    }
}

#[derive(Debug, Default)]
pub(crate) struct OperationLatencyAccumulator {
    query: MergedLatencyHistogram,
    write: MergedLatencyHistogram,
    maintenance: MergedLatencyHistogram,
}

impl OperationLatencyAccumulator {
    pub(crate) fn merge(&mut self, value: &OperationLatencySet) -> Result<()> {
        self.query.merge(value.query())?;
        self.write.merge(value.write())?;
        self.maintenance.merge(value.maintenance())?;
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<OperationLatencyDistributions> {
        Ok(OperationLatencyDistributions {
            query: self.query.finish()?,
            write: self.write.finish()?,
            maintenance: self.maintenance.finish()?,
        })
    }
}

pub(crate) fn bucket_index(value: u64) -> usize {
    debug_assert_ne!(value, 0);
    let exponent = 63_u32 - value.leading_zeros();
    let normalized = if exponent >= 4 {
        value >> (exponent - 4)
    } else {
        value << (4 - exponent)
    };
    let sub = usize::try_from(normalized - 16).expect("normalized four-bit significand");
    usize::try_from(exponent).expect("u64 exponent") * 16 + sub
}

fn bucket_upper(index: usize) -> u64 {
    let exponent = index / 16;
    let significand = 16_u128 + (index % 16) as u128;
    if exponent < 4 {
        return (significand >> (4 - exponent)) as u64;
    }
    let exclusive = (significand + 1) << (exponent - 4);
    exclusive.saturating_sub(1).min(u128::from(u64::MAX)) as u64
}

fn bucket_lower(index: usize) -> u64 {
    let exponent = index / 16;
    let significand = 16_u128 + (index % 16) as u128;
    if exponent < 4 {
        return (significand >> (4 - exponent)) as u64;
    }
    (significand << (exponent - 4)) as u64
}

fn bucket_is_reachable(index: usize) -> bool {
    let exponent = index / 16;
    exponent >= 4 || (index % 16).is_multiple_of(1 << (4 - exponent))
}

#[cfg(test)]
#[path = "latency_pair_tests.rs"]
mod pair_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_cover_boundaries_and_percentiles_are_upper_bounds() {
        let values = [1, 2, 3, 15, 16, 17, 31, 32, 33, 1_u64 << 60];
        let mut histogram = LatencyHistogram::default();
        for value in values {
            histogram.record_ns(value).unwrap();
            let index = bucket_index(value);
            assert!(bucket_upper(index) >= value);
        }
        histogram.validate().unwrap();
        let mut merged = MergedLatencyHistogram::default();
        merged.merge(&histogram).unwrap();
        let distribution = merged.finish().unwrap().unwrap();
        assert_eq!(distribution.count, values.len() as u64);
        assert_eq!(distribution.minimum_ns, 1);
        assert_eq!(distribution.maximum_ns, 1_u64 << 60);
        assert!(distribution.p50_upper_ns >= values[4]);
        assert!(distribution.p95_upper_ns >= values[9]);
        assert_eq!(bucket_upper(bucket_index(u64::MAX)), u64::MAX);
    }

    #[test]
    fn operation_mapping_excludes_process_restart() {
        let counts = OperationCounts {
            ingest: 2,
            query: 3,
            historical_query: 1,
            graph_query: 2,
            memory_operation: 4,
            checkpoint: 1,
            verify: 1,
            backup: 1,
            restore: 1,
            index_operation: 1,
            process_restart: 9,
            fault_recovery: 1,
        };
        let expected = OperationLatencyCounts::from_operations(counts).unwrap();
        assert_eq!(expected.query, 6);
        assert_eq!(expected.write, 6);
        assert_eq!(expected.maintenance, 6);
    }

    #[test]
    fn split_merge_matches_a_sorted_integer_oracle() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut samples = Vec::with_capacity(4_096);
        let mut merged = MergedLatencyHistogram::default();
        for _ in 0..16 {
            let mut part = LatencyHistogram::default();
            for _ in 0..256 {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let value = 1 + (state >> 8) % 10_000_000_000;
                samples.push(value);
                part.record_ns(value).unwrap();
            }
            merged.merge(&part).unwrap();
        }
        samples.sort_unstable();
        let distribution = merged.finish().unwrap().unwrap();
        assert_eq!(distribution.count, samples.len() as u64);
        assert_eq!(distribution.sum_ns, samples.iter().sum::<u64>());
        assert_eq!(distribution.minimum_ns, samples[0]);
        assert_eq!(distribution.maximum_ns, samples[samples.len() - 1]);
        for (percent, observed) in [
            (50_usize, distribution.p50_upper_ns),
            (95, distribution.p95_upper_ns),
            (99, distribution.p99_upper_ns),
        ] {
            let rank = (samples.len() * percent).div_ceil(100);
            let exact = samples[rank - 1];
            assert!(observed >= exact);
            assert!(
                u128::from(observed - exact) * 1_000_000
                    <= u128::from(exact) * u128::from(LATENCY_MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM)
            );
        }
    }

    #[test]
    fn zero_and_inconsistent_histograms_are_canonical_or_rejected() {
        let mut normalized = LatencyHistogram::default();
        normalized.record_ns(0).unwrap();
        assert_eq!(normalized.minimum_ns(), 1);
        assert_eq!(normalized.maximum_ns(), 1);

        let empty = LatencyHistogram {
            sum_ns: 1,
            ..LatencyHistogram::default()
        };
        assert_eq!(empty.validate().unwrap_err().code, "SOAK_INVALID");

        let mut wrong_count = normalized.clone();
        wrong_count.count += 1;
        assert_eq!(wrong_count.validate().unwrap_err().code, "SOAK_INVALID");

        let mut wrong_minimum = normalized;
        wrong_minimum.minimum_ns = 2;
        assert_eq!(wrong_minimum.validate().unwrap_err().code, "SOAK_INVALID");

        let mut unreachable = Box::new([0_u32; LATENCY_BUCKETS]);
        unreachable[1] = 1;
        assert_eq!(
            LatencyHistogram::from_wire(1, 1, 1, 1, unreachable)
                .unwrap_err()
                .code,
            "SOAK_INVALID"
        );

        let mut over_window_bound = Box::new([0_u32; LATENCY_BUCKETS]);
        over_window_bound[bucket_index(1)] = 10_000_001;
        assert_eq!(
            LatencyHistogram::from_wire(10_000_001, 10_000_001, 1, 1, over_window_bound,)
                .unwrap_err()
                .code,
            "SOAK_INVALID"
        );

        let mut one_sample_two_endpoints = Box::new([0_u32; LATENCY_BUCKETS]);
        one_sample_two_endpoints[bucket_index(32)] = 1;
        assert_eq!(
            LatencyHistogram::from_wire(1, 32, 32, 33, one_sample_two_endpoints)
                .unwrap_err()
                .code,
            "SOAK_INVALID"
        );

        let mut missing_maximum = Box::new([0_u32; LATENCY_BUCKETS]);
        missing_maximum[bucket_index(32)] = 2;
        assert_eq!(
            LatencyHistogram::from_wire(2, 64, 32, 33, missing_maximum.clone())
                .unwrap_err()
                .code,
            "SOAK_INVALID"
        );
        LatencyHistogram::from_wire(2, 65, 32, 33, missing_maximum).unwrap();
    }

    #[test]
    fn record_and_merge_overflow_leave_histograms_unchanged() {
        let mut maximum = Box::new([0_u32; LATENCY_BUCKETS]);
        maximum[bucket_index(u64::MAX)] = 1;
        let maximum =
            LatencyHistogram::from_wire(1, u64::MAX, u64::MAX, u64::MAX, maximum).unwrap();
        let mut one = LatencyHistogram::default();
        one.record_ns(1).unwrap();

        let mut sum_overflow = MergedLatencyHistogram::default();
        sum_overflow.merge(&maximum).unwrap();
        let original = sum_overflow.clone();
        assert_eq!(sum_overflow.merge(&one).unwrap_err().code, "SOAK_LIMIT");
        assert_eq!(sum_overflow, original);

        let mut count_overflow = MergedLatencyHistogram {
            count: u64::MAX,
            ..MergedLatencyHistogram::default()
        };
        let original = count_overflow.clone();
        assert_eq!(count_overflow.merge(&one).unwrap_err().code, "SOAK_LIMIT");
        assert_eq!(count_overflow, original);

        let mut bucket_overflow = MergedLatencyHistogram::default();
        bucket_overflow.buckets[bucket_index(1)] = u64::MAX;
        let original = bucket_overflow.clone();
        assert_eq!(bucket_overflow.merge(&one).unwrap_err().code, "SOAK_LIMIT");
        assert_eq!(bucket_overflow, original);

        let mut record_overflow = maximum;
        let original = record_overflow.clone();
        assert_eq!(record_overflow.record_ns(1).unwrap_err().code, "SOAK_LIMIT");
        assert_eq!(record_overflow, original);
    }
}
