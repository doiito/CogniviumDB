//! Bounded closed-interval overlap; endpoints are borrowed, not copied keys.
use crate::{Result, StableError};

#[derive(Debug)]
pub struct PeakOverlap<'a, T: ?Sized> {
    pub peak: usize,
    pub ranges: usize,
    pub witness: Option<&'a T>,
}

pub fn peak_overlap<'a, T: Ord + ?Sized + 'a>(
    ranges: impl IntoIterator<Item = (&'a T, &'a T)>,
    maximum_ranges: usize,
) -> Result<PeakOverlap<'a, T>> {
    let ranges = ranges.into_iter();
    let bound = maximum_ranges
        .checked_mul(2)
        .and_then(|n| n.checked_mul(std::mem::size_of::<(&T, bool)>()))
        .filter(|n| *n <= isize::MAX as usize)
        .ok_or_else(|| limit("closed range event bound exceeds address space"))?;
    let capacity = ranges
        .size_hint()
        .1
        .unwrap_or(maximum_ranges)
        .min(maximum_ranges)
        * 2;
    let mut events = Vec::new();
    events
        .try_reserve_exact(capacity)
        .map_err(|_| limit("closed range allocation failed"))?;
    debug_assert!(events.capacity() * std::mem::size_of::<(&T, bool)>() <= bound);
    let mut count = 0usize;
    for (start, end) in ranges {
        if count == maximum_ranges {
            return Err(limit("closed range count exceeds its bound"));
        }
        if start > end {
            return Err(StableError::new(
                "INVALID_CLOSED_RANGE",
                "range start follows end",
            ));
        }
        // Unknown size iterators are preallocated to the declared bound.
        if events.len() + 2 > events.capacity() {
            events
                .try_reserve_exact(2)
                .map_err(|_| limit("closed range allocation failed"))?;
        }
        events.push((start, false));
        events.push((end, true));
        count += 1;
    }
    events.sort_unstable_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(&b.1)));
    let mut result = PeakOverlap {
        peak: 0,
        ranges: count,
        witness: None,
    };
    let mut active = 0usize;
    for (point, end) in events {
        if end {
            active -= 1;
        } else {
            active += 1;
            if active > result.peak {
                result.peak = active;
                result.witness = Some(point);
            }
        }
    }
    debug_assert_eq!(active, 0);
    Ok(result)
}

fn limit(message: &'static str) -> StableError {
    StableError::new("CLOSED_RANGE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn closed_boundaries_empty_unicode_and_invalid_bounds() {
        assert_eq!(peak_overlap::<str>([], 0).unwrap().peak, 0);
        let ranges = [("a", "z"), ("z", "z"), ("z", "键"), ("键", "键")];
        let result = peak_overlap(ranges, 4).unwrap();
        assert_eq!(
            (result.peak, result.witness, result.ranges),
            (3, Some("z"), 4)
        );
        assert!(peak_overlap(ranges, 3).is_err());
        assert!(peak_overlap([("z", "a")], 1).is_err());
        assert!(peak_overlap::<str>([], usize::MAX).is_err());
    }

    #[test]
    fn randomized_intervals_match_every_discrete_point_oracle() {
        let mut seed = 0x184aa929c62ab83u64;
        for count in 0..64 {
            for _ in 0..20 {
                let mut ranges = Vec::new();
                for _ in 0..count {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    let a = seed % 23;
                    let b = (seed >> 32) % 23;
                    ranges.push((a.min(b), a.max(b)));
                }
                let expected = (0..23)
                    .map(|point| {
                        ranges
                            .iter()
                            .filter(|(a, b)| *a <= point && point <= *b)
                            .count()
                    })
                    .max()
                    .unwrap();
                let actual = peak_overlap(ranges.iter().map(|(a, b)| (a, b)), 64).unwrap();
                assert_eq!(actual.peak, expected);
                if let Some(point) = actual.witness {
                    assert_eq!(
                        ranges
                            .iter()
                            .filter(|(a, b)| a <= point && point <= b)
                            .count(),
                        expected
                    );
                }
            }
        }
    }
}
