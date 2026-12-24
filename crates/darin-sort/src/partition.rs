//! The sorting logic, with no actors or I/O.

/// Some of the numbers, spread over all of them, at most `count`.
pub(crate) fn sample(numbers: &[u64], count: usize) -> Vec<u64> {
    let count = count.min(numbers.len());
    (0..count)
        .map(|i| numbers[i * numbers.len() / count])
        .collect()
}

/// Picks `ranges - 1` values, in order, that split the samples evenly. With
/// no samples there is nothing to go by, and every value is 0.
pub(crate) fn splitters(mut samples: Vec<u64>, ranges: usize) -> Vec<u64> {
    samples.sort_unstable();
    (1..ranges)
        .map(|i| {
            samples
                .get(i * samples.len() / ranges)
                .copied()
                .unwrap_or(0)
        })
        .collect()
}

/// Splits `numbers` by range, one more range than there are `splitters`,
/// which must be in order. A number equal to a splitter goes in the range
/// above it.
pub(crate) fn split(numbers: Vec<u64>, splitters: &[u64]) -> Vec<Vec<u64>> {
    let mut ranges = vec![Vec::new(); splitters.len() + 1];
    for number in numbers {
        ranges[splitters.partition_point(|&s| s <= number)].push(number);
    }
    ranges
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_is_spread_over_the_numbers() {
        let numbers: Vec<u64> = (0..100).collect();
        assert_eq!(sample(&numbers, 4), [0, 25, 50, 75]);
        assert_eq!(sample(&[7, 3], 4), [7, 3]);
        assert!(sample(&[], 4).is_empty());
        assert!(sample(&numbers, 0).is_empty());
    }

    #[test]
    fn splitters_divide_the_samples() {
        assert_eq!(splitters(vec![8, 1, 6, 3, 5, 2, 7, 4], 4), [3, 5, 7]);
        assert_eq!(splitters(vec![], 3), [0, 0]);
        assert!(splitters(vec![1, 2], 1).is_empty());
    }

    #[test]
    fn split_puts_each_number_in_its_range() {
        assert_eq!(
            split(vec![9, 1, 5, 3, 5], &[3, 5]),
            [vec![1], vec![3], vec![9, 5, 5]]
        );
        assert_eq!(split(vec![2, 1], &[]), [vec![2, 1]]);
        assert_eq!(split(vec![], &[4]), [Vec::<u64>::new(), vec![]]);
    }

    #[test]
    fn sorting_each_range_sorts_everything() {
        let numbers: Vec<u64> = (0..1000).map(|i| (i * 7919) % 251).collect();
        let mut ranges = split(numbers.clone(), &splitters(sample(&numbers, 50), 8));
        ranges.iter_mut().for_each(|r| r.sort_unstable());

        let mut expected = numbers;
        expected.sort_unstable();
        assert_eq!(ranges.len(), 8);
        assert_eq!(ranges.concat(), expected);
    }
}
