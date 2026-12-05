//! ADR-0047 decision 24: the report's histogram against the exact order
//! statistic — a quantile never below it and less than 1/128 above it, exact
//! under 256 and at the largest value.

use ascetic_ddd_scheduler::histogram::Histogram;
use proptest::prelude::*;

/// The value of nearest rank `⌈n · q / 100,000⌉`, at least the first.
fn exact(sorted: &[u64], per_100k: u32) -> u64 {
    let n = sorted.len() as u128;
    let rank = (n * u128::from(per_100k)).div_ceil(100_000).max(1);
    sorted[(rank - 1) as usize]
}

proptest! {
    #[test]
    fn a_quantile_is_never_below_the_exact_one_nor_a_128th_above_it(
        // Values of every magnitude: a draw shifted right by part of itself.
        values in proptest::collection::vec(any::<u64>().prop_map(|v| v >> (v % 64)), 1..400),
        q in 0u32..=100_000,
    ) {
        let mut h = Histogram::new();
        for v in &values {
            h.record(*v);
        }
        let mut sorted = values.clone();
        sorted.sort_unstable();
        let truth = exact(&sorted, q);
        let got = h.quantile(q).unwrap();
        prop_assert!(got >= truth, "{got} below {truth}");
        prop_assert!(got - truth <= truth / 128, "{got} past {truth} by more than a 128th");
        if truth < 256 {
            prop_assert_eq!(got, truth);
        }
        prop_assert_eq!(h.count(), values.len() as u64);
        prop_assert_eq!(h.summary().max, sorted.last().copied());
        prop_assert_eq!(h.quantile(100_000), sorted.last().copied());
    }
}

#[test]
fn an_empty_histogram_or_a_quantile_past_the_whole_has_none() {
    let mut h = Histogram::new();
    assert_eq!(h.quantile(50_000), None);
    assert_eq!(h.summary().count, 0);
    assert_eq!(h.summary().max, None);
    h.record(7);
    assert_eq!(h.quantile(100_001), None);
    assert_eq!(h.quantile(0), Some(7));
}

#[test]
fn the_edges_of_the_buckets_are_kept_apart() {
    for v in [
        127u64,
        128,
        255,
        256,
        257,
        511,
        512,
        1 << 40,
        u64::MAX - 1,
        u64::MAX,
    ] {
        let mut h = Histogram::new();
        h.record(v);
        assert_eq!(h.quantile(50_000), Some(v), "{v} alone is its own median");
    }
    let mut h = Histogram::new();
    for v in [255u64, 256] {
        h.record(v);
    }
    assert_eq!(h.quantile(50_000), Some(255));
    assert_eq!(h.quantile(100_000), Some(256));
}
