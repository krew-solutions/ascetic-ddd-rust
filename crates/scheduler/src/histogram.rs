//! A histogram of microseconds (ADR-0047 decision 24): log-linear, 128
//! buckets an octave, integers only. A quantile is the top of the bucket its
//! rank falls in, capped at the largest value recorded: never below the true
//! order statistic and less than 1/128 above it; values under 256 and the
//! largest are exact. Its memory grows with the largest value recorded, never
//! with the count: at most 7,424 buckets over `u64`.

use ascetic_ddd_command_log::wire::{u64s, u64s_option};
use serde::Serialize;

/// Buckets an octave, and below 128 one a value.
const SUB: u64 = 128;
/// `log2(SUB)`.
const SUB_BITS: u32 = 7;

/// Recorded values, by bucket.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Histogram {
    counts: Vec<u64>,
    n: u64,
    max: u64,
}

/// A histogram's summary: its count and its quantiles, none when empty.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Quantiles {
    /// Values recorded.
    #[serde(with = "u64s")]
    pub count: u64,
    /// The median.
    #[serde(with = "u64s_option")]
    pub p50: Option<u64>,
    /// The 90th percentile.
    #[serde(with = "u64s_option")]
    pub p90: Option<u64>,
    /// The 95th percentile.
    #[serde(with = "u64s_option")]
    pub p95: Option<u64>,
    /// The 99th percentile.
    #[serde(with = "u64s_option")]
    pub p99: Option<u64>,
    /// The 99.9th percentile.
    #[serde(with = "u64s_option")]
    pub p999: Option<u64>,
    /// The largest value recorded.
    #[serde(with = "u64s_option")]
    pub max: Option<u64>,
}

/// The bucket `v` falls in.
fn index(v: u64) -> usize {
    let i = if v < SUB {
        v
    } else {
        // 7 ≤ the top bit's position ≤ 63; `v >> s` in [128, 256).
        let s = 63u32
            .saturating_sub(v.leading_zeros())
            .saturating_sub(SUB_BITS);
        SUB.saturating_add(SUB.saturating_mul(u64::from(s)))
            .saturating_add(v.checked_shr(s).unwrap_or(0).saturating_sub(SUB))
    };
    usize::try_from(i).unwrap_or(usize::MAX)
}

/// The largest value bucket `i` holds.
fn top(i: usize) -> u64 {
    let i = u64::try_from(i).unwrap_or(u64::MAX);
    if i < SUB {
        return i;
    }
    let k = i.saturating_sub(SUB);
    let s = u32::try_from(k.checked_div(SUB).unwrap_or(0)).unwrap_or(u32::MAX);
    let j = k.checked_rem(SUB).unwrap_or(0);
    // Values `v` with `v >> s == 128 + j`: up to `(129 + j) << s` less one.
    u128::from(SUB.saturating_add(j).saturating_add(1))
        .checked_shl(s)
        .and_then(|t| t.checked_sub(1))
        .and_then(|t| u64::try_from(t).ok())
        .unwrap_or(u64::MAX)
}

impl Histogram {
    /// An empty histogram.
    pub fn new() -> Histogram {
        Histogram::default()
    }

    /// Records `micros`.
    pub fn record(&mut self, micros: u64) {
        let i = index(micros);
        if self.counts.len() <= i {
            self.counts.resize(i.saturating_add(1), 0);
        }
        if let Some(c) = self.counts.get_mut(i) {
            *c = c.saturating_add(1);
        }
        self.n = self.n.saturating_add(1);
        self.max = self.max.max(micros);
    }

    /// Values recorded.
    pub fn count(&self) -> u64 {
        self.n
    }

    /// The quantile `per_100k` hundred-thousandths up, by nearest rank — the
    /// top of the bucket holding the value of rank `⌈n · q⌉`, at most the
    /// largest recorded; none when empty or past 100,000.
    pub fn quantile(&self, per_100k: u32) -> Option<u64> {
        if self.n == 0 || per_100k > 100_000 {
            return None;
        }
        let rank = u128::from(self.n)
            .saturating_mul(u128::from(per_100k))
            .div_ceil(100_000)
            .max(1);
        let mut seen = 0u128;
        for (i, c) in self.counts.iter().enumerate() {
            seen = seen.saturating_add(u128::from(*c));
            if seen >= rank {
                return Some(top(i).min(self.max));
            }
        }
        Some(self.max)
    }

    /// The count, p50, p90, p95, p99, p99.9 and the largest value.
    pub fn summary(&self) -> Quantiles {
        Quantiles {
            count: self.n,
            p50: self.quantile(50_000),
            p90: self.quantile(90_000),
            p95: self.quantile(95_000),
            p99: self.quantile(99_000),
            p999: self.quantile(99_900),
            max: (self.n > 0).then_some(self.max),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{index, top};

    #[test]
    fn a_bucket_s_top_is_the_last_value_before_the_next_bucket() {
        for v in [
            0u64,
            1,
            127,
            128,
            129,
            255,
            256,
            257,
            511,
            512,
            1 << 40,
            u64::MAX,
        ] {
            let i = index(v);
            assert!(top(i) >= v, "{v}");
            if let Some(next) = top(i).checked_add(1) {
                assert_eq!(index(next), i.saturating_add(1), "{v}");
            }
        }
        assert_eq!(index(u64::MAX), 7_423);
    }
}
