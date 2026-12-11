//! The versions a key serves, each with its making (ADR-0050): what a
//! custodian retires by, once a version's successor is older than what the
//! key's wraps must outlive.

use std::time::SystemTime;

use crate::error::Error;

/// The versions a key serves, ascending, never empty, each with the time it
/// was made as the KMS recorded it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyVersions {
    /// `(version, made)` ascending by version; `made` is the running
    /// maximum of the recorded times, so it never decreases.
    served: Vec<(u32, SystemTime)>,
    /// Whether the recorded times already ascended with the versions.
    ordered: bool,
}

impl KeyVersions {
    /// The versions `served`, in any order, each with its recorded making.
    ///
    /// A time recorded earlier than an earlier version's — a KMS clock set
    /// back between two rotations — is read as that earlier time: the
    /// retirement it allows is never earlier than the recorded successors
    /// allow, and [`KeyVersions::ordered`] tells the host it happened.
    ///
    /// # Errors
    /// [`Error::Malformed`] for no version, a version 0, or a version twice.
    pub fn new(served: impl IntoIterator<Item = (u32, SystemTime)>) -> Result<Self, Error> {
        let mut served: Vec<(u32, SystemTime)> = served.into_iter().collect();
        served.sort_by_key(|(version, _)| *version);
        if served.is_empty() {
            return Err(Error::Malformed("a key serves no version".into()));
        }
        if served.first().is_some_and(|(version, _)| *version == 0) {
            return Err(Error::Malformed("a key's version is counted from 1".into()));
        }
        if served.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Error::Malformed("a key's version is served twice".into()));
        }
        let ordered = served.windows(2).all(|pair| pair[0].1 <= pair[1].1);
        let mut highest = served[0].1;
        for (_, made) in &mut served {
            if *made < highest {
                *made = highest;
            } else {
                highest = *made;
            }
        }
        Ok(Self { served, ordered })
    }

    /// The oldest version served.
    #[must_use]
    pub fn oldest(&self) -> u32 {
        self.served[0].0
    }

    /// The latest version served.
    #[must_use]
    pub fn latest(&self) -> u32 {
        self.served[self.served.len() - 1].0
    }

    /// Whether the recorded times ascended with the versions.
    #[must_use]
    pub fn ordered(&self) -> bool {
        self.ordered
    }

    /// The versions with their making, ascending; a making is the running
    /// maximum of the times recorded up to its version.
    pub fn iter(&self) -> impl Iterator<Item = (u32, SystemTime)> + '_ {
        self.served.iter().copied()
    }

    /// The oldest version a retirement at `cutoff` must keep: the greatest
    /// version made at or before `cutoff`, when it is above the oldest —
    /// every version below it had a successor by `cutoff`, so nothing it
    /// wrapped after `cutoff` exists. `None` when nothing may be retired.
    /// It is the bound `retire_kek_versions_before` takes, as it is.
    #[must_use]
    pub fn oldest_kept(&self, cutoff: SystemTime) -> Option<u32> {
        self.served
            .iter()
            .rev()
            .find(|(_, made)| *made <= cutoff)
            .map(|(version, _)| *version)
            .filter(|version| *version > self.oldest())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, reason = "tests")]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use proptest::prelude::*;

    use super::*;

    fn at(seconds: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds)
    }

    /// A retirement keeps the version whose successor came after the cutoff.
    #[test]
    fn a_version_whose_successor_came_after_the_cutoff_is_kept() {
        let versions = KeyVersions::new([(5, at(100)), (6, at(150)), (7, at(199))]).unwrap();
        assert_eq!(
            versions.oldest_kept(at(140)),
            None,
            "6 came after 140: 5 still wraps"
        );
        assert_eq!(
            versions.oldest_kept(at(150)),
            Some(6),
            "6 made at the cutoff: 5 retires"
        );
        assert_eq!(versions.oldest_kept(at(198)), Some(6));
        assert_eq!(
            versions.oldest_kept(at(500)),
            Some(7),
            "the latest is never retired"
        );
        assert_eq!(versions.oldest_kept(at(50)), None);
    }

    /// One version is never retired.
    #[test]
    fn one_version_is_never_retired() {
        let versions = KeyVersions::new([(3, at(10))]).unwrap();
        assert_eq!(versions.oldest_kept(at(1_000)), None);
        assert_eq!((versions.oldest(), versions.latest()), (3, 3));
    }

    /// No version, a version 0 or one twice is malformed.
    #[test]
    fn an_impossible_list_is_malformed() {
        assert!(matches!(KeyVersions::new([]), Err(Error::Malformed(_))));
        assert!(matches!(
            KeyVersions::new([(0, at(1))]),
            Err(Error::Malformed(_))
        ));
        assert!(matches!(
            KeyVersions::new([(2, at(1)), (2, at(2))]),
            Err(Error::Malformed(_))
        ));
    }

    /// Times out of order are read by their running maximum and told.
    #[test]
    fn times_out_of_order_are_read_by_their_running_maximum() {
        let versions = KeyVersions::new([(3, at(90)), (2, at(100)), (4, at(120))]).unwrap();
        assert!(!versions.ordered());
        assert_eq!(
            versions.oldest_kept(at(95)),
            None,
            "3's recorded 90 is read as 100"
        );
        assert_eq!(versions.oldest_kept(at(100)), Some(3));
        assert!(
            KeyVersions::new([(1, at(5)), (2, at(5))])
                .unwrap()
                .ordered(),
            "a tie is in order"
        );
    }

    /// Versions with times as running sums of steps of 0 to 2 seconds, ties
    /// among them, given in any order; and a cutoff at one version's time,
    /// a second either side of it, before every version or after them all.
    fn histories() -> impl Strategy<Value = (Vec<(u32, u64)>, u64)> {
        (
            1u32..20,
            prop::collection::vec(0u64..=2, 1..12),
            any::<prop::sample::Index>(),
            0usize..5,
        )
            .prop_flat_map(|(first, steps, which, cutoff_kind)| {
                let mut made = 1_000u64;
                let versions: Vec<(u32, u64)> = steps
                    .iter()
                    .enumerate()
                    .map(|(i, step)| {
                        made += step;
                        (first + u32::try_from(i).unwrap(), made)
                    })
                    .collect();
                let around = versions[which.index(versions.len())].1;
                let cutoff = match cutoff_kind {
                    0 => around - 1,
                    1 => around,
                    2 => around + 1,
                    3 => 0,
                    _ => 10_000_000_000,
                };
                (Just(versions).prop_shuffle(), Just(cutoff))
            })
    }

    proptest! {
        /// The bound is safe, maximal, and none only when nothing may go,
        /// stated over the versions and their successors — not the formula.
        #[test]
        fn the_bound_is_safe_and_maximal((given, cutoff) in histories()) {
            let versions = KeyVersions::new(given.iter().map(|(v, t)| (*v, at(*t)))).unwrap();
            let mut sorted = given.clone();
            sorted.sort_unstable();
            let made = |version: u32| at(sorted.iter().find(|(v, _)| *v == version).unwrap().1);
            let (oldest, latest) = (sorted[0].0, sorted[sorted.len() - 1].0);
            let cutoff = at(cutoff);
            match versions.oldest_kept(cutoff) {
                Some(bound) => {
                    prop_assert!(oldest < bound && bound <= latest);
                    for version in oldest..bound {
                        prop_assert!(made(version + 1) <= cutoff, "{version} retired before its successor's making");
                    }
                    if bound < latest {
                        prop_assert!(made(bound + 1) > cutoff, "a retirement left a retirable version");
                    }
                }
                None => prop_assert!(oldest == latest || made(oldest + 1) > cutoff),
            }
        }
    }
}
