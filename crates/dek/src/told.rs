//! What a stage tells its host of its opening end and of its sentinel
//! (ADR-0051 decision 4), beside what [`SealingObserver`] tells of its
//! draws: each open, each unwrap the KMS was asked, each read of the
//! sentinel's key. Nothing told names a tenant: an observer that logs what it
//! is told leaks no tenant's id. Every method does nothing unless
//! implemented, and is called after the transition, outside the stage's
//! locks.

use std::time::Duration;

use ascetic_ddd_kms::Fault;

use crate::draws::{Landed, SealingObserver};
use crate::pace::Reason;

/// Which end of a stage read the sentinel.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum End {
    /// The sealing end, a draw having found a tenant's key gone.
    Sealing,
    /// The opening end, an unwrap having found a tenant's key gone.
    Opening,
}

/// What a read of the sentinel's key found.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Sentinel {
    /// The host's own key is there: a key gone is its tenant's.
    Present,
    /// It is not: the KMS lost its keys, and a key gone is the KMS's outage.
    Absent,
    /// It could not be read: whether the KMS lost its keys is not known.
    Unread,
}

impl Sentinel {
    /// The read's answer: there, not there, or not read.
    #[must_use]
    pub const fn of(present: Option<bool>) -> Self {
        match present {
            Some(true) => Self::Present,
            Some(false) => Self::Absent,
            None => Self::Unread,
        }
    }
}

/// What an open came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenOutcome {
    /// A key was served.
    Served,
    /// The tenant's key is gone: for good.
    Gone,
    /// The message's wrapped key was refused: for good, the message's own.
    Rejected,
    /// The message names no tenant the stage admits, or carries no wrapped
    /// key it reads: for good, before the KMS.
    Malformed,
    /// No key now, for this reason.
    Unserved(Reason),
}

/// An open, as an observer is told it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct OpenTold {
    /// What it came to.
    pub outcome: OpenOutcome,
    /// How long it waited.
    pub waited: Duration,
}

/// What an unwrap the KMS was asked came to, at the opening end. Its own
/// words, never [`Landed`]'s: a refusal at the opening is the message's own
/// key, where at the sealing end it is a deploy's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnwrapOutcome {
    /// The key was opened.
    Opened,
    /// The tenant's key is gone, the sentinel there.
    Gone,
    /// The wrapped key was refused: the message's own.
    Rejected,
    /// Not opened for now: the KMS out of reach, its policy refusing the
    /// stage, a key gone with the sentinel gone or unread.
    Held,
    /// A failure neither explained nor attributed.
    Moment,
    /// Given up past its bound.
    Abandoned,
    /// Its task ended before it landed.
    Canceled,
}

impl UnwrapOutcome {
    /// An opening's landing in its own words.
    #[must_use]
    pub const fn of(landed: Landed) -> Self {
        match landed {
            Landed::Drawn => Self::Opened,
            Landed::Gone => Self::Gone,
            Landed::Refused => Self::Rejected,
            Landed::Unavailable => Self::Held,
            Landed::Moment => Self::Moment,
            Landed::Abandoned => Self::Abandoned,
            Landed::Canceled => Self::Canceled,
        }
    }
}

/// An unwrap the KMS was asked, as an observer is told it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unwrapped {
    /// What it came to.
    pub outcome: UnwrapOutcome,
    /// Why it failed, when the KMS said: its fault, no tenant in it.
    pub failure: Option<Fault>,
    /// How long it took, from the ask.
    pub elapsed: Duration,
}

/// What a stage tells of its opening end.
pub trait OpeningObserver: Send + Sync {
    /// An open returned: once per open, after its last lock.
    fn on_open(&self, _open: &OpenTold) {}
    /// An unwrap the KMS was asked landed: a flight's, or a check's ask
    /// that completed.
    fn on_unwrap(&self, _unwrap: &Unwrapped) {}
}

/// What a stage tells of its sentinel.
pub trait SentinelObserver: Send + Sync {
    /// The sentinel's key was read, by `end`, and found as `read`; never
    /// told for an answer remembered.
    fn on_sentinel(&self, _end: End, _read: Sentinel) {}
}

/// Everything a stage tells: one observer for both ends and the sentinel.
pub trait StageObserver: SealingObserver + OpeningObserver + SentinelObserver {}

impl<T: SealingObserver + OpeningObserver + SentinelObserver> StageObserver for T {}

impl OpeningObserver for () {}

impl SentinelObserver for () {}

#[cfg(test)]
mod tests {
    use ascetic_ddd_kms::Error as KmsError;

    use super::*;

    /// A failure told carries no tenant, whatever its kind.
    #[test]
    fn a_failure_told_names_no_tenant() {
        let marker = "tenant-zq7marker";
        for error in [
            KmsError::KekNotFound {
                tenant_id: marker.to_owned(),
                key_version: None,
            },
            KmsError::Forbidden {
                tenant_id: marker.to_owned(),
                operation: "decrypt",
            },
        ] {
            let told = Unwrapped {
                outcome: UnwrapOutcome::Held,
                failure: Some(error.fault()),
                elapsed: Duration::ZERO,
            };
            assert!(!format!("{told:?}").contains(marker), "{told:?}");
        }
    }

    /// Every landing has its opening's word, a refusal the message's own.
    #[test]
    fn an_opening_s_landing_has_its_own_word() {
        assert_eq!(UnwrapOutcome::of(Landed::Refused), UnwrapOutcome::Rejected);
        assert_eq!(UnwrapOutcome::of(Landed::Unavailable), UnwrapOutcome::Held);
        assert_eq!(Sentinel::of(None), Sentinel::Unread);
    }
}
