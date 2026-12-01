//! The pacing a credential logs in by, pure (seedwork ADR-0048): when a
//! token is renewed, how a failure backs off. Nothing here reads a clock
//! or draws a random word; both come in.
//!
//! It does not panic: its arithmetic saturates or is checked, as dek's
//! pacing does (seedwork ADR-0039 decision 11), whose back-off formula it
//! repeats — dek depends on this crate, so this crate cannot take it from
//! there (seedwork ADR-0048).

#![deny(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]

use std::fmt;
use std::time::{Duration, Instant};

/// The longest any span of a credential's pacing may be: a century, so
/// that an instant plus any of them is an instant on every platform.
pub const LONGEST: Duration = Duration::from_secs(100 * 365 * 86_400);

/// How a credential logs in and keeps its token (seedwork ADR-0048). Every
/// default is a hypothesis until a deployment measures it; the fields are
/// set on [`LoginParameters::default`] and checked by [`LoginPacing::new`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LoginParameters {
    /// The share of a token's lease after which the credential logs in
    /// again, drawn per token between the two, in thousandths: 500–700 by
    /// default.
    pub renew_share: (u16, u16),
    /// How much earlier than its due time a token's renewal may come,
    /// drawn per token, in thousandths of the time: 100 by default. Applied
    /// after the cap, so that tokens capped alike still spread.
    pub jitter: u16,
    /// The longest a token serves before the credential logs in again,
    /// whatever its lease: 30 minutes by default.
    pub renew_cap: Duration,
    /// The longest a caller waits for a login in flight before it is told
    /// [`LoginFailure::Waiting`](crate::LoginFailure::Waiting), the login
    /// going on: 2 seconds by default — no longer than the shortest budget
    /// of a caller holding a database connection.
    pub wait: Duration,
    /// The youngest a token may be found dead and still count as having
    /// served (or a tenth of its lease, if less): a token dead younger makes
    /// its generation ineffective, and the next login waits. 10 seconds by
    /// default.
    pub min_age: Duration,
    /// The longest the minimum age grows to, doubled once per ineffective
    /// generation in a row: 5 minutes by default.
    pub min_age_cap: Duration,
    /// How long a superseded token is kept, for the calls in flight under
    /// it, before it is revoked: 30 seconds by default.
    pub grace: Duration,
    /// A failed login's back-off: the first step and the cap, 1 second and
    /// 1 minute by default.
    pub backoff: (Duration, Duration),
    /// The longest one login may take — the proof read, the login, the new
    /// token's own read: 20 seconds by default, below the 30 seconds in
    /// which a Kubernetes auth with its API server down answers `403`
    /// (measured, seedwork ADR-0048).
    pub timeout: Duration,
    /// The shortest lease served: a shorter one — a mount's
    /// `max_lease_ttl` below the role's — is refused, rather than logged in
    /// again so often. 1 minute by default, at least twice the timeout.
    pub lease_floor: Duration,
}

impl Default for LoginParameters {
    fn default() -> Self {
        LoginParameters {
            renew_share: (500, 700),
            jitter: 100,
            renew_cap: Duration::from_secs(30 * 60),
            wait: Duration::from_secs(2),
            min_age: Duration::from_secs(10),
            min_age_cap: Duration::from_secs(5 * 60),
            grace: Duration::from_secs(30),
            backoff: (Duration::from_secs(1), Duration::from_secs(60)),
            timeout: Duration::from_secs(20),
            lease_floor: Duration::from_secs(60),
        }
    }
}

/// [`LoginParameters`] that were checked: the only form a credential takes.
/// Its default is the parameters' default, which keeps every rule
/// (`the_defaults_are_valid`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoginPacing(LoginParameters);

/// Why login parameters were refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidLoginParameters(pub &'static str);

impl fmt::Display for InvalidLoginParameters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid login parameters: {}", self.0)
    }
}

impl std::error::Error for InvalidLoginParameters {}

impl LoginPacing {
    /// `parameters`, checked.
    ///
    /// # Errors
    /// [`InvalidLoginParameters`] naming the first rule broken.
    pub fn new(parameters: LoginParameters) -> Result<Self, InvalidLoginParameters> {
        let p = parameters;
        let refuse = |why| Err(InvalidLoginParameters(why));
        let spans = [
            p.renew_cap,
            p.wait,
            p.min_age,
            p.min_age_cap,
            p.grace,
            p.backoff.0,
            p.backoff.1,
            p.timeout,
            p.lease_floor,
        ];
        if spans.iter().any(|span| *span > LONGEST) {
            return refuse("no span is longer than a century");
        }
        if p.renew_share.0 == 0 || p.renew_share.0 > p.renew_share.1 {
            return refuse("the renewal's share is a range above zero, low to high");
        }
        if p.renew_share.1 >= 1000 {
            return refuse("a token is renewed before its lease ends: its share below 1000");
        }
        if p.jitter > 500 {
            return refuse("the jitter is at most half the renewal's time: 500 or less");
        }
        if p.renew_cap.is_zero() {
            return refuse("the renewal's cap is above zero: a token serves a while");
        }
        if p.wait.is_zero() {
            return refuse("a caller waits above zero for a login in flight");
        }
        if p.min_age.is_zero() || p.min_age > p.min_age_cap {
            return refuse("the minimum age is above zero and at most its cap");
        }
        if p.grace.is_zero() {
            return refuse("a superseded token is kept above zero for the calls under it");
        }
        if p.backoff.0.is_zero() || p.backoff.0 > p.backoff.1 {
            return refuse("the back-off's first step is above zero and at most its cap");
        }
        if p.timeout.is_zero() {
            return refuse("a login's timeout is above zero");
        }
        if p.lease_floor < p.timeout.saturating_mul(2) {
            return refuse("the lease floor is at least twice a login's timeout");
        }
        Ok(LoginPacing(p))
    }

    /// The parameters.
    #[must_use]
    pub fn parameters(&self) -> LoginParameters {
        self.0
    }
}

/// A fraction in [0, 1) of a 32-bit word.
fn fraction(word: u32) -> f64 {
    f64::from(word) / 4_294_967_296.0
}

/// `at` plus `span`, or `at` itself where an instant would overflow.
pub(crate) fn later(at: Instant, span: Duration) -> Instant {
    at.checked_add(span).unwrap_or(at)
}

/// When a token whose login started at `started` and whose lease is
/// `lease` is renewed (seedwork ADR-0048): its share of the lease, drawn
/// between the two, capped, then brought forward by a drawn part of the
/// jitter — after the cap, so that tokens the cap holds alike still
/// spread.
pub(crate) fn renewal(
    pacing: &LoginParameters,
    started: Instant,
    lease: Duration,
    random: u64,
) -> Instant {
    let (low, high) = pacing.renew_share;
    #[allow(clippy::cast_possible_truncation, reason = "a word's two halves")]
    let (share_word, jitter_word) = ((random >> 32) as u32, random as u32);
    let share = f64::from(low) + f64::from(high.saturating_sub(low)) * fraction(share_word);
    let due = lease.mul_f64(share / 1000.0).min(pacing.renew_cap);
    let early = due.mul_f64(f64::from(pacing.jitter) / 1000.0 * fraction(jitter_word));
    later(started, due.saturating_sub(early))
}

/// When the next try may start after `failures` failures before this
/// one, at `now`: half the doubled step and a random part of the other
/// half, at most the cap — dek's formula (seedwork ADR-0039 decision 6).
pub(crate) fn backoff(
    pacing: &LoginParameters,
    failures: u32,
    now: Instant,
    random: u64,
) -> Instant {
    let (first, cap) = pacing.backoff;
    let step = first
        .saturating_mul(1u32.checked_shl(failures.min(16)).unwrap_or(u32::MAX))
        .min(cap);
    let half = step.checked_div(2).unwrap_or(Duration::ZERO);
    #[allow(clippy::cast_possible_truncation, reason = "the word's high half")]
    let word = (random >> 32) as u32;
    later(now, half.saturating_add(half.mul_f64(fraction(word))))
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::arithmetic_side_effects,
        clippy::disallowed_methods,
        reason = "a test's instants are its own"
    )]

    use super::*;

    #[test]
    fn the_defaults_are_valid() {
        assert_eq!(
            LoginPacing::new(LoginParameters::default()),
            Ok(LoginPacing::default())
        );
    }

    /// Each rule refuses what breaks it; a zero first step or cap would
    /// loop the login at once (Verifiability V2 of the round behind
    /// seedwork ADR-0048).
    #[test]
    fn invalid_parameters_are_refused() {
        let with = |change: fn(&mut LoginParameters)| {
            let mut parameters = LoginParameters::default();
            change(&mut parameters);
            LoginPacing::new(parameters)
        };
        assert!(with(|p| p.renew_share = (0, 700)).is_err());
        assert!(with(|p| p.renew_share = (700, 500)).is_err());
        assert!(with(|p| p.renew_share = (500, 1000)).is_err());
        assert!(with(|p| p.jitter = 501).is_err());
        assert!(with(|p| p.renew_cap = Duration::ZERO).is_err());
        assert!(with(|p| p.wait = Duration::ZERO).is_err());
        assert!(with(|p| p.min_age = Duration::ZERO).is_err());
        assert!(with(|p| p.min_age_cap = Duration::from_secs(1)).is_err());
        assert!(with(|p| p.grace = Duration::ZERO).is_err());
        assert!(with(|p| p.backoff = (Duration::ZERO, Duration::from_secs(1))).is_err());
        assert!(with(|p| p.backoff = (Duration::from_secs(2), Duration::from_secs(1))).is_err());
        assert!(with(|p| p.timeout = Duration::ZERO).is_err());
        assert!(with(|p| p.lease_floor = Duration::from_secs(39)).is_err());
        assert!(with(|p| p.renew_cap = LONGEST + Duration::from_secs(1)).is_err());
        assert!(with(|p| p.lease_floor = Duration::from_secs(40)).is_ok());
    }

    /// The share is drawn from the word's high half and the jitter from
    /// its low: the least of each is the share's low end, on time; the most
    /// is its high end, brought forward by nearly the whole jitter.
    #[test]
    fn a_renewal_falls_in_its_share_less_the_jitter() {
        let pacing = LoginParameters::default();
        let at = Instant::now();
        let hour = Duration::from_secs(3600);
        let lease = Duration::from_secs(1000);
        assert_eq!(
            renewal(&pacing, at, lease, 0),
            at + Duration::from_secs(500)
        );
        let latest = renewal(&pacing, at, lease, u64::MAX << 32);
        assert!(latest > at + Duration::from_millis(699_900), "{latest:?}");
        let earliest = renewal(&pacing, at, lease, u64::from(u32::MAX));
        assert!(earliest > at + Duration::from_millis(450_000));
        assert!(earliest < at + Duration::from_millis(450_100));
        // The cap binds: 4 h at 500‰ is past 30 minutes, which the jitter
        // still spreads (DS F3 of the round behind seedwork ADR-0048).
        assert_eq!(renewal(&pacing, at, 4 * hour, 0), at + pacing.renew_cap);
        let spread = renewal(&pacing, at, 4 * hour, u64::from(u32::MAX));
        assert!(spread < at + pacing.renew_cap.mul_f64(0.9001), "{spread:?}");
        assert!(spread > at + pacing.renew_cap.mul_f64(0.8999), "{spread:?}");
    }

    #[test]
    fn a_failure_backs_off_half_its_doubled_step_and_part_of_the_other_half() {
        let pacing = LoginParameters::default();
        let at = Instant::now();
        assert_eq!(backoff(&pacing, 0, at, 0), at + Duration::from_millis(500));
        assert_eq!(backoff(&pacing, 1, at, 0), at + Duration::from_secs(1));
        assert_eq!(backoff(&pacing, 20, at, 0), at + Duration::from_secs(30));
        let most = backoff(&pacing, 20, at, u64::MAX);
        assert!(most < at + Duration::from_secs(60));
        assert!(most > at + Duration::from_millis(59_990));
    }
}
