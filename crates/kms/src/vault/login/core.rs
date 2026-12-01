//! The pure core of a credential's login (seedwork ADR-0048): which token
//! a call gets, when a login starts, what a landing, a token's death and a
//! revocation change — as transitions over a state, with the time and the
//! randomness passed in. Nothing here reads a clock, awaits, spawns or
//! speaks to the KMS: the shell does, and asks this core what follows.
//!
//! The state holds the token in service, at most one login in flight, the
//! back-off of a failed login, the superseded tokens waiting for their
//! revocation, and the minimum age a token must reach before its death
//! counts as its having served. A token is renewed ahead of its lease; a
//! token found dead is dropped at once, and a login started; a token found
//! dead younger than the minimum age makes its generation ineffective, the
//! minimum age doubles, once per generation, and the next login waits for
//! it. A login that fails backs off, past the token's expiry too.
//!
//! The core does not panic: its arithmetic saturates or is checked, and
//! the lints below refuse what would panic (seedwork ADR-0039 decision 11).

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

use std::time::{Duration, Instant};

use super::pacing::{LoginParameters, backoff, later, renewal};
use super::{RevocationOutcome, Trigger, Uncured};
use crate::error::LoginFailure;
use crate::vault::Token;

/// The number of a login, one counter per credential, never reused: the
/// token it lands is of the same generation.
pub(crate) type Generation = u64;

/// A login to start: its generation, what started it, and when.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Start {
    pub(crate) generation: Generation,
    pub(crate) trigger: Trigger,
    pub(crate) started: Instant,
}

/// What a call asking for a token gets.
#[derive(Debug)]
pub(crate) enum Ask {
    /// The token in service.
    Serve(Token),
    /// No token; a login is in flight: wait for it.
    Join(Generation),
    /// No token and no login: start this one, and wait for it.
    Launch(Start),
    /// No token; logins back off after a failure, this one.
    Refuse {
        failure: LoginFailure,
        retry_after: Duration,
    },
    /// The credential is closed.
    Closed,
}

/// What follows a token found dead.
#[derive(Debug)]
pub(crate) enum AfterDead {
    /// A newer token is in service.
    Newer(Token),
    /// A login newer than the dead token is in flight: wait for it.
    Join(Generation),
    /// Start this login, and wait for it.
    Launch(Start),
    /// No newer token now: logins back off.
    Nothing,
    /// The credential is closed.
    Closed,
}

/// What a login came to.
#[derive(Debug)]
pub(crate) enum Landing {
    /// A token, of the login's generation, and its lease.
    Token { token: Token, lease: Duration },
    /// No token.
    Failed(LoginFailure),
}

/// What a landing changed.
#[derive(Debug)]
pub(crate) enum Landed {
    /// The token is in service.
    Served,
    /// The login failed; the next one backs off.
    Failed,
    /// A token nobody will serve — of a login superseded, or landed after
    /// the credential closed: revoke it at once.
    Revoke(Token),
    /// A failed login nobody waits for any more: nothing changed.
    Stale,
}

/// What time brought: a renewal to start, tokens to revoke, superseded
/// tokens that expired unrevoked.
#[derive(Debug, Default)]
pub(crate) struct Tick {
    pub(crate) start: Option<Start>,
    pub(crate) revoke: Vec<Token>,
    pub(crate) expired: Vec<Generation>,
}

#[derive(Debug)]
struct Current {
    token: Token,
    started: Instant,
    expires: Instant,
    renew_at: Instant,
}

impl Current {
    fn lease(&self) -> Duration {
        self.expires.saturating_duration_since(self.started)
    }
}

#[derive(Clone, Copy, Debug)]
struct Flight {
    generation: Generation,
}

#[derive(Clone, Copy, Debug)]
struct Failure {
    failures: u32,
    until: Instant,
    last: LoginFailure,
}

#[derive(Debug)]
struct Superseded {
    token: Token,
    revoke_at: Instant,
    expires: Instant,
    attempts: u32,
}

/// A credential's login, as a state.
#[derive(Debug)]
pub(crate) struct Core {
    pacing: LoginParameters,
    current: Option<Current>,
    flight: Option<Flight>,
    failure: Option<Failure>,
    superseded: Vec<Superseded>,
    min_age_now: Duration,
    ineffective: u32,
    next_generation: Generation,
    closed: bool,
}

impl Core {
    pub(crate) fn new(pacing: LoginParameters) -> Self {
        Core {
            pacing,
            current: None,
            flight: None,
            failure: None,
            superseded: Vec::new(),
            min_age_now: pacing.min_age,
            ineffective: 0,
            next_generation: 1,
            closed: false,
        }
    }

    fn launch(&mut self, trigger: Trigger, now: Instant) -> Start {
        let generation = self.next_generation;
        self.next_generation = generation.saturating_add(1);
        self.flight = Some(Flight { generation });
        Start {
            generation,
            trigger,
            started: now,
        }
    }

    /// Drops the token in service once its lease is over.
    fn expire(&mut self, now: Instant) {
        if self.current.as_ref().is_some_and(|c| now >= c.expires) {
            self.current = None;
        }
    }

    /// The back-off of the last failed login, while it lasts.
    fn backing_off(&self, now: Instant) -> Option<Failure> {
        self.failure.filter(|failure| now < failure.until)
    }

    /// The first login, at the credential's start: none if one is in
    /// service or in flight.
    pub(crate) fn begin(&mut self, now: Instant) -> Option<Start> {
        if self.closed || self.current.is_some() || self.flight.is_some() {
            return None;
        }
        Some(self.launch(Trigger::First, now))
    }

    /// A call asks for a token at `now`.
    pub(crate) fn ask(&mut self, now: Instant) -> Ask {
        if self.closed {
            return Ask::Closed;
        }
        self.expire(now);
        if let Some(current) = &self.current {
            return Ask::Serve(current.token.clone());
        }
        if let Some(flight) = self.flight {
            return Ask::Join(flight.generation);
        }
        if let Some(failure) = self.backing_off(now) {
            return Ask::Refuse {
                failure: failure.last,
                retry_after: failure.until.saturating_duration_since(now),
            };
        }
        let trigger = if self.next_generation > 1 {
            Trigger::Expired
        } else {
            Trigger::First
        };
        Ask::Launch(self.launch(trigger, now))
    }

    /// The KMS refused the token of `generation` its own `lookup-self` at
    /// `now`: it is dead. The token in service is dropped; one dead younger
    /// than the minimum age — or a tenth of its lease, if less — makes its
    /// generation ineffective: the minimum age doubles, once per such
    /// generation, and the next login waits for it. One that had served
    /// resets the minimum age. A superseded token found dead needs no
    /// revocation.
    pub(crate) fn dead(&mut self, generation: Generation, now: Instant) -> Option<Uncured> {
        if self
            .current
            .as_ref()
            .is_some_and(|c| c.token.generation() == generation)
        {
            let current = self.current.take()?;
            let age = now.saturating_duration_since(current.started);
            let threshold = self
                .min_age_now
                .min(current.lease().checked_div(10).unwrap_or(Duration::ZERO));
            if age < threshold {
                self.ineffective = self.ineffective.saturating_add(1);
                self.min_age_now = self
                    .min_age_now
                    .saturating_mul(2)
                    .min(self.pacing.min_age_cap);
                let until = later(now, self.min_age_now);
                let failures = self.failure.map_or(0, |failure| failure.failures);
                self.failure = Some(Failure {
                    failures,
                    until,
                    last: LoginFailure::Unverified,
                });
                return Some(Uncured {
                    generation,
                    ineffective: self.ineffective,
                    min_age: self.min_age_now,
                });
            }
            self.effective();
            return None;
        }
        self.superseded
            .retain(|superseded| superseded.token.generation() != generation);
        None
    }

    /// A generation served: the minimum age is back to its start.
    fn effective(&mut self) {
        self.ineffective = 0;
        self.min_age_now = self.pacing.min_age;
    }

    /// What follows the token of `refused` found dead, at `now`.
    pub(crate) fn after_dead(&mut self, refused: Generation, now: Instant) -> AfterDead {
        if self.closed {
            return AfterDead::Closed;
        }
        self.expire(now);
        if let Some(current) = &self.current
            && current.token.generation() > refused
        {
            return AfterDead::Newer(current.token.clone());
        }
        if let Some(flight) = self.flight
            && flight.generation > refused
        {
            return AfterDead::Join(flight.generation);
        }
        if self.current.is_some() || self.flight.is_some() || self.backing_off(now).is_some() {
            return AfterDead::Nothing;
        }
        AfterDead::Launch(self.launch(Trigger::Dead, now))
    }

    /// The token in service if it is newer than `refused`; otherwise why
    /// there is none: the last failure and its back-off, if one lasts.
    pub(crate) fn newer_than(
        &mut self,
        refused: Generation,
        now: Instant,
    ) -> Result<Token, Option<(LoginFailure, Duration)>> {
        self.expire(now);
        match &self.current {
            Some(current) if current.token.generation() > refused => Ok(current.token.clone()),
            _ => Err(self
                .backing_off(now)
                .map(|failure| (failure.last, failure.until.saturating_duration_since(now)))),
        }
    }

    /// The login of `generation`, started at `started`, landed `landing`
    /// at `now`.
    pub(crate) fn landed(
        &mut self,
        generation: Generation,
        started: Instant,
        landing: Landing,
        now: Instant,
        random: u64,
    ) -> Landed {
        let ours = self
            .flight
            .is_some_and(|flight| flight.generation == generation);
        if !ours || self.closed {
            return match landing {
                Landing::Token { token, .. } => Landed::Revoke(token),
                Landing::Failed(_) => Landed::Stale,
            };
        }
        self.flight = None;
        match landing {
            Landing::Failed(failure) => {
                self.fail(failure, now, random);
                Landed::Failed
            }
            Landing::Token { token, lease } => {
                let next = Current {
                    renew_at: renewal(&self.pacing, started, lease, random),
                    expires: later(started, lease),
                    started,
                    token,
                };
                if let Some(previous) = self.current.replace(next) {
                    self.effective();
                    self.superseded.push(Superseded {
                        token: previous.token,
                        revoke_at: later(now, self.pacing.grace),
                        expires: previous.expires,
                        attempts: 0,
                    });
                }
                self.failure = None;
                Landed::Served
            }
        }
    }

    fn fail(&mut self, failure: LoginFailure, now: Instant, random: u64) {
        let failures = self.failure.map_or(0, |failure| failure.failures);
        self.failure = Some(Failure {
            failures: failures.saturating_add(1),
            until: backoff(&self.pacing, failures, now, random),
            last: failure,
        });
    }

    /// What time brought at `now`: the token in service renewed when due
    /// and no login backs off; superseded tokens past their grace revoked,
    /// each to be told back by [`Core::revoked`] — told again later if it
    /// never is; superseded tokens expired unrevoked dropped.
    pub(crate) fn tick(&mut self, now: Instant) -> Tick {
        let mut tick = Tick::default();
        if self.closed {
            return tick;
        }
        self.expire(now);
        let due = self
            .current
            .as_ref()
            .is_some_and(|current| now >= current.renew_at);
        if due && self.flight.is_none() && self.backing_off(now).is_none() {
            tick.start = Some(self.launch(Trigger::Ahead, now));
        }
        let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.superseded)
            .into_iter()
            .partition(|superseded| now >= superseded.expires);
        tick.expired = gone
            .iter()
            .map(|superseded| superseded.token.generation())
            .collect();
        // A revocation told back neither way — its task gone — is tried
        // again once its own timeout and a grace are past.
        let retry = later(later(now, self.pacing.timeout), self.pacing.grace);
        self.superseded = kept
            .into_iter()
            .map(|mut superseded| {
                if now >= superseded.revoke_at {
                    tick.revoke.push(superseded.token.clone());
                    superseded.attempts = superseded.attempts.saturating_add(1);
                    superseded.revoke_at = retry;
                }
                superseded
            })
            .collect();
        tick
    }

    /// The revocation of the superseded token of `generation` came to
    /// `outcome` at `now`: done, or the token dead, or the grant missing —
    /// it is dropped; failed — it is tried again after a back-off, until
    /// its expiry.
    pub(crate) fn revoked(
        &mut self,
        generation: Generation,
        outcome: RevocationOutcome,
        now: Instant,
        random: u64,
    ) {
        match outcome {
            RevocationOutcome::Revoked
            | RevocationOutcome::AlreadyDead
            | RevocationOutcome::NotGranted
            | RevocationOutcome::Expired => self
                .superseded
                .retain(|superseded| superseded.token.generation() != generation),
            RevocationOutcome::Failed => {
                let pacing = self.pacing;
                if let Some(superseded) = self
                    .superseded
                    .iter_mut()
                    .find(|superseded| superseded.token.generation() == generation)
                {
                    superseded.revoke_at = backoff(&pacing, superseded.attempts, now, random);
                }
            }
        }
    }

    /// Closes the credential: no token is served or logged in for again;
    /// the tokens it holds are given back to be revoked.
    pub(crate) fn close(&mut self) -> Vec<Token> {
        self.closed = true;
        let mut tokens: Vec<Token> = self.current.take().into_iter().map(|c| c.token).collect();
        tokens.extend(
            std::mem::take(&mut self.superseded)
                .into_iter()
                .map(|superseded| superseded.token),
        );
        tokens
    }

    /// When the core next has something to do: a renewal, the end of a
    /// back-off that holds one up, an expiry, a revocation.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        if self.closed {
            return None;
        }
        let renewal = self.current.as_ref().and_then(|current| {
            if self.flight.is_some() {
                return None;
            }
            Some(self.failure.map_or(current.renew_at, |failure| {
                current.renew_at.max(failure.until)
            }))
        });
        let expiry = self.current.as_ref().map(|current| current.expires);
        let revocations = self
            .superseded
            .iter()
            .map(|superseded| superseded.revoke_at.min(superseded.expires));
        renewal.into_iter().chain(expiry).chain(revocations).min()
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_methods,
        reason = "a test's instants are its own"
    )]

    use std::collections::BTreeMap;

    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::{Config, TestCaseError, TestRunner};

    use super::*;
    use crate::vault::login::pacing::LoginParameters;

    const HOUR: Duration = Duration::from_secs(3600);

    fn pacing() -> LoginParameters {
        LoginParameters::default()
    }

    fn token(generation: Generation) -> Token {
        Token::new(format!("s.{generation}"), generation)
    }

    fn served(core: &mut Core, now: Instant) -> Token {
        match core.ask(now) {
            Ask::Serve(token) => token,
            other => panic!("no token served: {other:?}"),
        }
    }

    fn launched(core: &mut Core, now: Instant) -> Start {
        match core.ask(now) {
            Ask::Launch(start) => start,
            other => panic!("no login launched: {other:?}"),
        }
    }

    /// A first login lands; the token is renewed ahead of its lease, at its
    /// drawn share, from the login's start; the superseded token is revoked
    /// once its grace is past (seedwork ADR-0048).
    #[test]
    fn a_token_is_renewed_ahead_and_the_one_it_replaced_revoked_after_its_grace() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        assert_eq!(first.trigger, Trigger::First);
        assert!(matches!(core.ask(at), Ask::Join(g) if g == first.generation));
        let landed_at = at + Duration::from_secs(2);
        let landing = Landing::Token {
            token: token(first.generation),
            lease: HOUR,
        };
        assert!(matches!(
            core.landed(first.generation, first.started, landing, landed_at, 0),
            Landed::Served
        ));
        // The share's low end of an hour, from the login's start.
        let due = at + Duration::from_secs(1800);
        assert_eq!(core.next_deadline(), Some(due));
        assert_eq!(
            served(&mut core, due - Duration::from_millis(1)).generation(),
            1
        );
        assert!(core.tick(due - Duration::from_millis(1)).start.is_none());
        let ahead = core.tick(due).start.expect("a renewal at its due time");
        assert_eq!(ahead.trigger, Trigger::Ahead);
        // The token in service still serves while its renewal flies.
        assert_eq!(served(&mut core, due).generation(), 1);
        let landing = Landing::Token {
            token: token(ahead.generation),
            lease: HOUR,
        };
        core.landed(ahead.generation, ahead.started, landing, due, 0);
        assert_eq!(served(&mut core, due).generation(), 2);
        let grace = due + pacing().grace;
        assert!(
            core.tick(grace - Duration::from_millis(1))
                .revoke
                .is_empty()
        );
        let tick = core.tick(grace);
        assert_eq!(
            tick.revoke
                .iter()
                .map(Token::generation)
                .collect::<Vec<_>>(),
            [1]
        );
        core.revoked(1, RevocationOutcome::Revoked, grace, 0);
        assert!(core.superseded.is_empty());
    }

    /// A token serves strictly before its expiry, counted from its login's
    /// start, never from its landing.
    #[test]
    fn a_token_expires_at_its_login_s_start_plus_its_lease() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        let landing = Landing::Token {
            token: token(first.generation),
            lease: HOUR,
        };
        core.landed(
            first.generation,
            first.started,
            landing,
            at + Duration::from_secs(5),
            0,
        );
        let end = at + HOUR;
        assert_eq!(
            served(&mut core, end - Duration::from_millis(1)).generation(),
            1
        );
        assert!(matches!(core.ask(end), Ask::Launch(start) if start.trigger == Trigger::Expired));
    }

    /// A failed login backs off, past the token's expiry too: no login
    /// starts before the back-off ends, whatever asks.
    #[test]
    fn a_failed_login_backs_off_past_expiry_too() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        core.landed(
            first.generation,
            first.started,
            Landing::Failed(LoginFailure::Unreachable),
            at,
            0,
        );
        let until = at + Duration::from_millis(500);
        assert!(matches!(
            core.ask(at + Duration::from_millis(499)),
            Ask::Refuse {
                failure: LoginFailure::Unreachable,
                ..
            }
        ));
        assert!(matches!(core.after_dead(0, at), AfterDead::Nothing));
        let second = launched(&mut core, until);
        core.landed(
            second.generation,
            second.started,
            Landing::Failed(LoginFailure::Refused { status: 400 }),
            until,
            0,
        );
        // Doubled: half of two seconds.
        assert!(matches!(
            core.ask(until + Duration::from_millis(999)),
            Ask::Refuse {
                failure: LoginFailure::Refused { status: 400 },
                ..
            }
        ));
        assert!(matches!(
            core.ask(until + Duration::from_secs(1)),
            Ask::Launch(_)
        ));
    }

    /// A burst of refusals of a young token makes one ineffective
    /// generation: the minimum age doubles once, the next login waits for
    /// it, and a refusal past it starts one (Verifiability V6 of the round
    /// behind seedwork ADR-0048).
    #[test]
    fn a_burst_of_refusals_of_a_young_token_doubles_the_minimum_age_once() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        let landing = Landing::Token {
            token: token(first.generation),
            lease: HOUR,
        };
        core.landed(first.generation, first.started, landing, at, 0);
        let young = at + Duration::from_secs(1);
        let uncured = core
            .dead(1, young)
            .expect("a young token's death is ineffective");
        assert_eq!(uncured.ineffective, 1);
        assert_eq!(uncured.min_age, Duration::from_secs(20));
        for _ in 0..100 {
            assert!(core.dead(1, young).is_none());
            assert!(matches!(core.after_dead(1, young), AfterDead::Nothing));
        }
        assert_eq!(core.min_age_now, Duration::from_secs(20));
        let past = young + Duration::from_secs(20);
        assert!(
            matches!(core.after_dead(1, past), AfterDead::Launch(start) if start.trigger == Trigger::Dead)
        );
    }

    /// A token that served before it died resets the minimum age; a
    /// renewal that lands does too.
    #[test]
    fn a_generation_that_served_resets_the_minimum_age() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let mut now = at;
        for generation in 1..=3 {
            let start = match core.ask(now) {
                Ask::Launch(start) => start,
                Ask::Refuse { retry_after, .. } => {
                    now += retry_after;
                    launched(&mut core, now)
                }
                other => panic!("{other:?}"),
            };
            assert_eq!(start.generation, generation);
            let landing = Landing::Token {
                token: token(generation),
                lease: HOUR,
            };
            core.landed(generation, start.started, landing, now, 0);
            assert!(core.dead(generation, now).is_some());
        }
        assert_eq!(core.min_age_now, Duration::from_secs(80));
        now += Duration::from_secs(80);
        let start = launched(&mut core, now);
        let landing = Landing::Token {
            token: token(start.generation),
            lease: HOUR,
        };
        core.landed(start.generation, start.started, landing, now, 0);
        assert!(
            core.dead(start.generation, now + Duration::from_secs(81))
                .is_none()
        );
        assert_eq!(core.min_age_now, pacing().min_age);
        assert_eq!(core.ineffective, 0);
        // A renewal that lands resets it as well.
        let mut core = Core::new(pacing());
        let start = launched(&mut core, at);
        core.landed(
            start.generation,
            start.started,
            Landing::Token {
                token: token(1),
                lease: HOUR,
            },
            at,
            0,
        );
        core.min_age_now = Duration::from_secs(160);
        core.ineffective = 4;
        let ahead = core.tick(at + Duration::from_secs(1800)).start.unwrap();
        core.landed(
            ahead.generation,
            ahead.started,
            Landing::Token {
                token: token(2),
                lease: HOUR,
            },
            at,
            0,
        );
        assert_eq!(core.min_age_now, pacing().min_age);
    }

    /// After a token found dead: a newer one in service, a newer login in
    /// flight, or a login started — never a token no newer than the dead.
    #[test]
    fn after_a_death_only_a_newer_token_serves() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        core.landed(
            1,
            first.started,
            Landing::Token {
                token: token(1),
                lease: HOUR,
            },
            at,
            0,
        );
        let ahead = core.tick(at + Duration::from_secs(1800)).start.unwrap();
        let later = at + Duration::from_secs(1800);
        // Dead 1 while 2 flies: join 2.
        assert!(matches!(core.after_dead(1, later), AfterDead::Join(2)));
        core.landed(
            ahead.generation,
            ahead.started,
            Landing::Token {
                token: token(2),
                lease: HOUR,
            },
            later,
            0,
        );
        assert!(matches!(core.after_dead(1, later), AfterDead::Newer(t) if t.generation() == 2));
        assert_eq!(core.newer_than(1, later).unwrap().generation(), 2);
        assert!(core.newer_than(2, later).is_err());
    }

    /// A landing of a login no longer flying, or after the credential
    /// closed, is revoked at once; a closed credential serves nothing and
    /// gives back every token it holds.
    #[test]
    fn a_stale_or_late_landing_is_revoked_and_a_closed_credential_serves_nothing() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        assert!(matches!(
            core.landed(9, at, Landing::Token { token: token(9), lease: HOUR }, at, 0),
            Landed::Revoke(t) if t.generation() == 9
        ));
        core.landed(
            first.generation,
            first.started,
            Landing::Token {
                token: token(1),
                lease: HOUR,
            },
            at,
            0,
        );
        let ahead = core.tick(at + Duration::from_secs(1800)).start.unwrap();
        let tokens = core.close();
        assert_eq!(
            tokens.iter().map(Token::generation).collect::<Vec<_>>(),
            [1]
        );
        assert!(matches!(core.ask(at), Ask::Closed));
        assert!(matches!(core.after_dead(1, at), AfterDead::Closed));
        assert!(matches!(
            core.landed(
                ahead.generation,
                ahead.started,
                Landing::Token {
                    token: token(2),
                    lease: HOUR
                },
                at,
                0
            ),
            Landed::Revoke(_)
        ));
        assert!(core.tick(at + HOUR).start.is_none());
        assert_eq!(core.next_deadline(), None);
    }

    /// A revocation that failed is tried again after a back-off; one never
    /// told back is tried again after its timeout and a grace; a superseded
    /// token that expired first is dropped and told.
    #[test]
    fn a_revocation_is_tried_until_its_token_is_gone() {
        let mut core = Core::new(pacing());
        let at = Instant::now();
        let first = launched(&mut core, at);
        core.landed(
            1,
            first.started,
            Landing::Token {
                token: token(1),
                lease: HOUR,
            },
            at,
            0,
        );
        let renew = at + Duration::from_secs(1800);
        let ahead = core.tick(renew).start.unwrap();
        core.landed(
            ahead.generation,
            renew,
            Landing::Token {
                token: token(2),
                lease: HOUR,
            },
            renew,
            0,
        );
        let grace = renew + pacing().grace;
        assert_eq!(core.tick(grace).revoke.len(), 1);
        // Not told back: again after its timeout and a grace.
        let retry = grace + pacing().timeout + pacing().grace;
        assert!(
            core.tick(retry - Duration::from_millis(1))
                .revoke
                .is_empty()
        );
        assert_eq!(core.tick(retry).revoke.len(), 1);
        // Failed after two tries: half of the twice-doubled first step.
        core.revoked(1, RevocationOutcome::Failed, retry, 0);
        assert!(
            core.tick(retry + Duration::from_millis(1999))
                .revoke
                .is_empty()
        );
        assert_eq!(core.tick(retry + Duration::from_secs(2)).revoke.len(), 1);
        // Expired first: dropped, told.
        let tick = core.tick(at + HOUR);
        assert_eq!(tick.expired, [1]);
        assert!(core.superseded.is_empty());
    }

    /// One step of a history.
    #[derive(Clone, Debug)]
    enum Step {
        Advance(u64),
        Ask,
        Land(Option<u64>),
        Dead(u8),
        AfterDead(u8),
        Tick,
        Revoked(u8),
        Close,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => prop_oneof![0..2_000u64, 2_000..120_000u64, 120_000..7_200_000u64].prop_map(Step::Advance),
            3 => Just(Step::Ask),
            3 => proptest::option::weighted(0.7, prop_oneof![Just(30u64), Just(600), Just(3_600), Just(14_400)]).prop_map(Step::Land),
            2 => (0..3u8).prop_map(Step::Dead),
            2 => (0..3u8).prop_map(Step::AfterDead),
            3 => Just(Step::Tick),
            1 => (0..5u8).prop_map(Step::Revoked),
            1 => (0..40u8).prop_map(|n| if n == 0 { Step::Close } else { Step::Tick }),
        ]
    }

    /// What a history did, counted, and its trace.
    #[derive(Debug, Default)]
    struct Activity {
        counts: BTreeMap<&'static str, u64>,
        trace: Vec<String>,
    }

    impl Activity {
        fn hit(&mut self, what: &'static str) {
            *self.counts.entry(what).or_default() += 1;
        }
    }

    fn trigger_name(trigger: Trigger) -> &'static str {
        match trigger {
            Trigger::First => "start first",
            Trigger::Ahead => "start ahead",
            Trigger::Dead => "start dead",
            Trigger::Expired => "start expired",
        }
    }

    /// Runs `steps` from a fresh core, checking the invariants after each.
    fn run(steps: &[Step], random: u64) -> Result<Activity, TestCaseError> {
        let parameters = pacing();
        let mut core = Core::new(parameters);
        let base = Instant::now();
        let mut now = base;
        let mut word = random;
        let mut activity = Activity::default();
        let mut flying: Option<Start> = None;
        let mut last_generation: Generation = 0;
        let ms = |at: Instant| at.saturating_duration_since(base).as_millis();
        for step in steps {
            word = word
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let backing_off = core.failure.is_some_and(|failure| now < failure.until);
            let mut started: Option<Start> = None;
            let line = match step {
                Step::Advance(by) => {
                    now += Duration::from_millis(*by);
                    format!("advance {by}")
                }
                Step::Ask => match core.ask(now) {
                    Ask::Serve(token) => {
                        activity.hit("served");
                        let current = core.current.as_ref().unwrap();
                        prop_assert!(now < current.expires, "a token served past its expiry");
                        format!("serve {}", token.generation())
                    }
                    Ask::Join(generation) => {
                        activity.hit("joined");
                        prop_assert_eq!(Some(generation), flying.map(|f| f.generation));
                        format!("join {generation}")
                    }
                    Ask::Launch(start) => {
                        started = Some(start);
                        format!("launch {}", start.generation)
                    }
                    Ask::Refuse {
                        failure,
                        retry_after,
                    } => {
                        activity.hit("refused");
                        prop_assert!(backing_off, "refused while not backing off");
                        format!("refuse {} {}", failure.outcome(), retry_after.as_millis())
                    }
                    Ask::Closed => {
                        activity.hit("closed ask");
                        prop_assert!(core.closed);
                        "closed".to_owned()
                    }
                },
                Step::Land(lease) => match flying.take() {
                    None => "no flight".to_owned(),
                    Some(start) => {
                        let landing = match lease {
                            Some(seconds) => Landing::Token {
                                token: token(start.generation),
                                lease: Duration::from_secs(*seconds),
                            },
                            None => Landing::Failed(LoginFailure::Unavailable { status: 503 }),
                        };
                        let had = core.current.as_ref().map(|c| c.token.generation());
                        match core.landed(start.generation, start.started, landing, now, word) {
                            Landed::Served => {
                                activity.hit("landed token");
                                let current = core.current.as_ref().unwrap();
                                prop_assert!(current.renew_at <= current.expires);
                                prop_assert!(
                                    current.renew_at.saturating_duration_since(start.started)
                                        <= parameters.renew_cap,
                                    "a renewal past its cap"
                                );
                                if had.is_some() {
                                    activity.hit("superseded");
                                }
                                format!("served {} {}", start.generation, ms(current.renew_at))
                            }
                            Landed::Failed => {
                                activity.hit("landed failure");
                                let failure = core.failure.unwrap();
                                prop_assert!(failure.until > now);
                                format!("failed {} {}", start.generation, ms(failure.until))
                            }
                            Landed::Revoke(token) => {
                                activity.hit("late landing revoked");
                                prop_assert!(core.closed);
                                format!("revoke late {}", token.generation())
                            }
                            Landed::Stale => {
                                prop_assert!(core.closed);
                                "stale".to_owned()
                            }
                        }
                    }
                },
                Step::Dead(which) => {
                    let generation = core
                        .current
                        .as_ref()
                        .map_or(0, |c| c.token.generation())
                        .saturating_sub(u64::from(*which));
                    let min_age_before = core.min_age_now;
                    match core.dead(generation, now) {
                        Some(uncured) => {
                            activity.hit("ineffective");
                            prop_assert_eq!(
                                uncured.min_age,
                                (min_age_before * 2).min(parameters.min_age_cap)
                            );
                            format!("uncured {generation} {}", uncured.min_age.as_secs())
                        }
                        None => format!("dead {generation}"),
                    }
                }
                Step::AfterDead(which) => {
                    let refused = last_generation.saturating_sub(u64::from(*which));
                    match core.after_dead(refused, now) {
                        AfterDead::Newer(token) => {
                            activity.hit("newer");
                            prop_assert!(token.generation() > refused);
                            format!("newer {refused} {}", token.generation())
                        }
                        AfterDead::Join(generation) => {
                            activity.hit("joined newer");
                            prop_assert!(generation > refused);
                            format!("join newer {generation}")
                        }
                        AfterDead::Launch(start) => {
                            started = Some(start);
                            format!("launch after dead {}", start.generation)
                        }
                        AfterDead::Nothing => {
                            activity.hit("nothing newer");
                            "nothing".to_owned()
                        }
                        AfterDead::Closed => "closed".to_owned(),
                    }
                }
                Step::Tick => {
                    let tick = core.tick(now);
                    if let Some(start) = tick.start {
                        started = Some(start);
                    }
                    if !tick.revoke.is_empty() {
                        activity.hit("revocation");
                    }
                    if !tick.expired.is_empty() {
                        activity.hit("expired unrevoked");
                    }
                    prop_assert!(
                        core.superseded.iter().all(|s| now < s.expires),
                        "an expired superseded token kept"
                    );
                    format!(
                        "tick {:?} {:?}",
                        tick.revoke
                            .iter()
                            .map(Token::generation)
                            .collect::<Vec<_>>(),
                        tick.expired
                    )
                }
                Step::Revoked(n) => match core.superseded.first().map(|s| s.token.generation()) {
                    None => "none to revoke".to_owned(),
                    Some(generation) => {
                        let outcome = match n {
                            0 => RevocationOutcome::Revoked,
                            1 => RevocationOutcome::AlreadyDead,
                            2 => RevocationOutcome::NotGranted,
                            _ => RevocationOutcome::Failed,
                        };
                        if outcome == RevocationOutcome::Failed {
                            activity.hit("revocation failed");
                        }
                        core.revoked(generation, outcome, now, word);
                        format!("revoked {generation} {outcome:?}")
                    }
                },
                Step::Close => {
                    activity.hit("close");
                    let tokens = core.close();
                    format!(
                        "close {:?}",
                        tokens.iter().map(Token::generation).collect::<Vec<_>>()
                    )
                }
            };
            if let Some(start) = started {
                activity.hit(trigger_name(start.trigger));
                prop_assert!(flying.is_none(), "two logins in flight");
                prop_assert!(!backing_off, "a login started while backing off");
                prop_assert!(!core.closed, "a login started after the close");
                prop_assert!(start.generation > last_generation, "a generation reused");
                last_generation = start.generation;
                flying = Some(start);
            }
            prop_assert!(core.min_age_now >= parameters.min_age);
            prop_assert!(core.min_age_now <= parameters.min_age_cap);
            if let Some(current) = &core.current {
                prop_assert!(
                    core.superseded
                        .iter()
                        .all(|s| s.token.generation() < current.token.generation()),
                    "a superseded token newer than the one in service"
                );
            }
            activity.trace.push(format!("{} {line}", ms(now)));
        }
        Ok(activity)
    }

    proptest! {
        #![proptest_config(Config::with_cases(512))]

        #[test]
        fn no_history_breaks_the_core_s_invariants(
            steps in proptest::collection::vec(step(), 1..160),
            random in any::<u64>(),
        ) {
            run(&steps, random)?;
        }
    }

    fn histories() -> Vec<Activity> {
        let mut runner = TestRunner::deterministic();
        let strategy = (proptest::collection::vec(step(), 60..160), any::<u64>());
        (0..300)
            .map(|_| {
                let (steps, random) = strategy.new_tree(&mut runner).unwrap().current();
                run(&steps, random).unwrap()
            })
            .collect()
    }

    /// The histories exercise every path the invariants speak of, on a
    /// runner whose seed is fixed.
    #[test]
    fn the_histories_exercise_every_path() {
        let mut total: BTreeMap<&'static str, u64> = BTreeMap::new();
        for activity in histories() {
            for (what, count) in activity.counts {
                *total.entry(what).or_default() += count;
            }
        }
        for path in [
            "served",
            "joined",
            "refused",
            "closed ask",
            "landed token",
            "superseded",
            "landed failure",
            "late landing revoked",
            "ineffective",
            "newer",
            "joined newer",
            "nothing newer",
            "revocation",
            "revocation failed",
            "expired unrevoked",
            "close",
            "start first",
            "start ahead",
            "start dead",
            "start expired",
        ] {
            assert!(
                total.get(path).copied().unwrap_or(0) > 0,
                "never {path}: {total:?}"
            );
        }
    }

    /// The core's behaviour over 300 histories, pinned: what it serves,
    /// starts, revokes and backs off to after each step. A change that is
    /// to keep the behaviour keeps the digest; one that changes it pins the
    /// new digest with its reason.
    #[test]
    fn the_core_s_behaviour_is_pinned() {
        let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
        for activity in histories() {
            for line in activity.trace {
                for byte in line.bytes().chain(std::iter::once(b'\n')) {
                    digest ^= u64::from(byte);
                    digest = digest.wrapping_mul(0x0000_0100_0000_01b3);
                }
            }
        }
        assert_eq!(digest, PINNED, "the core's behaviour changed: {digest}");
    }

    const PINNED: u64 = 5_875_998_743_893_022_085;
}
