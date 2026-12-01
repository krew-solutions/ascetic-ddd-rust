//! The shell of a credential's login (seedwork ADR-0048): the core under a
//! mutex never held across an await, a `watch` per login its waiters join,
//! the logins and revocations spawned on the runtime that asked, a tick
//! that renews and revokes on time.
//!
//! A login's landing is made once, by its task or by its drop — a panic, a
//! runtime's end, a runtime that never ran it — through a guard, as dek's
//! draws are (seedwork ADR-0039): a login that never lands would hold the
//! credential's one flight for good.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use serde_json::Value;
use tokio::sync::{Notify, watch};

use super::core::{AfterDead, Ask, Core, Generation, Landed, Landing, Start};
use super::pacing::LoginParameters;
use super::{
    LoginObserver, LoginTold, PoliciesTold, Presented, Proof, Revocation, RevocationOutcome,
};
use crate::error::{Error, LoginFailure};
use crate::vault::credential::{Token, TokenSource};
use crate::vault::transport::{DynTransport, VaultRequest, VaultTransport};

/// The time, as tokio keeps it: a paused clock moves it.
fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

fn unauthenticated(failure: LoginFailure, retry_after: Option<Duration>) -> Error {
    Error::Unauthenticated {
        failure,
        retry_after,
    }
}

/// What a login came to, and whether the KMS took a proof the application
/// thought stale.
struct Attempt {
    landing: Landing,
    clock_skew: bool,
}

impl Attempt {
    fn failed(failure: LoginFailure) -> Self {
        Attempt {
            landing: Landing::Failed(failure),
            clock_skew: false,
        }
    }
}

struct State {
    core: Core,
    /// The waiters of each login in flight, woken at its landing.
    flights: HashMap<Generation, watch::Sender<()>>,
}

impl State {
    /// The core decided `start`: its waiters wait on this.
    fn decided(&mut self, start: &Start) -> watch::Receiver<()> {
        let (landing, waiter) = watch::channel(());
        self.flights.insert(start.generation, landing);
        waiter
    }

    /// A waiter of the login of `generation` in flight.
    fn join(&self, generation: Generation) -> Option<watch::Receiver<()>> {
        self.flights.get(&generation).map(watch::Sender::subscribe)
    }
}

/// A credential that logs in: the [`TokenSource`] of [`super::start`].
pub(crate) struct Source<P: Proof> {
    me: Weak<Source<P>>,
    addr: String,
    proof: P,
    transport: Arc<dyn DynTransport>,
    parameters: LoginParameters,
    observer: Arc<dyn LoginObserver>,
    state: Mutex<State>,
    seed: u64,
    counter: AtomicU64,
    tick: Arc<Notify>,
    ticking: Arc<AtomicBool>,
    ready: watch::Sender<bool>,
}

impl<P: Proof> Source<P> {
    /// The credential, its first login started at once on the current
    /// runtime, if there is one.
    pub(crate) fn start(
        addr: String,
        proof: P,
        transport: Arc<dyn DynTransport>,
        parameters: LoginParameters,
        observer: Arc<dyn LoginObserver>,
        seed: u64,
    ) -> Arc<Self> {
        let source = Arc::new_cyclic(|me| Source {
            me: me.clone(),
            addr,
            proof,
            transport,
            parameters,
            observer,
            state: Mutex::new(State {
                core: Core::new(parameters),
                flights: HashMap::new(),
            }),
            seed,
            counter: AtomicU64::new(0),
            tick: Arc::new(Notify::new()),
            ticking: Arc::new(AtomicBool::new(false)),
            ready: watch::channel(false).0,
        });
        if tokio::runtime::Handle::try_current().is_ok() {
            let first = {
                let mut state = source.lock();
                let start = state.core.begin(now());
                if let Some(start) = &start {
                    state.decided(start);
                }
                start
            };
            if let Some(start) = first {
                source.launch(start);
            }
        }
        source
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next random word: SplitMix64 over the seed and the count.
    fn random(&self) -> u64 {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let mut z = self
            .seed
            .wrapping_add(n.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// The token in service after a waiter of a login woke — or its wait
    /// ended first: [`LoginFailure::Waiting`], the login going on.
    async fn served_after(&self, landing: Option<watch::Receiver<()>>) -> Result<Token, Error> {
        if let Some(mut landing) = landing
            && tokio::time::timeout(self.parameters.wait, landing.changed())
                .await
                .is_err()
        {
            return Err(unauthenticated(LoginFailure::Waiting, None));
        }
        let ask = {
            let mut state = self.lock();
            let ask = state.core.ask(now());
            if let Ask::Launch(start) = &ask {
                state.decided(start);
            }
            ask
        };
        match ask {
            Ask::Serve(token) => Ok(token),
            Ask::Refuse {
                failure,
                retry_after,
            } => Err(unauthenticated(failure, Some(retry_after))),
            Ask::Closed => Err(unauthenticated(LoginFailure::Closed, None)),
            Ask::Launch(start) => {
                self.launch(start);
                Err(unauthenticated(LoginFailure::Waiting, None))
            }
            Ask::Join(_) => Err(unauthenticated(LoginFailure::Waiting, None)),
        }
    }

    /// A token newer than `refused` after a waiter of a login woke.
    async fn newer_after(
        &self,
        landing: Option<watch::Receiver<()>>,
        refused: Generation,
    ) -> Result<Token, Error> {
        if let Some(mut landing) = landing
            && tokio::time::timeout(self.parameters.wait, landing.changed())
                .await
                .is_err()
        {
            return Err(unauthenticated(LoginFailure::Waiting, None));
        }
        match self.lock().core.newer_than(refused, now()) {
            Ok(token) => Ok(token),
            Err(Some((failure, retry_after))) => Err(unauthenticated(failure, Some(retry_after))),
            Err(None) => Err(unauthenticated(LoginFailure::Waiting, None)),
        }
    }

    /// Starts login `start` on the current runtime, after the lock was
    /// released; landed [`LoginFailure::Unspawned`] when no runtime would
    /// run it.
    fn launch(&self, start: Start) {
        let Some(me) = self.me.upgrade() else {
            return;
        };
        let lands: Weak<dyn Lands> = Arc::downgrade(&me) as Weak<Self>;
        let guard = Guard {
            source: lands,
            start,
            on_drop: LoginFailure::Unspawned,
            landed: false,
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            drop(guard);
            return;
        };
        me.ensure_tick_on(&runtime);
        runtime.spawn(async move {
            let mut guard = guard;
            guard.on_drop = LoginFailure::Abandoned;
            let attempt = tokio::time::timeout(me.parameters.timeout, me.log_in(start.generation))
                .await
                .unwrap_or_else(|_| Attempt::failed(LoginFailure::Abandoned));
            guard.land(attempt);
        });
    }

    /// One login: the proof presented, sent through its client, the token
    /// it gives verified by its own `lookup-self` through the credential's
    /// transport; a token refused there, or of a lease below the floor, is
    /// revoked at once.
    async fn log_in(&self, generation: Generation) -> Attempt {
        let Ok(Presented {
            client,
            mount,
            body,
            stale,
        }) = self.proof.present().await
        else {
            return Attempt::failed(LoginFailure::Proof);
        };
        let url = format!("{}/v1/auth/{mount}/login", self.addr);
        // A login ignores `X-Vault-Token`, absent, empty or revoked
        // (measured, seedwork ADR-0048): none is sent.
        let Ok(response) = client
            .send(VaultRequest::new("POST", url, "", Some(body)))
            .await
        else {
            return Attempt::failed(LoginFailure::Unreachable);
        };
        match response.status {
            status if (200..300).contains(&status) => {}
            status @ 400..=499 if status != 412 && status != 429 => {
                return Attempt::failed(if stale {
                    LoginFailure::ProofStale { status }
                } else {
                    LoginFailure::Refused { status }
                });
            }
            status => return Attempt::failed(LoginFailure::Unavailable { status }),
        }
        let Some((secret, lease)) = issued(response.body) else {
            return Attempt::failed(LoginFailure::Malformed);
        };
        let token = Token::new(secret, generation);
        if lease < self.parameters.lease_floor {
            self.revoke(&token).await;
            return Attempt::failed(LoginFailure::LeaseTooShort {
                lease_seconds: lease.as_secs(),
            });
        }
        match self.landing_lookup(&token).await {
            Ok(Some(policies)) => {
                self.observer.policies(&policies);
                Attempt {
                    landing: Landing::Token { token, lease },
                    clock_skew: stale,
                }
            }
            Ok(None) => {
                self.revoke(&token).await;
                Attempt::failed(LoginFailure::Unverified)
            }
            Err(failure) => {
                self.revoke(&token).await;
                Attempt::failed(failure)
            }
        }
    }

    /// A token just landed, by its own `lookup-self`: the policies it
    /// carries when the KMS takes it (seedwork ADR-0049), `None` when the KMS
    /// refuses it.
    async fn landing_lookup(&self, token: &Token) -> Result<Option<PoliciesTold>, LoginFailure> {
        let url = format!("{}/v1/auth/token/lookup-self", self.addr);
        match self
            .transport
            .send_owned("GET", url, token.clone(), None)
            .await
        {
            Ok(response) if (200..300).contains(&response.status) => {
                let data = response.body.as_ref().and_then(|body| body.get("data"));
                let names = |field: &str| -> Vec<String> {
                    data.and_then(|data| data.get(field))
                        .and_then(serde_json::Value::as_array)
                        .map(|names| {
                            names
                                .iter()
                                .filter_map(serde_json::Value::as_str)
                                .map(str::to_owned)
                                .collect()
                        })
                        .unwrap_or_default()
                };
                Ok(Some(PoliciesTold {
                    policies: names("policies"),
                    identity_policies: names("identity_policies"),
                }))
            }
            Ok(response) if response.status == 403 => Ok(None),
            Ok(response) => Err(LoginFailure::Unavailable {
                status: response.status,
            }),
            Err(_) => Err(LoginFailure::Unreachable),
        }
    }

    /// Whether the KMS still takes `token`, by its own `lookup-self`.
    async fn lookup_self(&self, token: &Token) -> Result<bool, LoginFailure> {
        let url = format!("{}/v1/auth/token/lookup-self", self.addr);
        match self
            .transport
            .send_owned("GET", url, token.clone(), None)
            .await
        {
            Ok(response) if (200..300).contains(&response.status) => Ok(true),
            Ok(response) if response.status == 403 => Ok(false),
            Ok(response) => Err(LoginFailure::Unavailable {
                status: response.status,
            }),
            Err(_) => Err(LoginFailure::Unreachable),
        }
    }

    /// Revokes `token` by its own `revoke-self`; a `403` is read by its
    /// `lookup-self`: refused there too, it was already gone; taken, the
    /// grant is missing (measured, seedwork ADR-0048).
    async fn revoke(&self, token: &Token) -> RevocationOutcome {
        let url = format!("{}/v1/auth/token/revoke-self", self.addr);
        match self
            .transport
            .send_owned("POST", url, token.clone(), None)
            .await
        {
            Ok(response) if (200..300).contains(&response.status) => RevocationOutcome::Revoked,
            Ok(response) if response.status == 403 => match self.lookup_self(token).await {
                Ok(false) => RevocationOutcome::AlreadyDead,
                Ok(true) => RevocationOutcome::NotGranted,
                Err(_) => RevocationOutcome::Failed,
            },
            Ok(_) | Err(_) => RevocationOutcome::Failed,
        }
    }

    /// Revokes `token` on the current runtime, its outcome told to the core
    /// and the observer.
    fn revoke_soon(&self, token: Token) {
        let (Some(me), Ok(runtime)) = (self.me.upgrade(), tokio::runtime::Handle::try_current())
        else {
            return;
        };
        runtime.spawn(async move {
            let outcome = tokio::time::timeout(me.parameters.timeout, me.revoke(&token))
                .await
                .unwrap_or(RevocationOutcome::Failed);
            let generation = token.generation();
            let random = me.random();
            me.lock().core.revoked(generation, outcome, now(), random);
            me.tick.notify_one();
            me.observer.revoked(&Revocation {
                generation,
                outcome,
            });
        });
    }

    /// The login `start` landed `attempt`: the core told under the lock,
    /// its waiters woken, the tick re-armed; the observer told after.
    fn land_login(&self, start: Start, attempt: Attempt) {
        let at = now();
        let random = self.random();
        let outcome = match &attempt.landing {
            Landing::Token { lease, .. } => Ok(*lease),
            Landing::Failed(failure) => Err(*failure),
        };
        let (landed, waiters) = {
            let mut state = self.lock();
            let landed =
                state
                    .core
                    .landed(start.generation, start.started, attempt.landing, at, random);
            (landed, state.flights.remove(&start.generation))
        };
        if let Some(waiters) = waiters {
            waiters.send_replace(());
        }
        self.tick.notify_one();
        match landed {
            Landed::Served => {
                self.ready.send_replace(true);
            }
            Landed::Revoke(token) => self.revoke_soon(token),
            Landed::Failed | Landed::Stale => {}
        }
        self.observer.logged(&LoginTold {
            trigger: start.trigger,
            generation: start.generation,
            outcome,
            latency: at.saturating_duration_since(start.started),
            clock_skew: attempt.clock_skew,
        });
    }

    /// Starts the tick on the current runtime unless one runs.
    fn ensure_tick(&self) {
        if let (Some(me), Ok(runtime)) = (self.me.upgrade(), tokio::runtime::Handle::try_current())
        {
            me.ensure_tick_on(&runtime);
        }
    }

    /// The task that renews and revokes on time: one at a time, its end —
    /// the credential gone, the runtime shut down — lets the next call
    /// start another.
    fn ensure_tick_on(self: &Arc<Self>, runtime: &tokio::runtime::Handle) {
        if self.ticking.swap(true, Ordering::AcqRel) {
            return;
        }
        let ticking = Ticking(Arc::clone(&self.ticking));
        let (source, tick) = (Arc::downgrade(self), Arc::clone(&self.tick));
        runtime.spawn(async move {
            let _ticking = ticking;
            loop {
                let next = {
                    let Some(source) = source.upgrade() else {
                        return;
                    };
                    source.lock().core.next_deadline()
                };
                match next {
                    Some(at) => {
                        tokio::select! {
                            () = tokio::time::sleep_until(tokio::time::Instant::from_std(at)) => {}
                            () = tick.notified() => {}
                        }
                    }
                    None => tick.notified().await,
                }
                let Some(source) = source.upgrade() else {
                    return;
                };
                source.on_tick();
            }
        });
    }

    /// What time brought: a renewal launched, tokens revoked, expired ones
    /// told.
    fn on_tick(&self) {
        let tick = {
            let mut state = self.lock();
            let tick = state.core.tick(now());
            if let Some(start) = &tick.start {
                state.decided(start);
            }
            tick
        };
        if let Some(start) = tick.start {
            self.launch(start);
        }
        for token in tick.revoke {
            self.revoke_soon(token);
        }
        for generation in tick.expired {
            self.observer.revoked(&Revocation {
                generation,
                outcome: RevocationOutcome::Expired,
            });
        }
    }
}

impl<P: Proof> Drop for Source<P> {
    /// A tick waiting with nothing due wakes, finds the credential gone and
    /// ends.
    fn drop(&mut self) {
        self.tick.notify_one();
    }
}

impl<P: Proof> TokenSource for Source<P> {
    fn addr(&self) -> &str {
        &self.addr
    }

    fn transport(&self) -> Option<&dyn DynTransport> {
        Some(self.transport.as_ref())
    }

    fn token(&self) -> BoxFuture<'_, Result<Token, Error>> {
        Box::pin(async move {
            self.ensure_tick();
            let (ask, landing) = {
                let mut state = self.lock();
                let ask = state.core.ask(now());
                let landing = match &ask {
                    Ask::Launch(start) => Some(state.decided(start)),
                    Ask::Join(generation) => state.join(*generation),
                    Ask::Serve(_) | Ask::Refuse { .. } | Ask::Closed => None,
                };
                (ask, landing)
            };
            match ask {
                Ask::Serve(token) => Ok(token),
                Ask::Refuse {
                    failure,
                    retry_after,
                } => Err(unauthenticated(failure, Some(retry_after))),
                Ask::Closed => Err(unauthenticated(LoginFailure::Closed, None)),
                Ask::Launch(start) => {
                    self.launch(start);
                    self.served_after(landing).await
                }
                Ask::Join(_) => self.served_after(landing).await,
            }
        })
    }

    fn dead(&self, token: &Token) {
        let uncured = self.lock().core.dead(token.generation(), now());
        self.tick.notify_one();
        if let Some(uncured) = uncured {
            self.observer.uncured(&uncured);
        }
    }

    fn after_dead<'a>(&'a self, refused: &'a Token) -> BoxFuture<'a, Option<Result<Token, Error>>> {
        Box::pin(async move {
            self.dead(refused);
            let generation = refused.generation();
            let (after, landing) = {
                let mut state = self.lock();
                let after = state.core.after_dead(generation, now());
                let landing = match &after {
                    AfterDead::Launch(start) => Some(state.decided(start)),
                    AfterDead::Join(flying) => state.join(*flying),
                    AfterDead::Newer(_) | AfterDead::Nothing | AfterDead::Closed => None,
                };
                (after, landing)
            };
            match after {
                AfterDead::Newer(token) => Some(Ok(token)),
                AfterDead::Nothing => None,
                AfterDead::Closed => Some(Err(unauthenticated(LoginFailure::Closed, None))),
                AfterDead::Launch(start) => {
                    self.launch(start);
                    Some(self.newer_after(landing, generation).await)
                }
                AfterDead::Join(_) => Some(self.newer_after(landing, generation).await),
            }
        })
    }

    fn ready(&self) -> BoxFuture<'_, ()> {
        let mut ready = self.ready.subscribe();
        Box::pin(async move {
            // The sender lives as long as the credential: an error is its
            // end, and nothing is left to wait for.
            let _ = ready.wait_for(|ready| *ready).await;
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let tokens = self.lock().core.close();
            self.tick.notify_one();
            let revocations = tokens.iter().map(|token| async move {
                let outcome = self.revoke(token).await;
                self.observer.revoked(&Revocation {
                    generation: token.generation(),
                    outcome,
                });
            });
            // Bounded: a KMS that hangs must not hold a process's stop.
            let _ = tokio::time::timeout(
                self.parameters.timeout,
                futures::future::join_all(revocations),
            )
            .await;
        })
    }

    fn kind(&self) -> &'static str {
        "login"
    }
}

/// The token and the lease a login's answer carries: `auth.client_token`
/// and `auth.lease_duration`; `None` without either. The token's text is
/// taken out of the answer, which goes.
fn issued(body: Option<Value>) -> Option<(String, Duration)> {
    let mut body = body?;
    let auth = body.get_mut("auth")?;
    let lease = auth.get("lease_duration")?.as_u64()?;
    match auth.get_mut("client_token")?.take() {
        Value::String(secret) if !secret.is_empty() => Some((secret, Duration::from_secs(lease))),
        _ => None,
    }
}

/// What lands a login: the credential, seen without its proof's type, so
/// that a guard's drop can land it.
trait Lands: Send + Sync {
    fn land(&self, start: Start, attempt: Attempt);
}

impl<P: Proof> Lands for Source<P> {
    fn land(&self, start: Start, attempt: Attempt) {
        self.land_login(start, attempt);
    }
}

/// A login's landing, made once: by its task, or by its drop.
struct Guard {
    source: Weak<dyn Lands>,
    start: Start,
    on_drop: LoginFailure,
    landed: bool,
}

impl Guard {
    fn land(&mut self, attempt: Attempt) {
        self.landed = true;
        if let Some(source) = self.source.upgrade() {
            source.land(self.start, attempt);
        }
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !self.landed {
            let failure = self.on_drop;
            self.land(Attempt::failed(failure));
        }
    }
}

/// The tick's run, which lets the next call start another when it ends.
struct Ticking(Arc<AtomicBool>);

impl Drop for Ticking {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_login_s_answer_gives_its_token_and_lease_or_nothing() {
        let answer = json!({ "auth": { "client_token": "s.t", "lease_duration": 3600 } });
        assert_eq!(
            issued(Some(answer)),
            Some(("s.t".to_owned(), Duration::from_secs(3600)))
        );
        for garbled in [
            json!({ "auth": { "lease_duration": 3600 } }),
            json!({ "auth": { "client_token": "s.t" } }),
            json!({ "auth": { "client_token": "", "lease_duration": 3600 } }),
            json!({ "auth": { "client_token": "s.t", "lease_duration": "1h" } }),
            json!({ "data": {} }),
        ] {
            assert_eq!(issued(Some(garbled.clone())), None, "{garbled}");
        }
        assert_eq!(issued(None), None);
    }
}
