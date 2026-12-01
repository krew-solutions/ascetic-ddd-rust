//! A credential that logs in to Vault itself and keeps its token alive
//! (seedwork ADR-0048), under the `login` feature.
//!
//! A process holds one such [`Credential`] per KMS and shares it among
//! every service that speaks to that KMS. The credential logs in with a
//! [`Proof`] the application reads — an AppRole `secret_id`, a JWT, a
//! Kubernetes service account's token, a client certificate — and keeps
//! the token the KMS gives:
//!
//! - **ahead of its lease**, it logs in again, at a share of the lease
//!   drawn per token, capped, the jitter applied after the cap, and
//!   revokes the token it replaced once a grace for the calls under it is
//!   past, tried again until the KMS says it is gone;
//! - **when the KMS refuses a token its own `lookup-self`** — expired,
//!   revoked, unknown — it drops the token and logs in at once, and the
//!   operation that found it runs once more under the new one; a token
//!   that dies younger than a minimum age makes its generation
//!   ineffective, and the next login waits, doubling the age once per
//!   such generation;
//! - **a failed login backs off**, half its doubled step and a random part
//!   of the other half, past the token's expiry too; a caller waits for a
//!   login in flight within a bound of its own, the login going on;
//! - **a login is verified** by the new token's own `lookup-self`, and a
//!   lease below a floor is refused.
//!
//! Its token never leaves the credential but in a request, and the
//! credential's calls go out through a transport the application builds
//! for the KMS alone: a login's client comes with its proof, and every
//! other call — the operations, `lookup-self`, `revoke-self` — through the
//! transport given to [`start`].
//!
//! Time is tokio's clock, which a test pauses; randomness is a seed drawn
//! once from the operating system. The pure core holds the rules; the
//! shell runs the logins on the runtime that asked.

mod core;
mod pacing;
mod shell;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::{Value, json};

pub use self::pacing::{InvalidLoginParameters, LONGEST, LoginPacing, LoginParameters};
use super::VaultTransport;
use super::credential::Credential;
use crate::error::{BoxError, Error, LoginFailure};

/// What a credential logs in with: read anew at every login, so that a
/// proof rotated where it is delivered — a projected token, a rewritten
/// `secret_id` — is the one sent.
pub trait Proof: Send + Sync + 'static {
    /// The client the login goes out through: built by the application for
    /// the KMS alone, and, for a certificate's login, carrying the
    /// certificate.
    type Client: VaultTransport + 'static;

    /// The proof as it stands now.
    fn present(&self) -> BoxFuture<'_, Result<Presented<Self::Client>, ProofError>>;
}

/// Why a proof could not be presented.
#[derive(Debug)]
#[non_exhaustive]
pub enum ProofError {
    /// It could not be read where it is delivered.
    Unreadable(BoxError),
}

impl fmt::Display for ProofError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProofError::Unreadable(error) => write!(f, "the proof could not be read: {error}"),
        }
    }
}

impl std::error::Error for ProofError {}

/// A proof presented for one login: the client the login goes through, the
/// auth method's mount, the login's body, and whether the proof is stale by
/// the application's clock — read without verifying it, a label of the
/// answer only, never a reason not to send it (seedwork ADR-0048). Its
/// `Debug` shows the mount and the label only.
pub struct Presented<C> {
    client: C,
    mount: String,
    body: Value,
    stale: bool,
}

impl<C> Presented<C> {
    /// An AppRole login on `mount`: its `role_id` and `secret_id`.
    pub fn approle(client: C, mount: impl Into<String>, role_id: &str, secret_id: &str) -> Self {
        Self::of(
            client,
            mount,
            json!({ "role_id": role_id, "secret_id": secret_id }),
        )
    }

    /// A JWT login on `mount`, as `role`.
    pub fn jwt(client: C, mount: impl Into<String>, role: &str, jwt: &str) -> Self {
        Self::of(client, mount, json!({ "role": role, "jwt": jwt }))
    }

    /// A Kubernetes login on `mount`, as `role`, with the service account's
    /// token: the body of a JWT login, the KMS asking the cluster's API.
    pub fn kubernetes(client: C, mount: impl Into<String>, role: &str, jwt: &str) -> Self {
        Self::of(client, mount, json!({ "role": role, "jwt": jwt }))
    }

    /// A certificate login on `mount`: the client carries the certificate;
    /// `name` picks the role, or the KMS matches one.
    pub fn cert(client: C, mount: impl Into<String>, name: Option<&str>) -> Self {
        let body = name.map_or_else(|| json!({}), |name| json!({ "name": name }));
        Self::of(client, mount, body)
    }

    fn of(client: C, mount: impl Into<String>, body: Value) -> Self {
        Presented {
            client,
            mount: mount.into().trim_matches('/').to_owned(),
            body,
            stale: false,
        }
    }

    /// The same proof, labelled stale or not by the application's clock.
    #[must_use]
    pub fn stale(self, stale: bool) -> Self {
        Presented { stale, ..self }
    }
}

impl<C> fmt::Debug for Presented<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Presented")
            .field("mount", &self.mount)
            .field("stale", &self.stale)
            .finish_non_exhaustive()
    }
}

/// What started a login.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Trigger {
    /// The credential's first.
    First,
    /// The token in service is due for renewal.
    Ahead,
    /// The KMS refused the token in service its own `lookup-self`.
    Dead,
    /// No token in service: expired, or every login before failed.
    Expired,
}

/// A login, told when it landed.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct LoginTold {
    /// What started it.
    pub trigger: Trigger,
    /// Its generation.
    pub generation: u64,
    /// The lease granted, or why there is none.
    pub outcome: Result<Duration, LoginFailure>,
    /// How long it took.
    pub latency: Duration,
    /// The KMS took a proof stale by the application's clock: the clock,
    /// not the proof, is to be looked at.
    pub clock_skew: bool,
}

/// What became of a superseded token's revocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RevocationOutcome {
    /// The KMS revoked it.
    Revoked,
    /// The KMS refused it, and refuses its own `lookup-self`: already gone.
    AlreadyDead,
    /// The KMS refused it and still takes it: the identity lacks the grant
    /// of `revoke-self`. It lives to its expiry.
    NotGranted,
    /// The KMS could not be reached, or answered otherwise: tried again.
    Failed,
    /// It expired before a revocation was answered.
    Expired,
}

/// A revocation, told when it was answered.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Revocation {
    /// The token's generation.
    pub generation: u64,
    /// What became of it.
    pub outcome: RevocationOutcome,
}

/// A generation that did not cure: its token found dead younger than the
/// minimum age.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Uncured {
    /// The generation.
    pub generation: u64,
    /// How many in a row.
    pub ineffective: u32,
    /// The minimum age now, which the next login waits for.
    pub min_age: Duration,
}

/// The policies a token a login landed carries, as its own `lookup-self`
/// answered (seedwork ADR-0049): those its role attached (`policies`) and
/// those its identity — an entity, a group — carries (`identity_policies`).
/// A host compares them with what it declares; a policy attached elsewhere,
/// an operator's grant or a group's, outranks its own on a path it names
/// exactly, and is seen here or nowhere.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PoliciesTold {
    /// The token's own policies.
    pub policies: Vec<String>,
    /// The policies of its identity.
    pub identity_policies: Vec<String>,
}

/// What a credential tells of its logins, for counts and alerts: every
/// method has a body, so that one added later breaks no observer.
pub trait LoginObserver: Send + Sync {
    /// A login landed.
    fn logged(&self, _told: &LoginTold) {}
    /// A superseded token's revocation was answered.
    fn revoked(&self, _told: &Revocation) {}
    /// A generation did not cure.
    fn uncured(&self, _told: &Uncured) {}
    /// A login's token, verified, carries these policies.
    fn policies(&self, _told: &PoliciesTold) {}
}

/// An observer told nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoObserver;

impl LoginObserver for NoObserver {}

/// A credential at `addr` logging in with `proof`, its other calls through
/// `transport`, paced by `pacing`, telling `observer`. The first login
/// starts at once on the current runtime, if there is one; otherwise at
/// the first call.
///
/// # Errors
/// [`Error::Entropy`] when the operating system gives no randomness for
/// the seed.
pub fn start<P: Proof, T: VaultTransport + 'static>(
    addr: impl Into<String>,
    proof: P,
    transport: T,
    pacing: LoginPacing,
    observer: Arc<dyn LoginObserver>,
) -> Result<Credential, Error> {
    let seed = getrandom::u64().map_err(Error::Entropy)?;
    Ok(start_seeded(addr, proof, transport, pacing, observer, seed))
}

/// [`start`] with a seed of the caller's: for tests, which replay a
/// credential's draws. Never in an application's own code.
#[doc(hidden)]
pub fn start_seeded<P: Proof, T: VaultTransport + 'static>(
    addr: impl Into<String>,
    proof: P,
    transport: T,
    pacing: LoginPacing,
    observer: Arc<dyn LoginObserver>,
    seed: u64,
) -> Credential {
    Credential::of(shell::Source::start(
        super::credential::normalized(addr.into()),
        proof,
        Arc::new(super::transport::Shared(Arc::new(transport))),
        pacing.parameters(),
        observer,
        seed,
    ))
}
