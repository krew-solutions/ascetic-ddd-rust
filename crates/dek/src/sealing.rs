//! The sealing of a bus's channels: one envelope stage per channel, each
//! over a KMS instance that serves the channel as its derivation context,
//! its opening end keeping the keys it unwraps (ADR-0017 decision 2,
//! ADR-0039 slice 4).
//!
//! A producer takes the stage of the channel it writes on its way out, a
//! consumer the stage of the channel it reads on its way in; a data key
//! drawn for a channel unwraps there and nowhere else, and a policy at the
//! KMS may pin the context a caller passes. The stages are built up front,
//! from the channels a service's contracts name — the same text at both
//! ends — so that a channel nobody declared is not sealed under a context
//! nobody admits: [`Sealing::of`] answers `None` for it, and a composition
//! root refuses to start rather than seal under a typo.
//!
//! The KMS behind a stage is the caller's to name: Vault Transit on the
//! bus's mount under the service's own identity as the service runs, the
//! PostgreSQL adapter in a component test — both serving the channel as the
//! context, both making no key, which is custody's. The stage's parameters
//! are the deployment's: how many messages and how long one data key serves
//! at the sealing end, how long an unwrapped key is kept at the opening end.
//!
//! An inbox that receives several channels has one subscriber for every
//! row, and `through` takes one stage: [`Sealing::by_destination`] gives
//! that stage — [`ByDestination`], which reads the row's `destination`,
//! the intake's name for the channel it received on, and delegates to the
//! stage of the channel the row was sealed under (ADR-0018).

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use ascetic_ddd_bus::{
    BoxError, Dependencies, Dependency, Dependent, Message, Permanent, Stage, uri,
};
use ascetic_ddd_kms::KeyManagementService;
use ascetic_ddd_session::SessionPool;
use futures::future::BoxFuture;

use crate::draws::{Held, causes};
use crate::opens::OpeningState;
use crate::stage::{EnvelopeStage, Pacing, Reuse, TenantGrammar, any_tenant};
use crate::told::StageObserver;
use crate::unwraps::Opening;

/// The entries an opening end holds by default.
const KEYS: usize = 16_384;
use crate::supply::InvalidParameters;

/// The header an inbox row goes out with: the channel it was received on.
const DESTINATION: &str = "destination";

/// The stage's parameters: deployment configuration, bounded from the
/// security side — the window after an off-boarding in which a key already
/// drawn or unwrapped still serves is the reuse's lifetime plus the
/// opening's keep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealingParameters {
    /// How many messages and how long one data key serves at the sealing
    /// end before a fresh one is drawn.
    pub reuse: Reuse,
    /// How long an unwrapped data key is kept at the opening end: the
    /// fitted opening's `keep` ([`Sealing::over`]).
    pub cache: Duration,
}

impl Default for SealingParameters {
    /// A thousand messages or a minute, five minutes: the initial norm.
    fn default() -> Self {
        SealingParameters {
            reuse: Reuse::default(),
            cache: Duration::from_secs(5 * 60),
        }
    }
}

/// The stages of a bus's channels, one per channel, built up front.
#[derive(Clone)]
pub struct Sealing {
    stages: Arc<HashMap<String, Arc<dyn Stage>>>,
    holding: Arc<HashMap<String, Arc<dyn Holding>>>,
    /// Each channel's opening end's dependency, the KMS (seedwork ADR-0042
    /// decision 1).
    dependencies: Arc<HashMap<String, Arc<dyn Dependency>>>,
}

/// A stage seen for what it holds.
trait Holding: Send + Sync {
    fn held(&self) -> Held;
    fn opening_state(&self) -> OpeningState;
}

impl<P, K> Holding for EnvelopeStage<P, K>
where
    P: SessionPool + Send + Sync + 'static,
    P::Session: Sync,
    K: KeyManagementService<P::Session> + 'static,
{
    fn held(&self) -> Held {
        EnvelopeStage::held(self)
    }

    fn opening_state(&self) -> OpeningState {
        EnvelopeStage::opening_state(self)
    }
}

impl std::fmt::Debug for Sealing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealing")
            .field("channels", &self.stages.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// How each stage of a [`Sealing`] is set (ADR-0051): built from
/// [`SealingOptions::fitted`] and changed by its builders.
#[derive(Clone)]
#[non_exhaustive]
pub struct SealingOptions {
    /// The keys' algorithm, reuse and cache.
    pub parameters: SealingParameters,
    /// How data keys are drawn (ADR-0039).
    pub pacing: Pacing,
    /// How wrapped keys are opened (ADR-0039 slice 4).
    pub opening: Opening,
    /// The window after an off-boarding in which a key already drawn or
    /// unwrapped still serves - the reuse's lifetime, the opening's keep and
    /// a draw's - held under it (ADR-0039 decision 12).
    pub ceiling: Option<Duration>,
    /// The host's own account, drawn for when a seal is refused on no
    /// evidence of whether the KMS serves, and read to tell a tenant's key
    /// gone from the KMS's loss ([`EnvelopeStage::with_sentinel`]); a tenant
    /// the grammar admits.
    pub sentinel: Option<String>,
    /// The tenant's claim held to it ([`EnvelopeStage::with_tenants`]).
    pub tenants: TenantGrammar,
}

impl SealingOptions {
    /// `parameters`, drawn as [`Pacing::fitted`] fits their reuse and opened
    /// as [`Opening::fitted`] fits their cache; no ceiling, no sentinel, the
    /// library's grammar ([`any_tenant`]).
    #[must_use]
    pub fn fitted(parameters: SealingParameters) -> Self {
        SealingOptions {
            parameters,
            pacing: Pacing::fitted(parameters.reuse),
            opening: Opening::fitted(parameters.cache, KEYS),
            ceiling: None,
            sentinel: None,
            tenants: any_tenant(),
        }
    }

    /// The same, drawn as `pacing` says.
    #[must_use]
    pub fn paced(self, pacing: Pacing) -> Self {
        SealingOptions { pacing, ..self }
    }

    /// The same, opened as `opening` says.
    #[must_use]
    pub fn opened(self, opening: Opening) -> Self {
        SealingOptions { opening, ..self }
    }

    /// The same, the keys' window held under `ceiling`.
    #[must_use]
    pub fn ceiling(self, ceiling: Duration) -> Self {
        SealingOptions {
            ceiling: Some(ceiling),
            ..self
        }
    }

    /// The same, with `sentinel`.
    #[must_use]
    pub fn sentinel(self, sentinel: impl Into<String>) -> Self {
        SealingOptions {
            sentinel: Some(sentinel.into()),
            ..self
        }
    }

    /// The same, the tenant's claim held to `grammar`.
    #[must_use]
    pub fn tenants(self, grammar: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        SealingOptions {
            tenants: Arc::new(grammar),
            ..self
        }
    }
}

impl fmt::Debug for SealingOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SealingOptions")
            .field("parameters", &self.parameters)
            .field("pacing", &self.pacing)
            .field("opening", &self.opening)
            .field("ceiling", &self.ceiling)
            .field("sentinel", &self.sentinel.is_some())
            .finish_non_exhaustive()
    }
}

impl Sealing {
    /// The sealing of `channels` over sessions of `sessions`, with
    /// `parameters`, each channel's stage over the KMS `kms` makes for it —
    /// an instance serving the channel as its derivation context — opening
    /// as [`Opening::fitted`] fits `parameters.cache`. A channel named twice
    /// gets one stage.
    ///
    /// Its data keys are drawn as [`Pacing::fitted`] fits the reuse
    /// (ADR-0039); [`Sealing::over_paced`] says otherwise.
    pub fn over<P, K>(
        sessions: P,
        channels: impl IntoIterator<Item = impl Into<String>>,
        parameters: SealingParameters,
        kms: impl Fn(&str) -> K,
    ) -> Self
    where
        P: SessionPool + Clone + Send + Sync + 'static,
        P::Session: Sync,
        K: KeyManagementService<P::Session> + 'static,
    {
        Self::over_paced(
            sessions,
            channels,
            SealingOptions::fitted(parameters),
            |_| Arc::new(()),
            kms,
        )
        .expect("a fitted pacing fits its reuse")
    }

    /// As [`Sealing::over`], each stage set as `options` says - its keys
    /// drawn and opened as their pacing and opening say, the window a key
    /// outlives its tenant's erasure held under a ceiling, a sentinel, the
    /// tenant's claim held to a grammar ([`SealingOptions`]) - what becomes of
    /// its keys told to the observer `observer` makes for its channel.
    ///
    /// # Errors
    /// [`InvalidParameters`] naming the rule broken: a composition root
    /// refuses to start.
    pub fn over_paced<P, K>(
        sessions: P,
        channels: impl IntoIterator<Item = impl Into<String>>,
        options: SealingOptions,
        observer: impl Fn(&str) -> Arc<dyn StageObserver>,
        kms: impl Fn(&str) -> K,
    ) -> Result<Self, InvalidParameters>
    where
        P: SessionPool + Clone + Send + Sync + 'static,
        P::Session: Sync,
        K: KeyManagementService<P::Session> + 'static,
    {
        let SealingOptions {
            parameters,
            pacing,
            opening,
            ceiling,
            sentinel,
            tenants,
        } = options;
        if let Some(sentinel) = &sentinel
            && !tenants(sentinel)
        {
            return Err(InvalidParameters(
                "the sentinel is a tenant its grammar admits",
            ));
        }
        pacing.supply(parameters.reuse)?;
        let opening = opening.validated()?;
        // What an unwrapped key serves for is the opening's `keep`: the
        // window a key outlives its tenant's erasure is the draw's lifetime,
        // that keep, and a draw.
        if let Some(ceiling) = ceiling
            && parameters
                .reuse
                .lifetime
                .saturating_add(opening.keep)
                .saturating_add(pacing.draw)
                > ceiling
        {
            return Err(InvalidParameters("lifetime + keep + draw ≤ the ceiling"));
        }
        let mut stages: HashMap<String, Arc<dyn Stage>> = HashMap::new();
        let mut holding: HashMap<String, Arc<dyn Holding>> = HashMap::new();
        let mut dependencies: HashMap<String, Arc<dyn Dependency>> = HashMap::new();
        for channel in channels {
            let channel = channel.into();
            if stages.contains_key(&channel) {
                continue;
            }
            let grammar = Arc::clone(&tenants);
            let stage = EnvelopeStage::new(sessions.clone(), kms(&channel))
                .paced(parameters.reuse, pacing)?
                .opened(opening)?
                .observed_by(observer(&channel))
                .with_tenants(move |tenant| grammar(tenant));
            let stage = Arc::new(match &sentinel {
                Some(sentinel) => stage.with_sentinel(sentinel.clone()),
                None => stage,
            });
            holding.insert(channel.clone(), Arc::clone(&stage) as Arc<dyn Holding>);
            dependencies.insert(channel.clone(), stage.dependency());
            stages.insert(channel, stage);
        }
        Ok(Sealing {
            stages: Arc::new(stages),
            holding: Arc::new(holding),
            dependencies: Arc::new(dependencies),
        })
    }

    /// The stage of `channel`, or `None` for a channel the sealing was not
    /// built for.
    #[must_use]
    pub fn of(&self, channel: &str) -> Option<Arc<dyn Stage>> {
        self.stages.get(channel).cloned()
    }

    /// The channels the sealing was built for.
    pub fn channels(&self) -> impl Iterator<Item = &str> {
        self.stages.keys().map(String::as_str)
    }

    /// What each channel's stage holds now: gauges for an operator.
    pub fn held(&self) -> impl Iterator<Item = (&str, Held)> {
        self.holding
            .iter()
            .map(|(channel, stage)| (channel.as_str(), stage.held()))
    }

    /// What each channel's opening end holds now, read in constant time
    /// (ADR-0051 decision 4).
    pub fn opening_state(&self) -> impl Iterator<Item = (&str, OpeningState)> {
        self.holding
            .iter()
            .map(|(channel, stage)| (channel.as_str(), stage.opening_state()))
    }

    /// The stage of an inbox that receives several channels: for each
    /// `(destination, channel)` of `map`, a row whose `destination` is the
    /// first, key or no key, opens with the stage of the second — the
    /// channel it was sealed under at the producer's end. Built up front,
    /// like the sealing itself. Its [`Dependent::dependencies`], by the same
    /// destinations, go with the inbox's subscription through it: the
    /// inbox's breaker weighs each destination's refusals by its channel's
    /// KMS (seedwork ADR-0042 decision 1, ADR-0044).
    ///
    /// # Errors
    /// [`Unroutable`]: a channel the sealing was not built for, or two
    /// destinations that differ by their key only, mapped to two channels —
    /// a composition root refuses to start rather than route a destination
    /// to nothing, or to either of two.
    pub fn by_destination<D, C>(
        &self,
        map: impl IntoIterator<Item = (D, C)>,
    ) -> Result<ByDestination, Unroutable>
    where
        D: Into<String>,
        C: Into<String>,
    {
        let mut stages: HashMap<String, Arc<dyn Stage>> = HashMap::new();
        let mut dependencies = Dependencies::none();
        for (destination, channel) in map {
            let (destination, channel) = (destination.into(), channel.into());
            let unsealed = || UnsealedChannel {
                destination: destination.clone(),
                channel: channel.clone(),
            };
            let stage = self.of(&channel).ok_or_else(unsealed)?;
            let dependency = self
                .dependencies
                .get(&channel)
                .cloned()
                .ok_or_else(unsealed)?;
            // One channel's stage and dependency a destination, its key
            // aside: two channels for one destination are a conflict of
            // their dependencies, which are the channels' own.
            let destination = uri::without_key(&destination).to_owned();
            dependencies = dependencies
                .merge(
                    Dependencies::by_destination([(&destination, dependency)]).expect("one entry"),
                )
                .map_err(|_| Unroutable::Ambiguous {
                    destination: destination.clone(),
                })?;
            stages.insert(destination, stage);
        }
        Ok(ByDestination {
            stages,
            dependencies,
        })
    }
}

/// A destination map [`Sealing::by_destination`] cannot route (seedwork
/// ADR-0044).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Unroutable {
    /// A channel the sealing was not built for.
    Unsealed(UnsealedChannel),
    /// Two destinations that differ by their key only, mapped to two
    /// channels: a row of either would open under one of them.
    Ambiguous {
        /// The destination, without its key.
        destination: String,
    },
}

impl From<UnsealedChannel> for Unroutable {
    fn from(unsealed: UnsealedChannel) -> Self {
        Unroutable::Unsealed(unsealed)
    }
}

impl fmt::Display for Unroutable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Unroutable::Unsealed(unsealed) => unsealed.fmt(f),
            Unroutable::Ambiguous { destination } => write!(
                f,
                "the destination `{destination}`, key aside, is mapped to two channels"
            ),
        }
    }
}

impl std::error::Error for Unroutable {}

/// A channel the sealing was not built for, named by a destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsealedChannel {
    /// The destination that named the channel.
    pub destination: String,
    /// The channel.
    pub channel: String,
}

impl fmt::Display for UnsealedChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the sealing was not built for the channel `{}`, which the destination `{}` names",
            self.channel, self.destination
        )
    }
}

impl std::error::Error for UnsealedChannel {}

/// The stage of an inbox that receives several channels: one of the
/// sealing's stages per destination, chosen per message by its
/// `destination` header, the key left aside. A message without the header,
/// or with a destination the stage was not built for, is refused for good
/// without a call to any KMS: it is not opened under a guessed context.
pub struct ByDestination {
    stages: HashMap<String, Arc<dyn Stage>>,
    dependencies: Dependencies,
}

impl fmt::Debug for ByDestination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ByDestination")
            .field("destinations", &self.stages.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ByDestination {
    /// The stage of an inbox whose rows of `destinations`, key or no key,
    /// all open with `stage` — one channel's envelope stage — its one
    /// dependency declared for each (seedwork ADR-0044). A row of another
    /// destination is refused for good, as [`Sealing::by_destination`]'s.
    pub fn over<P, K>(
        stage: Arc<EnvelopeStage<P, K>>,
        destinations: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self
    where
        P: SessionPool + Send + Sync + 'static,
        P::Session: Sync,
        K: KeyManagementService<P::Session> + 'static,
    {
        let dependency = stage.dependency();
        let destinations: Vec<String> = destinations
            .into_iter()
            .map(|destination| uri::without_key(&destination.into()).to_owned())
            .collect();
        ByDestination {
            dependencies: Dependencies::by_destination(
                destinations
                    .iter()
                    .map(|destination| (destination, Arc::clone(&dependency))),
            )
            .expect("one dependency for every destination"),
            stages: destinations
                .into_iter()
                .map(|destination| (destination, Arc::clone(&stage) as Arc<dyn Stage>))
                .collect(),
        }
    }

    /// The destinations the stage was built for, keys left aside.
    pub fn destinations(&self) -> impl Iterator<Item = &str> {
        self.stages.keys().map(String::as_str)
    }

    fn stage_of(&self, message: &Message) -> Result<Arc<dyn Stage>, BoxError> {
        let destination = message
            .header(DESTINATION)
            .ok_or_else(|| refused(format!("the message has no `{DESTINATION}` header")))?;
        let destination = std::str::from_utf8(destination)
            .map_err(|_| refused(format!("the `{DESTINATION}` header is not text")))?;
        self.stages
            .get(uri::without_key(destination))
            .cloned()
            .ok_or_else(|| refused(format!("no stage for the destination `{destination}`")))
    }
}

fn refused(what: String) -> BoxError {
    Permanent::because(causes::MALFORMED, what).into()
}

impl Dependent for ByDestination {
    /// Each destination's dependency: the KMS of the channel it opens under,
    /// the same objects on every call.
    fn dependencies(&self) -> Dependencies {
        self.dependencies.clone()
    }
}

impl Stage for ByDestination {
    fn outbound(&self, message: Message) -> BoxFuture<'_, Result<Message, BoxError>> {
        Box::pin(async move {
            let stage = self.stage_of(&message)?;
            stage.outbound(message).await
        })
    }

    fn inbound(&self, message: Message) -> BoxFuture<'_, Result<Message, BoxError>> {
        Box::pin(async move {
            let stage = self.stage_of(&message)?;
            stage.inbound(message).await
        })
    }
}
