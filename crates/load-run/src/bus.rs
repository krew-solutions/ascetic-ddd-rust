//! The bus (ADR-0054 decision 25): a planned message published, and the facts
//! the plan's observations await read back off the stand's bus.
//!
//! - The host's [`BusStand`]: a channel's topic; a message, its holes filled
//!   by the library, enveloped and sealed as the stand's bus takes it; a
//!   message read, decoded to the facts it is.
//! - The library's [`Broker`]: a publish acknowledged or refused; a
//!   producer made ready before T0 on the channels the plan publishes to —
//!   every topic's leaders known and their connections up —, so that a run's
//!   first publishes measure nothing its client builds lazily; a reader
//!   positioned at the end of the channels the plan observes before T0, its
//!   group proven, no group's offsets (ADR-0055).
//! - [`BusCarrier`]: a bus step is one attempt — sent at its enqueue, ended
//!   at its acknowledgement, never resent; an observation is armed under its
//!   key in the facts' table ([`crate::facts`]) and ended by its fact on the
//!   reader's thread, or taken back past its deadline.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::Poll;
use std::time::Duration;

use ascetic_ddd_command_log::fills::Fills;
use ascetic_ddd_command_log::record::{Action, Bus, Header, Name, Observe, Probe, Record, Value};
use ascetic_ddd_command_log::render::{FillError, RunSecret, fill};
use ascetic_ddd_command_log::validate::Peaks;
use ascetic_ddd_scheduler::machine::{Judgement, Seen as Saw};

use crate::carrier::{AttemptCosts, Carrier, Needs, SourceCosts, StatedBy, Unprobed, Unstated};
use crate::clock::{Clock, Deadline};
use crate::facts::Facts;
use crate::source::Plan;
use crate::stamps::{Attempt, Started};
use crate::stand::{GateBytes, Opening, Refused};

/// A planned message, its holes filled by the library: what the host
/// envelopes and seals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// Its partition key.
    pub key: String,
    /// Its headers, in order.
    pub headers: Vec<(String, String)>,
    /// Its payload, every span filled.
    pub payload: Vec<u8>,
}

/// A message as the bus carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wire {
    /// Its partition key.
    pub key: Vec<u8>,
    /// Its headers, in order.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Its payload.
    pub payload: Vec<u8>,
}

/// A fact a message read is: its event's type and the value the stand's
/// decoder gives it — what an observation's key is rendered to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fact {
    /// The event's type.
    pub event: String,
    /// The value.
    pub key: Vec<u8>,
}

/// Why a broker did not acknowledge a publish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Refused, the message not persisted: the system's answer, unexpected.
    NotPersisted(String),
    /// No telling whether it was persisted — a timeout, an acknowledgement
    /// lost: unknown.
    Unknown(String),
    /// The producer cannot go on: the harness's fault.
    Fatal(String),
    /// The broker's authorization refused it: the stand's, which a run never
    /// measures — the harness's fault (ADR-0055 decision 10).
    Denied(String),
    /// The producer's own queue was full: the harness's capacity, not the
    /// system's answer — its fault.
    Full(String),
}

/// Why a broker's client is not ready before T0 (ADR-0054 decision 25, K3h;
/// ADR-0055 decision 8): the gate's refusal, its code journaled, its why the
/// caller's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unready {
    /// What of the client.
    pub part: Part,
    /// What kind.
    pub kind: Unreadiness,
    /// Why, never journaled.
    pub why: String,
}

/// What of a broker's client is not ready.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Part {
    /// The client itself, or the harness's own.
    Client,
    /// A topic, by its name, and a partition of it when one is.
    Topic {
        /// The topic.
        name: String,
        /// The partition.
        partition: Option<i32>,
    },
    /// The reader's group.
    Group,
}

/// What kind of not ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unreadiness {
    /// No broker answered: down, unreachable, or the client never
    /// authenticated.
    Unreachable,
    /// The principal may not describe the topic — or it is absent: a broker
    /// answers both alike to one that may not.
    Denied,
    /// The topic is not on the broker.
    Absent,
    /// A partition has no leader, or its leader did not yet serve it.
    Leaderless,
    /// The broker refused the topic's name.
    Invalid,
    /// The gate was gone before an answer.
    Unanswered,
    /// The harness's own: its thread, its client.
    Harness,
}

impl Unreadiness {
    /// Its part of a code.
    pub fn name(self) -> &'static str {
        match self {
            Unreadiness::Unreachable => "unreachable",
            Unreadiness::Denied => "denied",
            Unreadiness::Absent => "absent",
            Unreadiness::Leaderless => "leaderless",
            Unreadiness::Invalid => "invalid",
            Unreadiness::Unanswered => "unanswered",
            Unreadiness::Harness => "harness",
        }
    }
}

impl Unready {
    /// The harness's own failure.
    pub fn harness(why: impl Into<String>) -> Unready {
        Unready {
            part: Part::Client,
            kind: Unreadiness::Harness,
            why: why.into(),
        }
    }

    /// Its code under `gate`, a topic named by its channel's place in the
    /// header's table as `channel` gives it: `<gate>.c<k>[.p<n>].<kind>`,
    /// `<gate>.topic[.p<n>].<kind>` for a topic of no channel,
    /// `<gate>.group.<kind>`, `<gate>.<kind>` — a code of the scheduler's
    /// grammar (ADR-0055 decision 8).
    pub fn code(&self, gate: &str, channel: impl Fn(&str) -> Option<usize>) -> String {
        let mut code = gate.to_owned();
        match &self.part {
            Part::Client => {}
            Part::Group => code.push_str(".group"),
            Part::Topic { name, partition } => {
                match channel(name) {
                    Some(k) => code.push_str(&format!(".c{k}")),
                    None => code.push_str(".topic"),
                }
                if let Some(p) = partition.filter(|p| *p >= 0) {
                    code.push_str(&format!(".p{p}"));
                }
            }
        }
        code.push('.');
        code.push_str(self.kind.name());
        code
    }
}

/// The stand's bus, as its host knows it (ADR-0054 decision 25).
pub trait BusStand: Send + Sync + 'static {
    /// The topic of `channel`, one of the header's channels.
    fn topic(&self, channel: &str) -> Result<String, String>;

    /// `message`, planned by `record`, as the stand's bus takes it:
    /// enveloped, sealed. Once an attempt, and a bus step has one.
    fn frame(
        &self,
        record: &Record,
        message: Message,
    ) -> impl Future<Output = Result<Wire, String>> + Send;

    /// The facts `wire`, read on `channel`, is — none for a message no
    /// observation names. An error is the harness's fault.
    fn facts(&self, channel: &str, wire: &Wire, out: &mut Vec<Fact>) -> Result<(), String>;

    /// Its gate `i` before T0, before the carrier's own — the producer made
    /// ready, the reader positioned, last: a Tenant's keys warmed, say. Asked
    /// once each, in turn, until its first none. None by default.
    fn gate(
        &self,
        i: usize,
        opening: Opening<'_>,
    ) -> impl Future<Output = Option<Result<String, Refused>>> + Send {
        let _ = (i, opening);
        std::future::ready(None)
    }

    /// What its gates' client holds: none by default.
    fn gate_bytes(&self) -> GateBytes {
        GateBytes::NONE
    }
}

/// What a reader calls with each message it reads, on the reader's own
/// thread: its topic and the message.
pub type Seen = Box<dyn FnMut(&str, Wire) + Send>;

/// What a reader calls once if it fails after it was positioned: why. It
/// reads nothing more.
pub type Failed = Box<dyn FnOnce(String) + Send>;

/// A broker the run publishes to and reads from (ADR-0054 decision 25).
pub trait Broker: Send + Sync + 'static {
    /// What keeps a reader reading: dropped, it stops.
    type Reading: Send + Sync + 'static;

    /// Publishes `wire` on `topic`: enqueued when called — the carrier
    /// stamps its `Sent` there —, the future ready at its acknowledgement or
    /// its refusal.
    fn send(
        &self,
        topic: &str,
        wire: Wire,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static;

    /// How long the producer tries a message before it gives it up: one for
    /// every channel a plan publishes to, its publish bound (ADR-0055
    /// decision 6).
    fn delivery(&self) -> Duration;

    /// The producer ready to publish on `topics` by `deadline`: built now
    /// whatever its first publish to each would build — every partition's
    /// leader known, its connection up —, producing nothing; or why not,
    /// tried again until the deadline unless it cannot change.
    fn ready(
        &self,
        topics: Vec<String>,
        deadline: Deadline,
    ) -> impl Future<Output = Result<(), Unready>> + Send;

    /// A reader of every partition of `topics`, its group proven, positioned
    /// at their ends as read now — explicit offsets, nothing committed:
    /// ready once positioned, by `deadline`; then `seen` with each message
    /// read, until its reading is dropped, or `failed` once if it fails.
    fn read(
        &self,
        topics: Vec<String>,
        seen: Seen,
        failed: Failed,
        deadline: Deadline,
    ) -> impl Future<Output = Result<Self::Reading, Unready>> + Send;
}

/// The bus carrier's settings.
#[derive(Clone)]
pub struct Config {
    /// The run's secret.
    pub secret: RunSecret,
    /// How long a fact read before its observation arms is held, µs: the
    /// arm's race through the hand-off (decision 25).
    pub hold: u64,
    /// The most keys held at once: past it, a harness fault.
    pub held: usize,
}

/// A fact's hold by default: ten milliseconds, a hand-off's worst many times.
pub const HOLD: u64 = 10_000;

/// Keys held at once by default.
pub const HELD: usize = 65_536;

impl Config {
    /// The run's secret; the hold and its bound by default.
    pub fn new(secret: RunSecret) -> Config {
        Config {
            secret,
            hold: HOLD,
            held: HELD,
        }
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("hold", &self.hold)
            .field("held", &self.held)
            .finish_non_exhaustive()
    }
}

/// What comes of the reader before T0, kept for it.
#[derive(Default)]
struct Early {
    /// Messages read, taken at T0.
    messages: Vec<(String, Wire)>,
    /// A failure, raised at T0.
    failure: Option<String>,
}

/// A fact's key: its channel, its event's type, its value.
type Key = (String, String, Vec<u8>);

/// The bus carrier (ADR-0054 decision 25).
pub struct BusCarrier<C: Clock, S, B: Broker> {
    inner: Arc<Inner<C, S, B>>,
}

struct Inner<C: Clock, S, B: Broker> {
    header: Arc<Header>,
    stand: S,
    broker: B,
    config: Config,
    /// Topics by channel, channels by topic.
    topics: BTreeMap<String, String>,
    channels: BTreeMap<String, String>,
    /// The channels the plan publishes to and those it observes, as its
    /// validator derived them (ADR-0055 decision 3): the producer is made
    /// ready on the first, the reader positioned on the second.
    published: Vec<String>,
    observed: Vec<String>,
    /// The first of the carrier's gate indices that is no longer its
    /// stand's: learned from the stand's first none.
    stand_end: Mutex<Option<usize>>,
    table: Mutex<Facts<Key, Attempt<C>>>,
    started: OnceLock<Started<C>>,
    early: Mutex<Early>,
    reading: Mutex<Option<B::Reading>>,
}

impl<C: Clock, S: BusStand, B: Broker> BusCarrier<C, S, B> {
    /// The carrier of `plan` over `stand`'s bus through `broker`: its header,
    /// and the channels it publishes to and observes, its validator's
    /// (ADR-0055 decision 7) — refused if a channel has no topic, or a
    /// channel of either set is not in the header's table.
    pub fn new(
        plan: &Plan,
        stand: S,
        broker: B,
        config: Config,
    ) -> Result<BusCarrier<C, S, B>, String> {
        let header = plan.header().clone();
        let mut topics = BTreeMap::new();
        let mut channels = BTreeMap::new();
        for c in &header.channels {
            let topic = stand.topic(&c.name)?;
            channels.insert(topic.clone(), c.name.clone());
            topics.insert(c.name.clone(), topic);
        }
        let named = |places: &[u32]| {
            places
                .iter()
                .map(|&i| {
                    usize::try_from(i)
                        .ok()
                        .and_then(|i| header.channels.get(i))
                        .map(|c| c.name.clone())
                        .ok_or_else(|| format!("channel {i} is not in the header's table"))
                })
                .collect::<Result<Vec<_>, _>>()
        };
        let published = named(&plan.peaks().published)?;
        let observed = named(&plan.peaks().observed)?;
        let table = Mutex::new(Facts::new(config.hold, config.held));
        Ok(BusCarrier {
            inner: Arc::new(Inner {
                header,
                stand,
                broker,
                config,
                topics,
                channels,
                published,
                observed,
                stand_end: Mutex::new(None),
                table,
                started: OnceLock::new(),
                early: Mutex::new(Early::default()),
                reading: Mutex::new(None),
            }),
        })
    }
}

/// A lock, a poisoned one's state taken as it is: the panic that poisoned
/// it is the run's fault already.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a bus attempt holds beside the shell's share, by the library's word
/// (decision 22): its task, its message and its wire at once, its table
/// entry. K3c-2 holds them two-sided (§ Owed).
const EACH: u64 = 2_048;

impl<C: Clock, S: BusStand, B: Broker> Carrier<C> for BusCarrier<C, S, B> {
    fn carries(&self, header: &Header) -> Result<(), String> {
        // The plan's header, not one of its own (decision 20).
        if !std::ptr::eq(header, &*self.inner.header) {
            return Err("the carrier's header is not the plan's".to_owned());
        }
        if !header.operations.is_empty() {
            return Err("a log with REST operations: the REST carrier's".to_owned());
        }
        if !header.calls.is_empty() {
            return Err("a log with host calls".to_owned());
        }
        self.inner.delivered()
    }

    fn needs(&self, _: &Peaks, _: u32) -> Result<Needs, String> {
        // Its sockets are its broker's, off the source's runtime.
        Ok(Needs::Nothing)
    }

    fn source_costs(&self, _: &Peaks, _: u32) -> Result<SourceCosts, String> {
        // Nothing read on a source's thread: facts are the reader's.
        Ok(SourceCosts {
            stated_by: StatedBy::Library,
            ..SourceCosts::NOTHING
        })
    }

    fn attempts(&self, _: &Peaks) -> Result<AttemptCosts, Unstated> {
        Ok(AttemptCosts {
            each: EACH,
            header: 2,
            header_hole: 64,
            body: 2,
            body_hole: 64,
            hole: 64,
            hole_bytes: 1,
            stated_by: StatedBy::Library,
            ..AttemptCosts::NOTHING
        })
    }

    fn gate_bytes(&self) -> GateBytes {
        self.inner.stand.gate_bytes()
    }

    fn sockets(&self) -> Option<u64> {
        // The broker's, not counted here.
        None
    }

    fn probe(
        &self,
        _: u32,
        _: Arc<C>,
        _: u64,
    ) -> impl Future<Output = Vec<Unprobed>> + Send + 'static {
        std::future::ready(Vec::new())
    }

    fn started(&self, run: Started<C>) {
        let Early { messages, failure } = {
            let mut early = lock(&self.inner.early);
            if self.inner.started.set(run).is_err() {
                return;
            }
            std::mem::take(&mut *early)
        };
        if let Some(started) = self.inner.started.get() {
            if let Some(why) = failure {
                started.fault("bus.reader", why);
            }
            for (channel, wire) in messages {
                self.inner.take(started, &channel, &wire);
            }
        }
    }

    fn carry(&self, attempt: Attempt<C>) -> impl Future<Output = ()> + Send + 'static {
        let inner = self.inner.clone();
        async move { inner.carry(attempt).await }
    }

    /// The stand's gates first, each asked once; then the carrier's own,
    /// last, so that what they build is fresh at T0 and the reader keeps
    /// only what comes after them: `bus.producing`, the producer made ready
    /// on the published channels' topics; `bus.positioned`, the reader's
    /// group proven and the observed topics' partitions at their ends — no
    /// reader when nothing is observed. Each keeps its client's calls within nine
    /// tenths of the opening's bound, counted from its own start, so that
    /// its refusal names it before the stages' would.
    fn gate(
        &self,
        i: usize,
        opening: Opening<'_>,
    ) -> impl Future<Output = Option<Result<String, Refused>>> + Send {
        let end = *lock(&self.inner.stand_end);
        let stand = match end {
            Some(e) if i >= e => None,
            _ => Some(self.inner.stand.gate(i, opening)),
        };
        let inner = self.inner.clone();
        let within = Duration::from_micros(opening.bound - opening.bound / 10);
        async move {
            let deadline = Deadline::after(within);
            let end = match stand {
                Some(gate) => match gate.await {
                    Some(answer) => return Some(answer),
                    None => {
                        *lock(&inner.stand_end) = Some(i);
                        i
                    }
                },
                None => end.unwrap_or(i),
            };
            match i.checked_sub(end) {
                Some(0) => Some(inner.ready(deadline).await),
                Some(1) => Some(inner.position(deadline).await),
                _ => None,
            }
        }
    }
}

impl<C: Clock, S: BusStand, B: Broker> Inner<C, S, B> {
    /// The producer's delivery timeout against the published channels'
    /// bounds (ADR-0055 decision 6): one producer gives up every message at
    /// one timeout, so every published channel's bound, in whole
    /// milliseconds rounded up, is one, and the timeout is it — a shorter one
    /// gives a message up before its deadline, a longer one outlives its
    /// attempt. Nothing published, nothing to hold.
    fn delivered(&self) -> Result<(), String> {
        let mut bounds = std::collections::BTreeSet::new();
        for name in &self.published {
            let bound = self
                .header
                .channels
                .iter()
                .find(|c| &c.name == name)
                .and_then(|c| c.publish)
                .ok_or_else(|| format!("channel {name} is published to, with no publish bound"))?;
            bounds.insert(bound.div_ceil(1_000));
        }
        let mut each = bounds.iter();
        match (each.next(), each.next()) {
            (None, _) => Ok(()),
            (Some(&ms), None) => {
                let delivery = self.broker.delivery();
                if delivery == Duration::from_millis(ms) {
                    Ok(())
                } else {
                    Err(format!(
                        "the producer's delivery timeout, {} ms, is not the published channels' bound, {ms} ms",
                        delivery.as_millis()
                    ))
                }
            }
            (Some(_), Some(_)) => Err(format!(
                "the published channels' bounds differ — {bounds:?} ms —, and one producer has one delivery timeout"
            )),
        }
    }

    /// A topic's channel's place in the header's table.
    fn place(&self, topic: &str) -> Option<usize> {
        let channel = self.channels.get(topic)?;
        self.header.channels.iter().position(|c| &c.name == channel)
    }

    /// The producer made ready on the published channels' topics.
    async fn ready(&self, deadline: Deadline) -> Result<String, Refused> {
        const GATE: &str = "bus.producing";
        let topics = self
            .published
            .iter()
            .filter_map(|c| self.topics.get(c).cloned())
            .collect();
        match self.broker.ready(topics, deadline).await {
            Ok(()) => Ok(GATE.to_owned()),
            Err(unready) => Err(Refused {
                gate: unready.code(GATE, |t| self.place(t)),
                why: unready.why,
            }),
        }
    }

    /// The reader positioned on the observed channels' topics; none when
    /// nothing is observed.
    async fn position(self: Arc<Self>, deadline: Deadline) -> Result<String, Refused> {
        const GATE: &str = "bus.positioned";
        let topics: Vec<String> = self
            .observed
            .iter()
            .filter_map(|c| self.topics.get(c).cloned())
            .collect();
        if topics.is_empty() {
            return Ok(GATE.to_owned());
        }
        let inner = self.clone();
        let seen: Seen = Box::new(move |topic: &str, wire: Wire| inner.read(topic, wire));
        let inner = self.clone();
        let failed: Failed = Box::new(move |why: String| inner.failed(why));
        match self.broker.read(topics, seen, failed, deadline).await {
            Ok(reading) => {
                *lock(&self.reading) = Some(reading);
                Ok(GATE.to_owned())
            }
            Err(unready) => Err(Refused {
                gate: unready.code(GATE, |t| self.place(t)),
                why: unready.why,
            }),
        }
    }

    /// A message read: before T0 kept for it, after it taken.
    fn read(&self, topic: &str, wire: Wire) {
        let Some(channel) = self.channels.get(topic) else {
            return;
        };
        let started = {
            let mut early = lock(&self.early);
            match self.started.get() {
                Some(s) => s,
                None => return early.messages.push((channel.clone(), wire)),
            }
        };
        self.take(started, channel, &wire);
    }

    /// The reader failed: the carrier's own fault, at T0 if before it.
    fn failed(&self, why: String) {
        let started = {
            let mut early = lock(&self.early);
            match self.started.get() {
                Some(s) => s,
                None => return early.failure = Some(why),
            }
        };
        started.fault("bus.reader", why);
    }

    /// The facts a message is, each seen by the table at the instant read
    /// under its lock: the observations they end, ended.
    fn take(&self, started: &Started<C>, channel: &str, wire: &Wire) {
        let mut facts = Vec::new();
        if let Err(why) = self.stand.facts(channel, wire, &mut facts) {
            return started.fault("bus.facts", why);
        }
        let mut table = lock(&self.table);
        let now = started.clock().now();
        for f in facts {
            match table.see(now, (channel.to_owned(), f.event, f.key)) {
                Ok(ended) => {
                    for a in ended {
                        a.ended(Judgement::Expected(vec![]), Saw::default());
                    }
                }
                Err(fault) => return started.fault("bus.table", fault.to_string()),
            }
        }
    }

    async fn carry(self: Arc<Self>, a: Attempt<C>) {
        let record = a.shared_record();
        match &record.action {
            Action::Bus(bus) => self.publish(a, &record, bus).await,
            Action::Observe(Observe {
                probe:
                    Probe::Bus {
                        channel,
                        key,
                        event,
                    },
                ..
            }) => self.observe(a, channel, key, event),
            _ => a.fault("bus.action", "not a step of the bus".to_owned()),
        }
    }

    /// A bus step: framed, enqueued — its `Sent` —, ended at its
    /// acknowledgement or at its closing look.
    async fn publish(&self, a: Attempt<C>, record: &Record, bus: &Bus) {
        let message = match message(&a, &self.config.secret, bus) {
            Ok(m) => m,
            Err(why) => return a.fault("bus.message", why),
        };
        let Some(topic) = self
            .topics
            .get(&bus.channel)
            .filter(|_| self.published.contains(&bus.channel))
            .cloned()
        else {
            return a.fault(
                "bus.channel",
                format!("{} is not a channel the plan publishes to", bus.channel),
            );
        };
        let past = a.deadline().saturating_add(1);
        let wire = tokio::select! {
            biased;
            w = self.stand.frame(record, message) => match w {
                Ok(w) => w,
                Err(why) => return a.fault("bus.frame", why),
            },
            () = a.sleep_until(past) => return leave(a, "bus.framing").await,
        };
        let mut a = a;
        // Ready to send: framed — the harness's from the dispatch.
        a.decorated();
        let send = self.broker.send(&topic, wire);
        a.sent();
        let mut send = std::pin::pin!(send);
        let answer = tokio::select! {
            biased;
            r = &mut send => Some(r),
            () = a.sleep_until(past) => None,
        };
        let answer = match answer {
            Some(r) => Some(r),
            // The closing look, begun past the deadline.
            None => a.look_with(poll_once(send.as_mut())).await,
        };
        match answer {
            Some(Ok(())) => a.ended(Judgement::Expected(vec![]), Saw::default()),
            Some(Err(Refusal::NotPersisted(_))) => a.ended(Judgement::Unexpected, Saw::default()),
            Some(Err(Refusal::Unknown(_))) => a.ended(Judgement::Unknown, Saw::default()),
            Some(Err(Refusal::Fatal(why))) => a.fault("bus.fatal", why),
            Some(Err(Refusal::Denied(why))) => a.fault("bus.denied", why),
            Some(Err(Refusal::Full(why))) => a.fault("bus.queue", why),
            None => a.unanswered(),
        }
    }

    /// An observation: armed under its key — its `Sent` —, ended by its
    /// fact, or taken back past its deadline by its sweep.
    fn observe(self: &Arc<Self>, a: Attempt<C>, channel: &Name, key: &Value, event: &Name) {
        let Some(started) = self.started.get() else {
            return a.fault("bus.unstarted", "an observation before T0".to_owned());
        };
        if !self.observed.contains(channel) {
            return a.fault(
                "bus.channel",
                format!("{channel} is not a channel the plan observes"),
            );
        }
        let captured = a.captured().to_vec();
        let fills = fills(&a, &self.config.secret, &captured);
        let value = match fills.text(key) {
            Ok(v) => v.into_bytes(),
            Err(e) => return a.fault("bus.key", e.to_string()),
        };
        // A fact read before the arm is held `hold` µs: an arm later than
        // that after its dispatch could miss its fact (decision 25).
        let late = a.clock().now().saturating_sub(a.dispatched());
        if late > self.config.hold {
            return a.fault(
                "bus.arm_late",
                format!(
                    "armed {late} µs after its dispatch, past the hold of {}",
                    self.config.hold
                ),
            );
        }
        a.sent();
        // Its sweep, on the attempt's timed spawn, before it goes into the
        // table.
        let inner = self.clone();
        let past = a.deadline().saturating_add(1);
        Attempt::spawn(&a, async move { inner.sweep(past).await });
        let deadline = a.deadline();
        let mut table = lock(&self.table);
        let now = started.clock().now();
        match table.arm(now, (channel.clone(), event.clone(), value), deadline, a) {
            Ok(None) => {}
            Ok(Some(a)) => a.ended(Judgement::Expected(vec![]), Saw::default()),
            Err(fault) => started.fault("bus.table", fault.to_string()),
        }
    }

    /// At `at`, the observations past their deadlines taken back, each
    /// closed by a look begun past it.
    async fn sweep(self: Arc<Self>, at: u64) {
        let Some(started) = self.started.get() else {
            return;
        };
        started.clock().sleep_until(at).await;
        let due = {
            let mut table = lock(&self.table);
            let now = started.clock().now();
            table.due(now)
        };
        match due {
            Ok(due) => {
                for mut a in due {
                    let _ = a.look_with(std::future::ready(None::<()>)).await;
                    a.unanswered();
                }
            }
            Err(fault) => started.fault("bus.table", fault.to_string()),
        }
    }
}

/// The holes' fills of `a`'s step.
fn fills<'a, C: Clock>(
    a: &Attempt<C>,
    secret: &'a RunSecret,
    captured: &'a [ascetic_ddd_command_log::fills::Captured],
) -> Fills<'a> {
    let run_start = a.clock().wall();
    let sent = run_start.saturating_add(i64::try_from(a.first_dispatched()).unwrap_or(i64::MAX));
    Fills {
        namespace: a.namespace(),
        secret,
        run_start,
        sent,
        captured,
    }
}

/// `bus`'s message, every hole filled.
fn message<C: Clock>(a: &Attempt<C>, secret: &RunSecret, bus: &Bus) -> Result<Message, String> {
    let captured = a.captured().to_vec();
    let fills = fills(a, secret, &captured);
    let key = fills.text(&bus.key).map_err(|e| e.to_string())?;
    let headers = bus
        .headers
        .iter()
        .map(|f| fills.text(&f.value).map(|v| (f.name.clone(), v)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let values = bus
        .payload
        .holes
        .iter()
        .map(|span| fills.filled(&span.hole))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let mut values = values.into_iter();
    let payload =
        fill(&bus.payload, |_| values.next().ok_or(FillError::Span)).map_err(|e| e.to_string())?;
    Ok(Message {
        key,
        headers,
        payload,
    })
}

/// A future polled once: its output if ready, none if not.
fn poll_once<F: Future>(mut f: Pin<&mut F>) -> impl Future<Output = Option<F::Output>> + '_ {
    std::future::poll_fn(move |cx| match f.as_mut().poll(cx) {
        Poll::Ready(v) => Poll::Ready(Some(v)),
        Poll::Pending => Poll::Ready(None),
    })
}

/// Never sent, censored past its deadline: its closing report (decision 19).
async fn leave<C: Clock>(a: Attempt<C>, code: &'static str) {
    if a.was_sent() {
        return a.unanswered();
    }
    let past = a.deadline().saturating_add(1);
    if a.clock().now() < past {
        a.sleep_until(past).await;
    }
    let report = a.report(code, 0, None);
    a.left(report);
}
