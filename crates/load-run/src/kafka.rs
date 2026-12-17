//! The library's broker over Kafka (ADR-0054 decision 25, feature `kafka`;
//! ADR-0055).
//!
//! - **Its clients, one a role** ([`Producing`], [`Readers`]): each of the
//!   host's settings and the library's beside them, classified by what
//!   librdkafka makes of each key ([`Settings`], [`Unsettled`]).
//! - **The producer**: rdkafka's, as the producers a plan's publishes stand
//!   for — not idempotent, librdkafka's retries its own —, acknowledged by
//!   every in-sync replica unless the host says otherwise, never by none,
//!   nothing lingering by default, its delivery timeout the published
//!   channels' bound, no topic made by asking for it (K3h). A message the
//!   broker refused and never stored is [`Refusal::NotPersisted`]; one its
//!   authorization refused, [`Refusal::Denied`]; one its own queue had no
//!   room for, [`Refusal::Full`]; a timeout, or an error that leaves it
//!   unknown whether it was stored, [`Refusal::Unknown`]. A retry may store a
//!   message twice: a publish is acknowledged, at least one copy.
//! - **Ready before T0** ([`Broker::ready`]): on a thread of its own, every
//!   topic's metadata fetched on the producer's client — the topic object its
//!   first publish would make, every partition's leader —, then one offsets'
//!   query on each leader's own connection, which the producer publishes on:
//!   nothing a first publish would build is left for it. Tried again, a pause
//!   apart, until the deadline, unless denied or invalid.
//! - **The reader**: a thread of its own, its group — under the host's prefix
//!   — proven before anything else, then assigned at the ends of its topics'
//!   partitions, read before [`Broker::read`] returns — explicit offsets,
//!   tried again as the producer is; a group of its own, since librdkafka
//!   assigns nothing without one, which commits nothing and stores no offset;
//!   an offset out of range a failure, never a jump to the end. Its polls
//!   wait on rdkafka, not the run's clock: it stamps nothing — the carrier
//!   stamps each fact under its table's lock.

mod settings;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use rdkafka::client::{Client, ClientContext};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Header, Headers, Message as _, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};

use settings::{
    ACKS, AUTO_COMMIT, AUTO_CREATE, DELIVERY, FETCH_BACKOFF, GROUP, IDEMPOTENCE, LINGER,
    OFFSET_RESET, OFFSET_STORE, PARTITION_EOF, Property, configured, read_back, unsettled,
};
pub use settings::{Settings, Unsettled};

use crate::bus::{Broker, Failed, Part, Refusal, Seen, Unreadiness, Unready, Wire};
use crate::clock::Deadline;

/// A call's longest wait for a broker's answer, within the deadline's.
const ADMIN: Duration = Duration::from_secs(10);

/// A group's proof's longest wait a try: librdkafka answers a denied group
/// only on its queue, past the call's own wait.
const PROOF: Duration = Duration::from_millis(500);

/// The pause between two tries before T0.
const RETRY: Duration = Duration::from_millis(50);

/// A poll's longest wait: how soon a reader dropped stops.
const POLL: Duration = Duration::from_millis(50);

/// Readers made in this process: each one's group its own.
static READERS: AtomicU64 = AtomicU64::new(0);

/// The reader's settings the library owns, its group aside.
fn reader_owned() -> Vec<(Property, String)> {
    [
        (AUTO_COMMIT, "false"),
        (OFFSET_STORE, "false"),
        (OFFSET_RESET, "error"),
        (PARTITION_EOF, "false"),
        (FETCH_BACKOFF, "1"),
    ]
    .into_iter()
    .map(|(p, v)| (p, v.to_owned()))
    .collect()
}

/// The producer, its settings the host's and the library's, its delivery
/// timeout the plan's published channels' bound.
pub struct Producing {
    producer: FutureProducer,
    config: ClientConfig,
    delivery: Duration,
}

impl Producing {
    /// A producer of `settings` giving a message up `delivery` after its
    /// send, in whole milliseconds rounded up — never before the bound it
    /// stands for (ADR-0055 decision 6).
    pub fn new(settings: &Settings, delivery: Duration) -> Result<Producing, Unsettled> {
        let ms = u64::try_from(delivery.as_micros().div_ceil(1_000)).unwrap_or(u64::MAX);
        if ms == 0 {
            return Err(Unsettled::NoDelivery);
        }
        let owned = [
            (IDEMPOTENCE, "false".to_owned()),
            (DELIVERY, ms.to_string()),
            (AUTO_CREATE, "false".to_owned()),
        ];
        let config = configured(settings, &owned, &[], &[(ACKS, "all"), (LINGER, "0")])?;
        let producer = config.create().map_err(|e| unsettled(&e))?;
        Ok(Producing {
            producer,
            config,
            delivery: Duration::from_millis(ms),
        })
    }

    /// Its settings, as made.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// How long it tries a message.
    pub fn delivery(&self) -> Duration {
        self.delivery
    }
}

/// The readers' settings, the host's and the library's, and the prefix their
/// groups are named under: a principal's grant is on it.
pub struct Readers {
    config: ClientConfig,
    prefix: String,
}

impl Readers {
    /// Readers of `settings`, each one's group `<prefix><pid>-<n>`.
    pub fn new(settings: &Settings, prefix: impl Into<String>) -> Result<Readers, Unsettled> {
        let prefix = prefix.into();
        if prefix.is_empty() {
            return Err(Unsettled::NoPrefix);
        }
        let config = configured(settings, &reader_owned(), &[GROUP], &[])?;
        Ok(Readers { config, prefix })
    }

    /// Their settings, the group aside.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// Their groups' prefix.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }
}

/// The broker: its producer and its readers, each of its own settings.
pub struct Kafka {
    producing: Producing,
    readers: Readers,
}

impl Kafka {
    /// The broker of `producing` and `readers`.
    pub fn new(producing: Producing, readers: Readers) -> Kafka {
        Kafka { producing, readers }
    }

    /// Its producer.
    pub fn producing(&self) -> &Producing {
        &self.producing
    }

    /// Its readers.
    pub fn readers(&self) -> &Readers {
        &self.readers
    }
}

/// A reader reading: dropped, its thread stops and is joined.
pub struct Reading {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    group: String,
}

impl Reading {
    /// Its group: one that commits nothing.
    pub fn group(&self) -> &str {
        &self.group
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Broker for Kafka {
    type Reading = Reading;

    fn send(
        &self,
        topic: &str,
        wire: Wire,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static {
        let headers = wire
            .headers
            .iter()
            .fold(OwnedHeaders::new(), |h, (key, value)| {
                h.insert(Header {
                    key,
                    value: Some(value.as_slice()),
                })
            });
        let record = FutureRecord::to(topic)
            .key(wire.key.as_slice())
            .payload(wire.payload.as_slice())
            .headers(headers);
        // Enqueued here, as the carrier stamps it: librdkafka copies it.
        let enqueued = self
            .producing
            .producer
            .send_result(record)
            .map_err(|(e, _)| e);
        async move {
            match enqueued {
                Err(e) => Err(refusal(&e)),
                Ok(delivery) => match delivery.await {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err((e, _))) => Err(refusal(&e)),
                    Err(_) => Err(Refusal::Unknown("its delivery cancelled".to_owned())),
                },
            }
        }
    }

    fn delivery(&self) -> Duration {
        self.producing.delivery
    }

    fn ready(
        &self,
        topics: Vec<String>,
        deadline: Deadline,
    ) -> impl Future<Output = Result<(), Unready>> + Send {
        let producer = self.producing.producer.clone();
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), Unready>>();
        // Held by the gate's future: dropped with it, the thread stops at its
        // next pause.
        let (alive, gone) = mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("bus-producer".to_owned())
            .spawn(move || {
                let client = producer.client();
                let ready = topics.iter().try_for_each(|topic| {
                    tried(&deadline, &gone, || {
                        let led = leaders(client, topic, &deadline)?;
                        connected(client, topic, &led, &deadline)
                    })
                });
                let _ = tx.send(ready);
            });
        async move {
            let _alive = alive;
            thread.map_err(|e| Unready::harness(format!("the producer's thread: {e}")))?;
            match rx.await {
                Ok(ready) => ready,
                Err(_) => Err(Unready::harness("the producer's thread ended")),
            }
        }
    }

    fn read(
        &self,
        topics: Vec<String>,
        mut seen: Seen,
        failed: Failed,
        deadline: Deadline,
    ) -> impl Future<Output = Result<Reading, Unready>> + Send {
        let group = format!(
            "{}{}-{}",
            self.readers.prefix,
            std::process::id(),
            READERS.fetch_add(1, Ordering::Relaxed)
        );
        let mut config = self.readers.config.clone();
        config.set(GROUP.name, &group);
        // The very map the reader is made of, read back.
        let mut owned = reader_owned();
        owned.push((GROUP, group.clone()));
        let checked = read_back(&config, &owned);
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), Unready>>();
        let (alive, gone) = mpsc::channel::<()>();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::Builder::new()
            .name("bus-reader".to_owned())
            .spawn(move || {
                if let Err(e) = checked {
                    return drop(tx.send(Err(Unready::harness(e.to_string()))));
                }
                let consumer: BaseConsumer = match config.create() {
                    Ok(c) => c,
                    Err(e) => {
                        return drop(tx.send(Err(Unready::harness(unsettled(&e).to_string()))));
                    }
                };
                let positioned = proven(&consumer, &topics, &deadline, &gone)
                    .and_then(|()| position(&consumer, &topics, &deadline, &gone));
                if let Err(unready) = positioned {
                    return drop(tx.send(Err(unready)));
                }
                drop(gone);
                if tx.send(Ok(())).is_err() {
                    return;
                }
                while !stopping.load(Ordering::SeqCst) {
                    match consumer.poll(POLL) {
                        None => {}
                        Some(Ok(m)) => seen(m.topic(), wire_of(&m)),
                        Some(Err(e)) if transient(&e) => {}
                        Some(Err(e)) => return failed(e.to_string()),
                    }
                }
            });
        async move {
            let _alive = alive;
            let thread =
                thread.map_err(|e| Unready::harness(format!("the reader's thread: {e}")))?;
            let reading = Reading {
                stop,
                thread: Some(thread),
                group,
            };
            match rx.await {
                Ok(Ok(())) => Ok(reading),
                Ok(Err(unready)) => Err(unready),
                Err(_) => Err(Unready::harness("the reader's thread ended")),
            }
        }
    }
}

/// A try's outcome before T0: done, or not yet — tried again — or never.
enum Try {
    Again(Unready),
    Never(Unready),
}

/// `step` tried until it is done, never can be, or `deadline` passes — a
/// pause apart —, or its gate is gone: the last try's reason, with the
/// tries' count.
fn tried<T>(
    deadline: &Deadline,
    gone: &mpsc::Receiver<()>,
    mut step: impl FnMut() -> Result<T, Try>,
) -> Result<T, Unready> {
    let mut tries = 0u32;
    loop {
        tries = tries.saturating_add(1);
        let unready = match step() {
            Ok(done) => return Ok(done),
            Err(Try::Never(unready)) => return Err(unready),
            Err(Try::Again(unready)) => unready,
        };
        if deadline.passed() || !deadline.pause(gone, RETRY) || deadline.passed() {
            return Err(Unready {
                why: format!("{}; {tries} tries", unready.why),
                ..unready
            });
        }
    }
}

/// A call's wait: what is left of the deadline, at most [`ADMIN`], in whole
/// milliseconds rounded up — rdkafka truncates to them, and none is
/// librdkafka's "do not wait".
fn wait(deadline: &Deadline) -> Duration {
    let left = deadline.left().min(ADMIN);
    Duration::from_millis(u64::try_from(left.as_micros().div_ceil(1_000)).unwrap_or(u64::MAX))
}

/// What an error code says of a part of the client, and whether trying
/// again may change it.
fn unready(code: RDKafkaErrorCode, part: Part, why: String) -> Try {
    use RDKafkaErrorCode as Code;
    let kind = match code {
        Code::TopicAuthorizationFailed
        | Code::ClusterAuthorizationFailed
        | Code::GroupAuthorizationFailed => Unreadiness::Denied,
        Code::UnknownTopicOrPartition | Code::UnknownTopic => Unreadiness::Absent,
        Code::InvalidTopic => Unreadiness::Invalid,
        Code::LeaderNotAvailable
        | Code::NotLeaderForPartition
        | Code::OffsetNotAvailable
        | Code::ReplicaNotAvailable
        | Code::KafkaStorageError
        | Code::UnknownPartition
        | Code::FencedLeaderEpoch
        | Code::UnknownLeaderEpoch => Unreadiness::Leaderless,
        _ => Unreadiness::Unreachable,
    };
    let unready = Unready { part, kind, why };
    match kind {
        Unreadiness::Denied | Unreadiness::Invalid => Try::Never(unready),
        _ => Try::Again(unready),
    }
}

/// `topic`'s partitions and their leaders: its metadata fetched on `client`,
/// which keeps its topic object and its leaders.
fn leaders<C: ClientContext>(
    client: &Client<C>,
    topic: &str,
    deadline: &Deadline,
) -> Result<Vec<(i32, i32)>, Try> {
    let fail = |code: RDKafkaErrorCode, partition: Option<i32>, why: String| {
        Err(unready(
            code,
            Part::Topic {
                name: topic.to_owned(),
                partition,
            },
            format!("{topic}: {why}"),
        ))
    };
    let metadata = match client.fetch_metadata(Some(topic), wait(deadline)) {
        Ok(m) => m,
        Err(e) => {
            let code = e
                .rdkafka_error_code()
                .unwrap_or(RDKafkaErrorCode::BrokerTransportFailure);
            return fail(code, None, e.to_string());
        }
    };
    let Some(found) = metadata.topics().iter().find(|m| m.name() == topic) else {
        return fail(
            RDKafkaErrorCode::UnknownTopic,
            None,
            "not in the answer".to_owned(),
        );
    };
    if let Some(e) = found.error() {
        let code = RDKafkaErrorCode::from(e);
        return fail(code, None, code.to_string());
    }
    if found.partitions().is_empty() {
        return fail(
            RDKafkaErrorCode::UnknownTopic,
            None,
            "no partition".to_owned(),
        );
    }
    let mut led = Vec::new();
    for p in found.partitions() {
        if let Some(e) = p.error() {
            let code = RDKafkaErrorCode::from(e);
            return fail(code, Some(p.id()), code.to_string());
        }
        // A leader of −1 is the offsets' query's to refuse, as an unknown
        // partition: leaderless, tried again.
        led.push((p.id(), p.leader()));
    }
    Ok(led)
}

/// Each leader's own connection up: one offsets' query on a partition it
/// leads, sent on its handle — the one the producer publishes on.
fn connected<C: ClientContext>(
    client: &Client<C>,
    topic: &str,
    led: &[(i32, i32)],
    deadline: &Deadline,
) -> Result<(), Try> {
    let mut by_leader = BTreeMap::new();
    for (partition, leader) in led {
        by_leader.entry(*leader).or_insert(*partition);
    }
    for partition in by_leader.into_values() {
        watermarks(client, topic, partition, deadline)?;
    }
    Ok(())
}

/// `partition`'s high watermark, queried on its leader's connection.
fn watermarks<C: ClientContext>(
    client: &Client<C>,
    topic: &str,
    partition: i32,
    deadline: &Deadline,
) -> Result<i64, Try> {
    client
        .fetch_watermarks(topic, partition, wait(deadline))
        .map(|(_, high)| high)
        .map_err(|e| {
            let code = e
                .rdkafka_error_code()
                .unwrap_or(RDKafkaErrorCode::BrokerTransportFailure);
            unready(
                code,
                Part::Topic {
                    name: topic.to_owned(),
                    partition: Some(partition),
                },
                format!("{topic}/{partition}: {e}"),
            )
        })
}

/// The reader's group proven before anything is read (ADR-0055 decision 5):
/// its committed offsets asked for, each try at most [`PROOF`]; answered, it
/// is proven — a denial librdkafka queued before the answer discarded, or
/// the reader's first poll would fault a group proven; denied, in the answer
/// or on the queue — where librdkafka puts it, once —, never; otherwise tried
/// again until `deadline`, the last try's kind then. Nothing observed,
/// nothing to prove.
fn proven(
    consumer: &BaseConsumer,
    topics: &[String],
    deadline: &Deadline,
    gone: &mpsc::Receiver<()>,
) -> Result<(), Unready> {
    let Some(topic) = topics.first() else {
        return Ok(());
    };
    let mut asked = TopicPartitionList::new();
    asked.add_partition(topic, 0);
    tried(deadline, gone, || {
        let answer = consumer.committed_offsets(asked.clone(), wait(deadline).min(PROOF));
        let queued = consumer.poll(Duration::ZERO).and_then(Result::err);
        let why = || {
            [answer.as_ref().err(), queued.as_ref()]
                .into_iter()
                .flatten()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        };
        let at = |kind| Unready {
            part: Part::Group,
            kind,
            why: why(),
        };
        match proof(answer.as_ref().err().map(code_of), queued.as_ref()) {
            Proof::Proven => Ok(()),
            Proof::Denied => Err(Try::Never(at(Unreadiness::Denied))),
            Proof::Again(code) => Err(unready(code, Part::Group, why())),
        }
    })
}

/// What a try of a group's proof shows.
#[derive(Debug, PartialEq, Eq)]
enum Proof {
    /// The group answered.
    Proven,
    /// Its authorization denied it.
    Denied,
    /// Not yet: tried again, this code's kind at the deadline.
    Again(RDKafkaErrorCode),
}

/// A try's proof of a group from its answer — none when it answered, else its
/// code — and what its client's queue held after it, polled once with no
/// wait: denied in either, never proven, a denial on the queue being one
/// librdkafka put there once; answered, proven, a denial queued before it
/// discarded, a transient error too; any other error queued, or no answer,
/// tried again.
fn proof(answer: Option<RDKafkaErrorCode>, queued: Option<&KafkaError>) -> Proof {
    let queued_denial = queued.is_some_and(group_denied);
    match answer {
        Some(RDKafkaErrorCode::GroupAuthorizationFailed) => Proof::Denied,
        Some(_) if queued_denial => Proof::Denied,
        Some(code) => Proof::Again(code),
        None => match queued {
            Some(e) if queued_denial || transient(e) => Proof::Proven,
            Some(e) => Proof::Again(code_of(e)),
            None => Proof::Proven,
        },
    }
}

/// An error's code; none, the transport's.
fn code_of(e: &KafkaError) -> RDKafkaErrorCode {
    e.rdkafka_error_code()
        .unwrap_or(RDKafkaErrorCode::BrokerTransportFailure)
}

/// The group's denial, as librdkafka queues it.
fn group_denied(e: &KafkaError) -> bool {
    matches!(
        e,
        KafkaError::MessageConsumption(RDKafkaErrorCode::GroupAuthorizationFailed)
    )
}

/// Every partition of `topics` assigned at its end as read now, tried until
/// `deadline`.
fn position(
    consumer: &BaseConsumer,
    topics: &[String],
    deadline: &Deadline,
    gone: &mpsc::Receiver<()>,
) -> Result<(), Unready> {
    let client = consumer.client();
    let mut assignment = TopicPartitionList::new();
    for topic in topics {
        let ends = tried(deadline, gone, || {
            leaders(client, topic, deadline)?
                .into_iter()
                .map(|(p, _)| watermarks(client, topic, p, deadline).map(|high| (p, high)))
                .collect::<Result<Vec<_>, _>>()
        })?;
        for (p, high) in ends {
            assignment
                .add_partition_offset(topic, p, Offset::Offset(high))
                .map_err(|e| Unready::harness(e.to_string()))?;
        }
    }
    consumer
        .assign(&assignment)
        .map_err(|e| Unready::harness(e.to_string()))
}

/// A message read, as the carrier takes it.
fn wire_of(m: &BorrowedMessage<'_>) -> Wire {
    let headers = m
        .headers()
        .map(|h| {
            (0..h.count())
                .map(|i| {
                    let x = h.get(i);
                    (x.key.to_owned(), x.value.unwrap_or_default().to_vec())
                })
                .collect()
        })
        .unwrap_or_default();
    Wire {
        key: m.key().unwrap_or_default().to_vec(),
        headers,
        payload: m.payload().unwrap_or_default().to_vec(),
    }
}

/// A consumer's error that passes: the broker's connection, retried.
fn transient(e: &KafkaError) -> bool {
    matches!(
        e,
        KafkaError::MessageConsumption(
            RDKafkaErrorCode::BrokerTransportFailure | RDKafkaErrorCode::AllBrokersDown
        )
    )
}

/// A producer's error as a refusal: the broker's authorization denied — the
/// stand's —, the producer's own queue full — the harness's —; not persisted
/// only where the broker refused it, or it never left; unknown otherwise. A
/// producer that is not idempotent has no fatal error of librdkafka's; one of
/// another broker's is [`Refusal::Fatal`].
fn refusal(e: &KafkaError) -> Refusal {
    use RDKafkaErrorCode as Code;
    match e.rdkafka_error_code() {
        Some(Code::Fatal) => Refusal::Fatal(e.to_string()),
        Some(Code::TopicAuthorizationFailed | Code::ClusterAuthorizationFailed) => {
            Refusal::Denied(e.to_string())
        }
        Some(Code::QueueFull) => Refusal::Full(e.to_string()),
        Some(
            Code::MessageSizeTooLarge
            | Code::InvalidMessage
            | Code::InvalidRecord
            | Code::UnknownTopicOrPartition
            | Code::UnknownTopic
            | Code::InvalidTopic,
        ) => Refusal::NotPersisted(e.to_string()),
        _ => Refusal::Unknown(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A group's proof by what a try shows (ADR-0055 decision 5).
    #[test]
    fn a_group_is_proven_by_its_answer_and_never_by_a_denial() {
        use RDKafkaErrorCode as Code;
        let consumed = |code| KafkaError::MessageConsumption(code);
        let denial = consumed(Code::GroupAuthorizationFailed);
        // Answered: proven — a denial queued before the answer discarded, a
        // transient error passing; another error queued tried again.
        assert_eq!(proof(None, None), Proof::Proven);
        assert_eq!(proof(None, Some(&denial)), Proof::Proven);
        assert_eq!(
            proof(None, Some(&consumed(Code::AllBrokersDown))),
            Proof::Proven
        );
        assert_eq!(
            proof(None, Some(&consumed(Code::UnknownTopicOrPartition))),
            Proof::Again(Code::UnknownTopicOrPartition)
        );
        // Denied in the answer, or on the queue: never proven.
        assert_eq!(
            proof(Some(Code::GroupAuthorizationFailed), None),
            Proof::Denied
        );
        assert_eq!(
            proof(Some(Code::RequestTimedOut), Some(&denial)),
            Proof::Denied
        );
        // No answer yet: tried again.
        assert_eq!(
            proof(Some(Code::RequestTimedOut), None),
            Proof::Again(Code::RequestTimedOut)
        );
        assert_eq!(
            proof(
                Some(Code::CoordinatorNotAvailable),
                Some(&consumed(Code::AllBrokersDown))
            ),
            Proof::Again(Code::CoordinatorNotAvailable)
        );
    }
}
