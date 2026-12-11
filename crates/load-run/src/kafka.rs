//! The library's broker over Kafka (ADR-0047 decision 25, feature `kafka`).
//!
//! - **The producer**: rdkafka's, as the producers a plan's publishes stand
//!   for — not idempotent, librdkafka's retries its own —, acknowledged by
//!   every in-sync replica, nothing lingering, its delivery timeout the
//!   caller's — at or below the channels' least —, no topic made by asking
//!   for it (K3h). A message the broker refused and never stored is
//!   [`Refusal::NotPersisted`]; a timeout, or an error that leaves it unknown
//!   whether it was stored, [`Refusal::Unknown`]. A retry may store a message
//!   twice: a publish is acknowledged, at least one copy.
//! - **Ready before T0** ([`Broker::ready`]): on a thread of its own, every
//!   topic's metadata fetched on the producer's client — the topic object its
//!   first publish would make, every partition's leader —, then one offsets'
//!   query on each leader's own connection, which the producer publishes on:
//!   nothing a first publish would build is left for it. Tried again, a pause
//!   apart, until the deadline, unless denied or invalid.
//! - **The reader**: a thread of its own, assigned at the ends of its topics'
//!   partitions, read before [`Broker::read`] returns — explicit offsets,
//!   tried again as the producer is; a group of its own, since librdkafka
//!   assigns nothing without one, which commits nothing and stores no offset;
//!   an offset out of range a failure, never a jump to the end. Its polls
//!   wait on rdkafka, not the run's clock: it stamps nothing — the carrier
//!   stamps each fact under its table's lock.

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

use crate::bus::{Broker, Failed, Refusal, Seen, Unreadiness, Unready, Wire};
use crate::clock::Deadline;

/// A call's longest wait for a broker's answer, within the deadline's.
const ADMIN: Duration = Duration::from_secs(10);

/// The pause between two tries before T0.
const RETRY: Duration = Duration::from_millis(50);

/// A poll's longest wait: how soon a reader dropped stops.
const POLL: Duration = Duration::from_millis(50);

/// Readers made in this process: each one's group its own.
static READERS: AtomicU64 = AtomicU64::new(0);

/// The broker.
pub struct Kafka {
    producer: FutureProducer,
    producing: ClientConfig,
    reading: ClientConfig,
}

impl Kafka {
    /// A broker at `brokers` (`host:port,…`), `extra` settings — SASL, say,
    /// or the retries of the producers a plan stands for — on its producer
    /// and its readers before the library's own, which win; a message given
    /// up `message_timeout_ms` after its send.
    pub fn new(
        brokers: &str,
        extra: &[(&str, &str)],
        message_timeout_ms: u64,
    ) -> Result<Kafka, String> {
        let base = || {
            let mut c = ClientConfig::new();
            c.set("bootstrap.servers", brokers);
            for (k, v) in extra {
                c.set(*k, *v);
            }
            c
        };
        let mut producing = base();
        producing
            .set("enable.idempotence", "false")
            .set("acks", "all")
            .set("linger.ms", "0")
            .set("message.timeout.ms", message_timeout_ms.to_string())
            .set("allow.auto.create.topics", "false");
        let mut reading = base();
        reading
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "false")
            .set("fetch.queue.backoff.ms", "1");
        let producer = producing.create().map_err(|e| e.to_string())?;
        Ok(Kafka {
            producer,
            producing,
            reading,
        })
    }

    /// The producer's settings.
    pub fn producing(&self) -> &ClientConfig {
        &self.producing
    }

    /// A reader's settings, its group aside.
    pub fn reading(&self) -> &ClientConfig {
        &self.reading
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
        let enqueued = self.producer.send_result(record).map_err(|(e, _)| e);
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

    fn ready(
        &self,
        topics: Vec<String>,
        deadline: Deadline,
    ) -> impl Future<Output = Result<(), Unready>> + Send {
        let producer = self.producer.clone();
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), Unready>>();
        // Held by the gate's future: dropped with it, the thread stops at its
        // next pause.
        let (alive, gone) = mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("bus-producer".to_owned())
            .spawn(move || {
                let client = producer.client();
                let ready = topics.iter().enumerate().try_for_each(|(t, topic)| {
                    tried(&deadline, &gone, || {
                        let led = leaders(client, t, topic, &deadline)?;
                        connected(client, t, topic, &led, &deadline)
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
            "load-run-{}-{}",
            std::process::id(),
            READERS.fetch_add(1, Ordering::Relaxed)
        );
        let mut config = self.reading.clone();
        config.set("group.id", &group);
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), Unready>>();
        let (alive, gone) = mpsc::channel::<()>();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::Builder::new()
            .name("bus-reader".to_owned())
            .spawn(move || {
                let consumer: BaseConsumer = match config.create() {
                    Ok(c) => c,
                    Err(e) => return drop(tx.send(Err(Unready::harness(e.to_string())))),
                };
                if let Err(unready) = position(&consumer, &topics, &deadline, &gone) {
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

/// What an error code says of a topic or a partition, and whether trying
/// again may change it.
fn unready(code: RDKafkaErrorCode, topic: usize, partition: Option<i32>, why: String) -> Try {
    use RDKafkaErrorCode as Code;
    let kind = match code {
        Code::TopicAuthorizationFailed | Code::ClusterAuthorizationFailed => Unreadiness::Denied,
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
    let unready = Unready {
        topic: Some(topic),
        partition,
        kind,
        why,
    };
    match kind {
        Unreadiness::Denied | Unreadiness::Invalid => Try::Never(unready),
        _ => Try::Again(unready),
    }
}

/// `topic`'s partitions and their leaders: its metadata fetched on `client`,
/// which keeps its topic object and its leaders.
fn leaders<C: ClientContext>(
    client: &Client<C>,
    t: usize,
    topic: &str,
    deadline: &Deadline,
) -> Result<Vec<(i32, i32)>, Try> {
    let fail = |code: RDKafkaErrorCode, partition: Option<i32>, why: String| {
        Err(unready(code, t, partition, format!("{topic}: {why}")))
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
    t: usize,
    topic: &str,
    led: &[(i32, i32)],
    deadline: &Deadline,
) -> Result<(), Try> {
    let mut by_leader = BTreeMap::new();
    for (partition, leader) in led {
        by_leader.entry(*leader).or_insert(*partition);
    }
    for partition in by_leader.into_values() {
        watermarks(client, t, topic, partition, deadline)?;
    }
    Ok(())
}

/// `partition`'s high watermark, queried on its leader's connection.
fn watermarks<C: ClientContext>(
    client: &Client<C>,
    t: usize,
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
                t,
                Some(partition),
                format!("{topic}/{partition}: {e}"),
            )
        })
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
    for (t, topic) in topics.iter().enumerate() {
        let ends = tried(deadline, gone, || {
            leaders(client, t, topic, deadline)?
                .into_iter()
                .map(|(p, _)| watermarks(client, t, topic, p, deadline).map(|high| (p, high)))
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

/// A producer's error as a refusal: not persisted only where the broker
/// refused it, or it never left; unknown otherwise. A producer that is not
/// idempotent has no fatal error of librdkafka's; one of another broker's is
/// [`Refusal::Fatal`].
fn refusal(e: &KafkaError) -> Refusal {
    use RDKafkaErrorCode as Code;
    match e.rdkafka_error_code() {
        Some(Code::Fatal) => Refusal::Fatal(e.to_string()),
        Some(
            Code::MessageSizeTooLarge
            | Code::InvalidMessage
            | Code::InvalidRecord
            | Code::TopicAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::UnknownTopicOrPartition
            | Code::UnknownTopic
            | Code::InvalidTopic
            | Code::QueueFull,
        ) => Refusal::NotPersisted(e.to_string()),
        _ => Refusal::Unknown(e.to_string()),
    }
}
