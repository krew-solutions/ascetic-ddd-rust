//! The library's broker over Kafka (ADR-0047 decision 25, feature `kafka`).
//!
//! - **The producer**: rdkafka's, idempotent, acknowledged by every in-sync
//!   replica, nothing lingering, its delivery timeout the caller's — at or
//!   below the channels' least. A message the broker refused and never stored
//!   is [`Refusal::NotPersisted`]; a timeout, or an error that leaves it
//!   unknown whether it was stored, [`Refusal::Unknown`]; a fatal producer
//!   error [`Refusal::Fatal`].
//! - **The reader**: a thread of its own, assigned at the ends of its topics'
//!   partitions, read before [`Broker::read`] returns — explicit offsets; a
//!   group of its own, since librdkafka assigns nothing without one, which
//!   commits nothing and stores no offset; an offset out of range a failure,
//!   never a jump to the end. Its polls wait on rdkafka, not the run's clock:
//!   it stamps nothing — the carrier stamps each fact under its table's lock.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Header, Headers, Message as _, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};

use crate::bus::{Broker, Failed, Refusal, Seen, Wire};

/// How long a reader waits for its topics' metadata and watermarks.
const ADMIN: Duration = Duration::from_secs(10);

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
    /// A broker at `brokers` (`host:port,…`), `extra` settings — SASL, say —
    /// on its producer and its readers before the library's own, which win;
    /// a message given up `message_timeout_ms` after its send.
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
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("linger.ms", "0")
            .set("message.timeout.ms", message_timeout_ms.to_string());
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
        let fatal = self.producer.client().fatal_error();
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
            if let Some((_, why)) = fatal {
                return Err(Refusal::Fatal(why));
            }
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

    fn read(
        &self,
        topics: Vec<String>,
        mut seen: Seen,
        failed: Failed,
    ) -> impl Future<Output = Result<Reading, String>> + Send {
        let group = format!(
            "load-run-{}-{}",
            std::process::id(),
            READERS.fetch_add(1, Ordering::Relaxed)
        );
        let mut config = self.reading.clone();
        config.set("group.id", &group);
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::Builder::new()
            .name("bus-reader".to_owned())
            .spawn(move || {
                let consumer: BaseConsumer = match config.create() {
                    Ok(c) => c,
                    Err(e) => return drop(tx.send(Err(e.to_string()))),
                };
                if let Err(why) = position(&consumer, &topics) {
                    return drop(tx.send(Err(why)));
                }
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
            let thread = thread.map_err(|e| e.to_string())?;
            let reading = Reading {
                stop,
                thread: Some(thread),
                group,
            };
            match rx.await {
                Ok(Ok(())) => Ok(reading),
                Ok(Err(why)) => Err(why),
                Err(_) => Err("the reader's thread ended".to_owned()),
            }
        }
    }
}

/// Every partition of `topics` assigned at its end as read now.
fn position(consumer: &BaseConsumer, topics: &[String]) -> Result<(), String> {
    let mut assignment = TopicPartitionList::new();
    for topic in topics {
        let metadata = consumer
            .fetch_metadata(Some(topic), ADMIN)
            .map_err(|e| format!("{topic}: {e}"))?;
        let t = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| format!("{topic}: no such topic"))?;
        if let Some(e) = t.error() {
            return Err(format!("{topic}: {e:?}"));
        }
        if t.partitions().is_empty() {
            return Err(format!("{topic}: no partition"));
        }
        for p in t.partitions() {
            let (_, high) = consumer
                .fetch_watermarks(topic, p.id(), ADMIN)
                .map_err(|e| format!("{topic}/{}: {e}", p.id()))?;
            assignment
                .add_partition_offset(topic, p.id(), Offset::Offset(high))
                .map_err(|e| e.to_string())?;
        }
    }
    consumer.assign(&assignment).map_err(|e| e.to_string())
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
/// refused it, or it never left; unknown otherwise.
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
