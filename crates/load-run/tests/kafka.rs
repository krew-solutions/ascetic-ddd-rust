//! K3d and K3h (ADR-0047 decision 25): the library's broker over Kafka
//! against rdkafka's mock cluster, in the gate — a reader positioned at its
//! topics' ends sees what is produced after it and nothing before, key and
//! headers whole, its group committing nothing; a publish acknowledged, one
//! the broker cannot take not persisted, one past its timeout unknown. The
//! producer made ready before T0: its publishes go out on connections it
//! opened, every leader's; no producer id is waited for; an absent topic, a
//! leaderless partition, a leader not yet serving and a broker down each
//! tried until the deadline and refused by kind, a pause apart; a refusal
//! within the gate's bound, never blocking its runtime; a publish refused
//! once retried by its client.

#![cfg(feature = "kafka")]

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::future::Future;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::record::{Header, Record};
use ascetic_ddd_command_log::render::RunSecret;
use ascetic_ddd_load_run::bus::{
    Broker, BusCarrier, BusStand, Config, Fact, Failed, Message, Refusal, Seen, Unreadiness,
    Unready, Wire,
};
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::{Clock, Deadline, RealClock};
use ascetic_ddd_load_run::kafka::Kafka;
use ascetic_ddd_load_run::stand::Opening;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};

const TOPIC: &str = "t.c";
const PARTITIONS: i32 = 3;

fn wire(n: u8) -> Wire {
    Wire {
        key: vec![b'k', n],
        headers: vec![
            ("correlation".to_owned(), vec![n; 3]),
            ("event".to_owned(), b"e".to_vec()),
        ],
        payload: vec![n; 16],
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
}

fn cluster() -> MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
    cluster_of(1)
}

/// `brokers` brokers, the topic's partitions led by brokers 1, 2, 3, … in
/// turn.
fn cluster_of(brokers: i32) -> MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
    let cluster = MockCluster::new(brokers).unwrap();
    cluster.create_topic(TOPIC, PARTITIONS, 1).unwrap();
    for p in 0..PARTITIONS {
        cluster
            .partition_leader(TOPIC, p, Some(p % brokers + 1))
            .unwrap();
    }
    cluster
}

fn within(ms: u64) -> Deadline {
    Deadline::after(Duration::from_millis(ms))
}

#[expect(
    clippy::disallowed_methods,
    reason = "a test's wait for the mock broker, no run's clock"
)]
fn pause(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

/// The tries a refusal's why counts.
fn tries(u: &Unready) -> u32 {
    let (head, _) = u.why.rsplit_once(" tries").expect("a count of tries");
    head.rsplit(' ').next().unwrap().parse().unwrap()
}

/// What a reader positioned between two publishes sees: the second alone,
/// whole; and what its group committed: nothing. Its position is explicit:
/// with the broker refusing every offset query once it is positioned, the
/// second publish acknowledged meanwhile is still seen — a position at the
/// end resolved lazily, after it, would miss it.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test's wait for the mock broker's delivery, no run's clock"
)]
fn a_reader_sees_what_is_produced_after_it_is_positioned() {
    let cluster = cluster();
    let servers = cluster.bootstrap_servers();
    let kafka = Kafka::new(&servers, &[], 10_000).unwrap();
    runtime().block_on(async {
        kafka.send(TOPIC, wire(1)).await.unwrap();
        let (tx, rx) = mpsc::channel();
        let seen: Seen = Box::new(move |topic: &str, w: Wire| {
            let _ = tx.send((topic.to_owned(), w));
        });
        let failed: Failed = Box::new(|why: String| panic!("the reader failed: {why}"));
        let reading = kafka
            .read(vec![TOPIC.to_owned()], seen, failed, within(10_000))
            .await
            .unwrap();
        let refused = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION; 20];
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &refused);
        kafka.send(TOPIC, wire(2)).await.unwrap();
        cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
        let got = rx.recv_timeout(Duration::from_secs(20)).unwrap();
        assert_eq!(got, (TOPIC.to_owned(), wire(2)));
        assert!(rx.recv_timeout(Duration::from_millis(500)).is_err());
        let group = reading.group().to_owned();
        drop(reading);
        // Its group's offsets: none committed.
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &servers)
            .set("group.id", &group)
            .create()
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        for p in 0..PARTITIONS {
            partitions.add_partition(TOPIC, p);
        }
        let committed = consumer
            .committed_offsets(partitions, Duration::from_secs(10))
            .unwrap();
        for e in committed.elements() {
            assert_eq!(e.offset(), Offset::Invalid, "{e:?}");
        }
    });
}

/// A publish acknowledged; one larger than the producer takes, never sent:
/// not persisted; one to a broker that went down, past its timeout: unknown.
#[test]
fn a_publish_ends_as_its_broker_answers() {
    let cluster = cluster();
    let servers = cluster.bootstrap_servers();
    runtime().block_on(async {
        let kafka = Kafka::new(&servers, &[("message.max.bytes", "1000")], 10_000).unwrap();
        assert_eq!(kafka.send(TOPIC, wire(1)).await, Ok(()));
        let large = Wire {
            payload: vec![0; 2_000],
            ..wire(2)
        };
        assert!(
            matches!(
                kafka.send(TOPIC, large).await,
                Err(Refusal::NotPersisted(_))
            ),
            "a message past the producer's size"
        );
        let quick = Kafka::new(&servers, &[], 500).unwrap();
        cluster.broker_down(1).unwrap();
        assert!(
            matches!(quick.send(TOPIC, wire(3)).await, Err(Refusal::Unknown(_))),
            "a message past its timeout"
        );
    });
}

/// What the broker sets, the caller's settings beneath it: a producer as the
/// ones a plan stands for — not idempotent, its retries librdkafka's or the
/// caller's —, every replica's acknowledgement, no lingering, no topic made
/// by asking for it; a reader that commits nothing, stores no offset, and
/// fails on an offset out of range.
#[test]
fn the_settings_are_the_library_s() {
    let cluster = cluster();
    let kafka = Kafka::new(
        &cluster.bootstrap_servers(),
        &[
            ("enable.auto.commit", "true"),
            ("linger.ms", "5"),
            ("enable.idempotence", "true"),
        ],
        2_000,
    )
    .unwrap();
    let p = kafka.producing();
    assert_eq!(p.get("enable.idempotence"), Some("false"));
    assert_eq!(p.get("acks"), Some("all"));
    assert_eq!(p.get("linger.ms"), Some("0"));
    assert_eq!(p.get("message.timeout.ms"), Some("2000"));
    assert_eq!(p.get("allow.auto.create.topics"), Some("false"));
    assert_eq!(p.get("retries"), None);
    let r = kafka.reading();
    assert_eq!(r.get("enable.auto.commit"), Some("false"));
    assert_eq!(r.get("enable.auto.offset.store"), Some("false"));
    assert_eq!(r.get("auto.offset.reset"), Some("error"));
}

/// Made ready, the producer publishes on connections it opened before: every
/// new connection then failing, a publish to every partition is still
/// acknowledged — on one broker, and on three, each partition led by
/// another.
#[test]
fn a_ready_producer_publishes_on_connections_it_opened() {
    for brokers in [1, 3] {
        let cluster = cluster_of(brokers);
        let servers = cluster.bootstrap_servers();
        let kafka = Kafka::new(&servers, &[], 2_000).unwrap();
        runtime().block_on(async {
            kafka
                .ready(vec![TOPIC.to_owned()], within(10_000))
                .await
                .unwrap();
            let refused = [RDKafkaRespErr::RD_KAFKA_RESP_ERR__TRANSPORT; 1_000];
            cluster.request_errors(RDKafkaApiKey::ApiVersion, &refused);
            for n in 0..30 {
                assert_eq!(kafka.send(TOPIC, wire(n)).await, Ok(()), "{brokers}: {n}");
            }
            cluster.clear_request_errors(RDKafkaApiKey::ApiVersion);
        });
        // Every partition published on.
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &servers)
            .create()
            .unwrap();
        for p in 0..PARTITIONS {
            let (_, high) = consumer
                .fetch_watermarks(TOPIC, p, Duration::from_secs(10))
                .unwrap();
            assert!(
                high > 0,
                "{brokers} brokers: partition {p} not published on"
            );
        }
    }
}

/// No producer id is asked for: the broker refusing every one, a publish is
/// acknowledged within a timeout shorter than its retries.
#[test]
fn a_producer_id_never_delays_a_publish() {
    let cluster = cluster();
    let refused = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE; 100];
    cluster.request_errors(RDKafkaApiKey::InitProducerId, &refused);
    let kafka = Kafka::new(&cluster.bootstrap_servers(), &[], 1_000).unwrap();
    runtime().block_on(async {
        assert_eq!(kafka.send(TOPIC, wire(1)).await, Ok(()));
    });
}

/// A topic absent from the broker is tried until the deadline, a pause apart,
/// and refused as absent — never made; one made meanwhile is ready.
#[test]
fn an_absent_topic_is_waited_for_and_refused_at_the_deadline() {
    let cluster = cluster();
    let kafka = Kafka::new(&cluster.bootstrap_servers(), &[], 2_000).unwrap();
    let rt = runtime();
    let absent = rt
        .block_on(kafka.ready(vec![TOPIC.to_owned(), "absent".to_owned()], within(1_000)))
        .unwrap_err();
    assert_eq!(
        (absent.topic, absent.partition, absent.kind),
        (Some(1), None, Unreadiness::Absent),
        "{absent:?}"
    );
    // A pause apart: about a second's worth of 50 ms pauses.
    assert!((2..=25).contains(&tries(&absent)), "{absent:?}");
    let late = kafka.ready(vec!["late".to_owned()], within(10_000));
    pause(300);
    cluster.create_topic("late", 1, 1).unwrap();
    rt.block_on(late).unwrap();
}

/// A partition with no leader is waited for until it has one; one that never
/// does is refused as leaderless, its partition named.
#[test]
fn a_leaderless_partition_is_waited_for() {
    let cluster = cluster();
    cluster.partition_leader(TOPIC, 2, None).unwrap();
    let kafka = Kafka::new(&cluster.bootstrap_servers(), &[], 2_000).unwrap();
    let rt = runtime();
    let never = rt
        .block_on(kafka.ready(vec![TOPIC.to_owned()], within(500)))
        .unwrap_err();
    assert_eq!(
        (never.topic, never.partition, never.kind),
        (Some(0), Some(2), Unreadiness::Leaderless),
        "{never:?}"
    );
    let led = kafka.ready(vec![TOPIC.to_owned()], within(10_000));
    pause(500);
    cluster.partition_leader(TOPIC, 2, Some(1)).unwrap();
    rt.block_on(led).unwrap();
}

/// A reader's leader that does not serve its partition yet is waited for; one
/// that never does refuses it as leaderless.
#[test]
fn a_leader_not_yet_serving_is_waited_for() {
    let cluster = cluster();
    let kafka = Kafka::new(&cluster.bootstrap_servers(), &[], 2_000).unwrap();
    let rt = runtime();
    let read = |ms: u64| {
        let seen: Seen = Box::new(|_: &str, _: Wire| {});
        let failed: Failed = Box::new(|_: String| {});
        kafka.read(vec![TOPIC.to_owned()], seen, failed, within(ms))
    };
    cluster.request_errors(
        RDKafkaApiKey::ListOffsets,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION],
    );
    rt.block_on(read(10_000)).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::ListOffsets,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION; 1_000],
    );
    let never = match rt.block_on(read(500)) {
        Ok(_) => panic!("positioned against a leader that never serves"),
        Err(u) => u,
    };
    assert_eq!(
        (never.topic, never.kind),
        (Some(0), Unreadiness::Leaderless),
        "{never:?}"
    );
    assert!(never.partition.is_some(), "{never:?}");
    cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
}

/// A publish the broker refuses once, retriably, is retried by its client
/// and acknowledged: the producers a plan stands for retry.
#[test]
fn a_publish_refused_once_is_retried_by_its_client() {
    let cluster = cluster();
    let kafka = Kafka::new(&cluster.bootstrap_servers(), &[], 5_000).unwrap();
    runtime().block_on(async {
        kafka
            .ready(vec![TOPIC.to_owned()], within(10_000))
            .await
            .unwrap();
        cluster.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS],
        );
        assert_eq!(kafka.send(TOPIC, wire(1)).await, Ok(()));
    });
}

/// A stand of one channel on the topic, observing it.
struct Stand;

impl BusStand for Stand {
    fn topic(&self, _: &str) -> Result<String, String> {
        Ok(TOPIC.to_owned())
    }

    fn observed(&self, _: &Header) -> Vec<String> {
        vec!["c".to_owned()]
    }

    fn frame(
        &self,
        _: &Record,
        message: Message,
    ) -> impl Future<Output = Result<Wire, String>> + Send {
        std::future::ready(Ok(Wire {
            key: message.key.into_bytes(),
            headers: vec![],
            payload: message.payload,
        }))
    }

    fn facts(&self, _: &str, _: &Wire, _: &mut Vec<Fact>) -> Result<(), String> {
        Ok(())
    }
}

fn bus_header() -> Header {
    let mut h = fixture::header();
    h.operations.clear();
    h.calls.clear();
    h.channels.truncate(1);
    h
}

/// Every broker down: the producer's gate refused as unreachable within the
/// opening's bound, measured on the real clock; and its future never blocks
/// its runtime — dropped at 100 ms, it is gone by then.
#[test]
fn a_gate_keeps_within_its_bound_and_never_blocks() {
    let cluster = cluster();
    cluster.broker_down(-1).unwrap();
    let header = Arc::new(bus_header());
    let kafka = Kafka::new(&cluster.bootstrap_servers(), &[], 2_000).unwrap();
    let carrier: BusCarrier<RealClock, _, _> = BusCarrier::new(
        header.clone(),
        Stand,
        kafka,
        Config::new(RunSecret::new([7; 32])),
    )
    .unwrap();
    let clock = RealClock::start(u64::MAX).unwrap();
    let opening = Opening {
        header: &header,
        namespace: Namespace(1),
        bound: 1_000_000,
    };
    runtime().block_on(async {
        let start = clock.now();
        let refused = match Carrier::<RealClock>::gate(&carrier, 0, opening).await {
            Some(Err(refused)) => refused,
            other => panic!("{other:?}"),
        };
        let took = clock.now() - start;
        assert_eq!(refused.gate, "bus.producing.t0.unreachable", "{refused:?}");
        assert!(took <= 1_000_000, "{took} µs");
        let start = clock.now();
        tokio::select! {
            biased;
            () = clock.sleep_until(start + 100_000) => {}
            _ = Carrier::<RealClock>::gate(&carrier, 0, opening) => panic!("answered at once"),
        }
        let took = clock.now() - start;
        assert!(took <= 300_000, "the gate blocked its runtime {took} µs");
    });
}
