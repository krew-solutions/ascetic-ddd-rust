//! K3d (ADR-0047 decision 25): the library's broker over Kafka against
//! rdkafka's mock cluster, in the gate — a reader positioned at its topics'
//! ends sees what is produced after it and nothing before, key and headers
//! whole, its group committing nothing; a publish acknowledged, one the broker
//! cannot take not persisted, one past its timeout unknown.

#![cfg(feature = "kafka")]

use std::sync::mpsc;
use std::time::Duration;

use ascetic_ddd_load_run::bus::{Broker, Failed, Refusal, Seen, Wire};
use ascetic_ddd_load_run::kafka::Kafka;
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
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic(TOPIC, PARTITIONS, 1).unwrap();
    cluster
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
            .read(vec![TOPIC.to_owned()], seen, failed)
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

/// What the broker sets, the caller's settings beneath it: an idempotent
/// producer that lingers not, every replica's acknowledgement; a reader that
/// commits nothing, stores no offset, and fails on an offset out of range.
#[test]
fn the_settings_are_the_library_s() {
    let cluster = cluster();
    let kafka = Kafka::new(
        &cluster.bootstrap_servers(),
        &[("enable.auto.commit", "true"), ("linger.ms", "5")],
        2_000,
    )
    .unwrap();
    let p = kafka.producing();
    assert_eq!(p.get("enable.idempotence"), Some("true"));
    assert_eq!(p.get("acks"), Some("all"));
    assert_eq!(p.get("linger.ms"), Some("0"));
    assert_eq!(p.get("message.timeout.ms"), Some("2000"));
    let r = kafka.reading();
    assert_eq!(r.get("enable.auto.commit"), Some("false"));
    assert_eq!(r.get("enable.auto.offset.store"), Some("false"));
    assert_eq!(r.get("auto.offset.reset"), Some("error"));
}
