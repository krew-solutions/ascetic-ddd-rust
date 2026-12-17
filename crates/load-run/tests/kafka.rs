//! K3d and K3h (ADR-0054 decision 25): the library's broker over Kafka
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
use ascetic_ddd_command_log::record::Record;
use ascetic_ddd_command_log::render::RunSecret;
use ascetic_ddd_command_log::validate::Peaks;
use ascetic_ddd_load_run::bus::{
    Broker, BusCarrier, BusStand, Config, Fact, Failed, Message, Part, Refusal, Seen, Unreadiness,
    Unready, Wire,
};
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::{Clock, Deadline, RealClock};
use ascetic_ddd_load_run::kafka::{Kafka, Producing, Readers, Settings, Unsettled};
use ascetic_ddd_load_run::source::Plan;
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

/// The broker at `servers`, `extra` on both its clients, a message given up
/// `delivery` ms after its send.
fn kafka_of(servers: &str, extra: &[(&str, &str)], delivery: u64) -> Kafka {
    let settings = extra
        .iter()
        .fold(Settings::new(servers), |s, (k, v)| s.with(*k, *v));
    Kafka::new(
        Producing::new(&settings, Duration::from_millis(delivery)).unwrap(),
        Readers::new(&settings, "load-run-").unwrap(),
    )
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
    let kafka = kafka_of(&servers, &[], 10_000);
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
        let kafka = kafka_of(&servers, &[("message.max.bytes", "1000")], 10_000);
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
        let quick = kafka_of(&servers, &[], 500);
        cluster.broker_down(1).unwrap();
        assert!(
            matches!(quick.send(TOPIC, wire(3)).await, Err(Refusal::Unknown(_))),
            "a message past its timeout"
        );
    });
}

/// The settings of each role (ADR-0055 decision 4): an owned property
/// refused under any spelling of the host's; a defaulted one the host's when
/// it sets it, the library setting nothing for it then; no acknowledgement
/// refused under any spelling; a plugin's libraries never taken; anything
/// else passed through. Nothing set but the owned, the defaulted and the
/// host's keys.
#[test]
fn each_role_s_settings_are_classified_by_what_librdkafka_makes_of_them() {
    let cluster = cluster();
    let servers = cluster.bootstrap_servers();
    let settings = |extra: &[(&str, &str)]| {
        extra
            .iter()
            .fold(Settings::new(&servers), |s, (k, v)| s.with(*k, *v))
    };
    let producing = |extra: &[(&str, &str)]| {
        Producing::new(&settings(extra), Duration::from_millis(2_000)).map(|p| p.config().clone())
    };
    let readers = |extra: &[(&str, &str)]| {
        Readers::new(&settings(extra), "load-run-").map(|r| r.config().clone())
    };
    let owned = |key: &str, property: &'static str| Unsettled::Owned {
        key: key.to_owned(),
        property,
    };
    // Owned, under its name and its aliases.
    for (key, property) in [
        ("enable.idempotence", "enable.idempotence"),
        ("message.timeout.ms", "message.timeout.ms"),
        ("delivery.timeout.ms", "message.timeout.ms"),
        ("allow.auto.create.topics", "allow.auto.create.topics"),
        ("metadata.broker.list", "bootstrap.servers"),
    ] {
        assert_eq!(
            producing(&[(key, "1")]).err(),
            Some(owned(key, property)),
            "{key}"
        );
    }
    for (key, value, property) in [
        ("enable.auto.commit", "true", "enable.auto.commit"),
        (
            "enable.auto.offset.store",
            "true",
            "enable.auto.offset.store",
        ),
        ("auto.offset.reset", "earliest", "auto.offset.reset"),
        ("enable.partition.eof", "true", "enable.partition.eof"),
        ("fetch.queue.backoff.ms", "5", "fetch.queue.backoff.ms"),
        ("group.id", "mine", "group.id"),
        ("bootstrap.servers", "elsewhere:1", "bootstrap.servers"),
    ] {
        assert_eq!(
            readers(&[(key, value)]).err(),
            Some(owned(key, property)),
            "{key}"
        );
    }
    // Defaulted: the library's, or the host's under any spelling.
    let native = |c: &ClientConfig, key: &str| c.create_native_config().unwrap().get(key).unwrap();
    let plain = producing(&[]).unwrap();
    assert_eq!(native(&plain, "linger.ms"), "0");
    assert_eq!(native(&plain, "request.required.acks"), "-1");
    assert_eq!(native(&plain, "enable.idempotence"), "false");
    assert_eq!(native(&plain, "message.timeout.ms"), "2000");
    assert_eq!(native(&plain, "allow.auto.create.topics"), "false");
    let lingering = producing(&[("queue.buffering.max.ms", "5"), ("acks", "1")]).unwrap();
    assert_eq!(native(&lingering, "linger.ms"), "5");
    assert_eq!(native(&lingering, "request.required.acks"), "1");
    assert_eq!(lingering.get("linger.ms"), None);
    assert_eq!(lingering.get("request.required.acks"), None);
    for key in ["acks", "request.required.acks"] {
        assert_eq!(
            producing(&[(key, "0")]).err(),
            Some(Unsettled::Unacknowledged {
                key: key.to_owned()
            })
        );
    }
    let plain = readers(&[]).unwrap();
    assert_eq!(native(&plain, "enable.auto.commit"), "false");
    assert_eq!(native(&plain, "enable.auto.offset.store"), "false");
    assert_eq!(native(&plain, "enable.partition.eof"), "false");
    assert_eq!(native(&plain, "fetch.queue.backoff.ms"), "1");
    // Forbidden, before anything is loaded.
    assert_eq!(
        producing(&[("plugin.library.paths", "./absent")]).err(),
        Some(Unsettled::Forbidden {
            key: "plugin.library.paths".to_owned()
        })
    );
    // Passed through: a flag of no role's, the queue's limits.
    let through = [
        ("socket.keepalive.enable", "true"),
        ("queue.buffering.max.messages", "10"),
        ("message.max.bytes", "100000"),
    ];
    let p = producing(&through).unwrap();
    let r = readers(&through[..1]).unwrap();
    // Nothing set but the owned, the defaulted and the host's.
    let producer_keys = [
        "bootstrap.servers",
        "enable.idempotence",
        "message.timeout.ms",
        "allow.auto.create.topics",
        "request.required.acks",
        "linger.ms",
    ];
    let reader_keys = [
        "bootstrap.servers",
        "enable.auto.commit",
        "enable.auto.offset.store",
        "auto.offset.reset",
        "enable.partition.eof",
        "fetch.queue.backoff.ms",
    ];
    for (config, library) in [(&p, &producer_keys[..]), (&r, &reader_keys[..])] {
        for key in config.config_map().keys() {
            assert!(
                library.contains(key) || through.iter().any(|(k, _)| k == key),
                "{key} set by no class"
            );
        }
    }
}

/// A value refused by librdkafka is never in the refusal, nor in the
/// settings' debug form: it may be a secret (ADR-0055 decision 4; M-g).
#[test]
fn a_value_refused_is_never_printed() {
    let settings = Settings::new("localhost:1").with("ssl.key.password", "S3CRET-VALUE");
    assert!(!format!("{settings:?}").contains("S3CRET"));
    let refused = Producing::new(&settings, Duration::from_millis(1_000))
        .err()
        .expect("refused in a build without OpenSSL");
    assert!(
        matches!(&refused, Unsettled::Refused { key, .. } if key == "ssl.key.password"),
        "{refused:?}"
    );
    assert!(!refused.to_string().contains("S3CRET"), "{refused}");
    assert!(!format!("{refused:?}").contains("S3CRET"), "{refused:?}");
    let unknown = Settings::new("localhost:1").with("no.such.key", "S3CRET-VALUE");
    let refused = Readers::new(&unknown, "load-run-").err().unwrap();
    assert!(
        !format!("{refused} {refused:?}").contains("S3CRET"),
        "{refused:?}"
    );
}

/// The delivery timeout in whole milliseconds rounded up — never before the
/// bound it stands for —, none refused; a group prefix, none refused, each
/// reader's group under it.
#[test]
fn the_delivery_rounds_up_and_the_group_is_the_host_s_prefix_s() {
    let cluster = cluster();
    let settings = Settings::new(cluster.bootstrap_servers());
    let delivery =
        |us: u64| Producing::new(&settings, Duration::from_micros(us)).map(|p| p.delivery());
    assert_eq!(delivery(2_500_400), Ok(Duration::from_millis(2_501)));
    assert_eq!(delivery(2_500_000), Ok(Duration::from_millis(2_500)));
    assert_eq!(delivery(1), Ok(Duration::from_millis(1)));
    assert_eq!(delivery(0), Err(Unsettled::NoDelivery));
    assert_eq!(Readers::new(&settings, "").err(), Some(Unsettled::NoPrefix));
    let kafka = Kafka::new(
        Producing::new(&settings, Duration::from_secs(2)).unwrap(),
        Readers::new(&settings, "audit-").unwrap(),
    );
    runtime().block_on(async {
        let seen: Seen = Box::new(|_: &str, _: Wire| {});
        let failed: Failed = Box::new(|why: String| panic!("the reader failed: {why}"));
        let reading = kafka
            .read(vec![TOPIC.to_owned()], seen, failed, within(10_000))
            .await
            .unwrap();
        let pid = std::process::id().to_string();
        let rest = reading.group().strip_prefix("audit-").expect("its prefix");
        assert!(rest.starts_with(&format!("{pid}-")), "{}", reading.group());
    });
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
        let kafka = kafka_of(&servers, &[], 2_000);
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
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 1_000);
    runtime().block_on(async {
        assert_eq!(kafka.send(TOPIC, wire(1)).await, Ok(()));
    });
}

/// A topic absent from the broker is tried until the deadline, a pause apart,
/// and refused as absent — never made; one made meanwhile is ready.
#[test]
fn an_absent_topic_is_waited_for_and_refused_at_the_deadline() {
    let cluster = cluster();
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 2_000);
    let rt = runtime();
    let absent = rt
        .block_on(kafka.ready(vec![TOPIC.to_owned(), "absent".to_owned()], within(1_000)))
        .unwrap_err();
    assert_eq!(
        (absent.part.clone(), absent.kind),
        (
            Part::Topic {
                name: "absent".to_owned(),
                partition: None
            },
            Unreadiness::Absent
        ),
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
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 2_000);
    let rt = runtime();
    let never = rt
        .block_on(kafka.ready(vec![TOPIC.to_owned()], within(500)))
        .unwrap_err();
    assert_eq!(
        (never.part.clone(), never.kind),
        (
            Part::Topic {
                name: TOPIC.to_owned(),
                partition: Some(2)
            },
            Unreadiness::Leaderless
        ),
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
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 2_000);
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
    assert_eq!(never.kind, Unreadiness::Leaderless, "{never:?}");
    assert!(
        matches!(&never.part, Part::Topic { name, partition: Some(_) } if name == TOPIC),
        "{never:?}"
    );
    cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
}

/// A publish the broker refuses once, retriably, is retried by its client
/// and acknowledged: the producers a plan stands for retry.
#[test]
fn a_publish_refused_once_is_retried_by_its_client() {
    let cluster = cluster();
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 5_000);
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

/// A plan of the bus: the fixture's channels, `c` observed, the second
/// published to (ADR-0055 decision 3).
fn bus_plan() -> Plan {
    let mut h = fixture::header();
    h.operations.clear();
    h.calls.clear();
    let peaks = Peaks {
        published: vec![1],
        observed: vec![0],
        ..Peaks::default()
    };
    Plan::assumed(Arc::new(h), peaks)
}

/// Every broker down: the producer's gate refused as unreachable within the
/// opening's bound, measured on the real clock — the topic named by its
/// channel's place, the published one's; and its future never blocks its
/// runtime — dropped at 100 ms, it is gone by then.
#[test]
fn a_gate_keeps_within_its_bound_and_never_blocks() {
    let cluster = cluster();
    cluster.broker_down(-1).unwrap();
    let plan = bus_plan();
    let header = plan.header().clone();
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 2_000);
    let carrier: BusCarrier<RealClock, _, _> =
        BusCarrier::new(&plan, Stand, kafka, Config::new(RunSecret::new([7; 32]))).unwrap();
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
        assert_eq!(refused.gate, "bus.producing.c1.unreachable", "{refused:?}");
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

/// A reader of `kafka` on the topic, its group proven or not by `within`.
fn reader(
    kafka: &Kafka,
    ms: u64,
) -> (
    Result<<Kafka as Broker>::Reading, Unready>,
    mpsc::Receiver<Wire>,
    mpsc::Receiver<String>,
) {
    let (tx, seen_rx) = mpsc::channel();
    let (ftx, failed_rx) = mpsc::channel();
    let seen: Seen = Box::new(move |_: &str, w: Wire| {
        let _ = tx.send(w);
    });
    let failed: Failed = Box::new(move |why: String| {
        let _ = ftx.send(why);
    });
    let reading = runtime().block_on(kafka.read(vec![TOPIC.to_owned()], seen, failed, within(ms)));
    (reading, seen_rx, failed_rx)
}

/// The reader's group proven before T0 (ADR-0055 decision 5): its
/// coordinator denied, refused as the group's denial, not tried to the
/// deadline; its coordinator unavailable a while, proven once it answers;
/// a denial queued before the group answered, discarded — the reader reads
/// and does not fail.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test's wait for the mock broker's delivery, no run's clock"
)]
fn the_reader_s_group_is_proven_before_t0() {
    let cluster = cluster();
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 2_000);
    cluster.request_errors(
        RDKafkaApiKey::FindCoordinator,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED; 200],
    );
    let (refused, _, _) = reader(&kafka, 8_000);
    let refused = refused.err().expect("a denied group refused");
    assert_eq!(refused.part, Part::Group, "{refused:?}");
    assert_eq!(refused.kind, Unreadiness::Denied, "{refused:?}");
    cluster.clear_request_errors(RDKafkaApiKey::FindCoordinator);
    cluster.request_errors(
        RDKafkaApiKey::FindCoordinator,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_NOT_AVAILABLE; 4],
    );
    let (reading, seen, failed) = reader(&kafka, 10_000);
    let reading = reading.expect("proven once its coordinator answers");
    runtime().block_on(async { kafka.send(TOPIC, wire(1)).await.unwrap() });
    assert_eq!(seen.recv_timeout(Duration::from_secs(20)).unwrap(), wire(1));
    assert!(failed.try_recv().is_err());
    drop(reading);
    // Denied once, then answered: the queued denial is the proof's to
    // discard.
    cluster.request_errors(
        RDKafkaApiKey::FindCoordinator,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    let (reading, seen, failed) = reader(&kafka, 10_000);
    match &reading {
        // Refused at once is also the denial's: a proof never takes a
        // denied group for proven.
        Err(u) => assert_eq!((&u.part, u.kind), (&Part::Group, Unreadiness::Denied)),
        Ok(_) => {
            runtime().block_on(async { kafka.send(TOPIC, wire(2)).await.unwrap() });
            assert_eq!(seen.recv_timeout(Duration::from_secs(20)).unwrap(), wire(2));
            pause(500);
            assert!(failed.try_recv().is_err(), "a proven group's reader failed");
        }
    }
}

/// After T0 a reader whose fetches its topic's authorization denies fails:
/// only the broker's connection passes (`transient`).
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test's wait for the reader's failure, no run's clock"
)]
fn a_reader_denied_its_topic_after_t0_fails() {
    let cluster = cluster();
    let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 2_000);
    let (reading, _, failed) = reader(&kafka, 10_000);
    let _reading = reading.unwrap();
    cluster.request_errors(
        RDKafkaApiKey::Fetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50],
    );
    let why = failed
        .recv_timeout(Duration::from_secs(20))
        .expect("the reader failed");
    assert!(why.contains("uthoriz"), "{why}");
}

/// A publish the broker's authorization refuses — the topic's or the
/// cluster's —, denied, the stand's; one with no room in the producer's own
/// queue, full, the harness's (ADR-0055 decision 10). Each on a client of its
/// own: librdkafka marks a topic it was refused on.
#[test]
fn a_publish_denied_or_without_room_is_the_harness_s() {
    for err in [
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED,
    ] {
        let cluster = cluster();
        let kafka = kafka_of(&cluster.bootstrap_servers(), &[], 5_000);
        runtime().block_on(async {
            kafka
                .ready(vec![TOPIC.to_owned()], within(10_000))
                .await
                .unwrap();
            cluster.request_errors(RDKafkaApiKey::Produce, &[err; 10]);
            let refused = kafka.send(TOPIC, wire(1)).await;
            assert!(
                matches!(refused, Err(Refusal::Denied(_))),
                "{err:?}: {refused:?}"
            );
        });
    }
    let cluster = cluster();
    let kafka = kafka_of(
        &cluster.bootstrap_servers(),
        &[("queue.buffering.max.messages", "1")],
        5_000,
    );
    cluster.broker_down(1).unwrap();
    runtime().block_on(async {
        let first = kafka.send(TOPIC, wire(1));
        let second = kafka.send(TOPIC, wire(2)).await;
        assert!(matches!(second, Err(Refusal::Full(_))), "{second:?}");
        drop(first);
    });
}

/// Each role of its own settings (ADR-0055 decision 4): a reader told to
/// authenticate, which the mock cluster cannot, unreachable while the
/// producer of the plain settings readies; and the other way round.
#[test]
fn each_role_is_made_of_its_own_settings() {
    let cluster = cluster();
    let servers = cluster.bootstrap_servers();
    let plain = Settings::new(&servers);
    let sasl = Settings::new(&servers)
        .with("security.protocol", "SASL_PLAINTEXT")
        .with("sasl.mechanisms", "PLAIN")
        .with("sasl.username", "u")
        .with("sasl.password", "p");
    let delivery = Duration::from_secs(2);
    let kafka = Kafka::new(
        Producing::new(&plain, delivery).unwrap(),
        Readers::new(&sasl, "load-run-").unwrap(),
    );
    runtime().block_on(async {
        kafka
            .ready(vec![TOPIC.to_owned()], within(10_000))
            .await
            .expect("the plain producer readies");
    });
    let (reading, _, _) = reader(&kafka, 2_000);
    assert!(reading.is_err(), "the authenticating reader positioned");
    let kafka = Kafka::new(
        Producing::new(&sasl, delivery).unwrap(),
        Readers::new(&plain, "load-run-").unwrap(),
    );
    let (reading, _, _) = reader(&kafka, 10_000);
    reading.expect("the plain reader positions");
    let ready = runtime().block_on(kafka.ready(vec![TOPIC.to_owned()], within(2_000)));
    assert!(ready.is_err(), "the authenticating producer readied");
}
