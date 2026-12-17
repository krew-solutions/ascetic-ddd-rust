//! K3f (ADR-0054 decision 25, K3-6): the bus carrier against a real broker
//! at `ASCETIC_DDD_TEST_KAFKA_BROKERS`, on the real clock — a twin of
//! `tests/realclock.rs`'s generated log. A log the engine generated of
//! publishes and the observations of their facts, validated, run through the
//! library's `Kafka` against an echo that republishes each message as its
//! fact after a delay: every step expected, the time to the fact at least the
//! echo's delay, the run valid. The echo off, every observation unknown at its
//! deadline. No group of this process commits an offset.
//!
//! ```text
//! ASCETIC_DDD_TEST_KAFKA_BROKERS=localhost:9092 \
//!     cargo test -p ascetic-ddd-load-run --all-features --test realbroker -- --ignored
//! ```
//!
//! A broker behind SASL takes `ASCETIC_DDD_TEST_KAFKA_SASL_MECHANISM`,
//! `ASCETIC_DDD_TEST_KAFKA_SASL_USERNAME` and
//! `ASCETIC_DDD_TEST_KAFKA_SASL_PASSWORD` as well. Each test makes topics of
//! its own, `load-run-k3f-…`, and deletes them when it passes.

#![cfg(feature = "kafka")]

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ascetic_ddd_command_log::engine::{self, EngineError, Unit};
use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::log::Reader as LogReader;
use ascetic_ddd_command_log::record::{Action as Planned, Field, Header, On, Record};
use ascetic_ddd_command_log::render::RunSecret;
use ascetic_ddd_command_log::validate::{NoHost, validate};
use ascetic_ddd_load_run::bus::{
    Broker, BusCarrier, BusStand, Config, Fact, Failed, Message, Seen, Wire,
};
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::{Clock, Deadline, RealClock};
use ascetic_ddd_load_run::kafka::{Kafka, Producing, Readers, Reading, Settings};
use ascetic_ddd_load_run::live::Live;
use ascetic_ddd_load_run::run::{Ran, Ready, RunEnd, admitted, run};
use ascetic_ddd_load_run::sink::{Journal, Lines};
use ascetic_ddd_load_run::source::{Plan, Records};
use ascetic_ddd_load_run::stand::Opening;
use ascetic_ddd_scheduler::journal::{self, Action, Line};
use ascetic_ddd_scheduler::report::{Report, Row, report};
use fixture::*;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};

const NAMESPACE: Namespace = Namespace(1);

/// Units of the generated log: a device's fact published and its observation.
const GROUPS: u64 = 50;

/// Between two units' publishes, µs.
const SPACING: u64 = 4_000;

/// The echo's delay, µs.
const DELAY: u64 = 5_000;

/// An observation's timeout, µs: a fact's round trip many times over.
const OBSERVED: u64 = 2_000_000;

const PARTITIONS: i32 = 3;

/// The test broker's settings: its address, and SASL when the environment
/// gives it.
fn settings() -> (String, Vec<(String, String)>) {
    let brokers = std::env::var("ASCETIC_DDD_TEST_KAFKA_BROKERS")
        .unwrap_or_else(|_| "localhost:9092".to_owned());
    let sasl = |name: &str| std::env::var(format!("ASCETIC_DDD_TEST_KAFKA_SASL_{name}")).ok();
    let extra = match (sasl("MECHANISM"), sasl("USERNAME"), sasl("PASSWORD")) {
        (Some(mechanism), Some(username), Some(password)) => vec![
            ("security.protocol".to_owned(), "SASL_PLAINTEXT".to_owned()),
            ("sasl.mechanism".to_owned(), mechanism),
            ("sasl.username".to_owned(), username),
            ("sasl.password".to_owned(), password),
        ],
        _ => vec![],
    };
    (brokers, extra)
}

fn client() -> ClientConfig {
    let (brokers, extra) = settings();
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", brokers);
    for (k, v) in extra {
        c.set(k, v);
    }
    c
}

/// The readers' groups' prefix, this process's: its committed groups found
/// by it.
fn prefix() -> String {
    format!("load-run-k3f-{}-", std::process::id())
}

/// The broker of the test's settings, a message given up at the published
/// channel's bound (ADR-0055 decision 6).
fn kafka() -> Kafka {
    let (brokers, extra) = settings();
    let settings = extra
        .into_iter()
        .fold(Settings::new(brokers), |s, (k, v)| s.with(k, v));
    let bound = bus_header()
        .channels
        .iter()
        .find(|c| c.name.as_str() == "device.lifecycle")
        .and_then(|c| c.publish)
        .unwrap();
    Kafka::new(
        Producing::new(&settings, Duration::from_micros(bound)).unwrap(),
        Readers::new(&settings, prefix()).unwrap(),
    )
}

/// A test's topics: its publishes' and its facts'.
struct Topics {
    published: String,
    facts: String,
}

impl Topics {
    /// Topics of their own, made on the broker.
    fn make(name: &str) -> Topics {
        static MADE: AtomicU64 = AtomicU64::new(0);
        // A wall instant: unique across runs on one broker.
        let wall = RealClock::start(u64::MAX).unwrap().wall();
        let n = MADE.fetch_add(1, Ordering::Relaxed);
        let prefix = format!("load-run-k3f-{name}-{}-{wall}-{n}", std::process::id());
        let topics = Topics {
            published: format!("{prefix}.published"),
            facts: format!("{prefix}.facts"),
        };
        let new: Vec<NewTopic<'_>> = [&topics.published, &topics.facts]
            .into_iter()
            .map(|t| NewTopic::new(t, PARTITIONS, TopicReplication::Fixed(1)))
            .collect();
        let made = block_on(admin().create_topics(new.iter(), &options())).unwrap();
        for m in made {
            m.unwrap();
        }
        topics
    }

    /// Both deleted.
    fn delete(self) {
        let names = [self.published.as_str(), self.facts.as_str()];
        for d in block_on(admin().delete_topics(&names, &options())).unwrap() {
            d.unwrap();
        }
    }
}

fn admin() -> AdminClient<DefaultClientContext> {
    client().create().unwrap()
}

fn options() -> AdminOptions {
    AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)))
}

fn block_on<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

fn header_of(wire: &Wire, name: &str) -> Option<Vec<u8>> {
    wire.headers
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.clone())
}

/// The stand: the fixture's channel `device.lifecycle` the test's published
/// topic, `c` its facts' and the one observed; a message framed as its
/// fields were filled; a fact its event's header and its correlation.
struct Stand {
    published: String,
    facts: String,
}

impl BusStand for Stand {
    fn topic(&self, channel: &str) -> Result<String, String> {
        match channel {
            "device.lifecycle" => Ok(self.published.clone()),
            "c" => Ok(self.facts.clone()),
            other => Err(format!("no topic for {other}")),
        }
    }

    fn frame(
        &self,
        _: &Record,
        message: Message,
    ) -> impl Future<Output = Result<Wire, String>> + Send {
        std::future::ready(Ok(Wire {
            key: message.key.into_bytes(),
            headers: message
                .headers
                .into_iter()
                .map(|(n, v)| (n, v.into_bytes()))
                .collect(),
            payload: message.payload,
        }))
    }

    fn facts(&self, _: &str, wire: &Wire, out: &mut Vec<Fact>) -> Result<(), String> {
        if let (Some(event), Some(key)) = (header_of(wire, "event"), header_of(wire, "correlation"))
        {
            out.push(Fact {
                event: String::from_utf8(event).map_err(|e| e.to_string())?,
                key,
            });
        }
        Ok(())
    }
}

/// The system the run stands for: each message read on the published topic
/// republished on the facts' topic `delay` µs after it was read, as its fact
/// — its key, its correlation, the event `e`. Dropped, it stops.
struct Echo {
    _reading: Reading,
    _runtime: tokio::runtime::Runtime,
}

impl Echo {
    fn start(topics: &Topics, delay: u64) -> Echo {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let kafka = Arc::new(kafka());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Wire>();
        let seen: Seen = Box::new(move |_: &str, wire: Wire| {
            let _ = tx.send(wire);
        });
        let failed: Failed = Box::new(|why: String| panic!("the echo's reader failed: {why}"));
        let reading = runtime
            .block_on(kafka.read(
                vec![topics.published.clone()],
                seen,
                failed,
                Deadline::after(Duration::from_secs(10)),
            ))
            .unwrap();
        let to = topics.facts.clone();
        runtime.spawn(async move {
            while let Some(wire) = rx.recv().await {
                let correlation = header_of(&wire, "correlation").expect("a correlation");
                let fact = Wire {
                    key: wire.key,
                    headers: vec![
                        ("event".to_owned(), b"e".to_vec()),
                        ("correlation".to_owned(), correlation),
                    ],
                    payload: vec![],
                };
                let (kafka, to) = (kafka.clone(), to.clone());
                tokio::spawn(async move {
                    if delay > 0 {
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "the system the run stands for answers late, on purpose"
                        )]
                        tokio::time::sleep(Duration::from_micros(delay)).await;
                    }
                    kafka.send(&to, fact).await.expect("the echo's publish");
                });
            }
        });
        Echo {
            _reading: reading,
            _runtime: runtime,
        }
    }
}

/// The fixture's header, a log of the bus alone: a generous J — a debug
/// build on a loaded box, the run's validity is not what K3f is about.
fn bus_header() -> Header {
    let mut h = header();
    h.operations.clear();
    h.calls.clear();
    h.profile.jitter = 200_000;
    h
}

/// One unit: device `g`'s fact published, keyed by the device, its
/// correlation in a header; and its observation, armed once it is sent.
struct Published(u64);

impl Unit for Published {
    fn emit(
        &self,
        out: &mut dyn FnMut(Record) -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let g = self.0;
        let at = 100_000 + g * SPACING;
        let mut publish = message(step(id("device", g, "fact", 0), at), "lifecycle", 1);
        let correlation = correlation(&publish.step);
        if let Planned::Bus(bus) = &mut publish.action {
            bus.key = ascetic_ddd_command_log::record::Value::Literal(format!("device-{g}"));
            bus.headers = vec![Field {
                name: "correlation".into(),
                value: correlation,
            }];
        }
        let watch = observe(
            after(
                step(id("device", g, "observed", 0), at + 1),
                &publish.step,
                On::Sent,
            ),
            OBSERVED,
        );
        out(publish)?;
        out(watch)
    }
}

/// The generated log, validated with no violation, and its plan: its
/// validator's peaks, the channels it publishes to and observes among them.
fn generated() -> (Vec<Record>, Plan) {
    let dir = tempfile::tempdir().unwrap();
    let units: Vec<Published> = (1..=GROUPS).map(Published).collect();
    let units: Vec<&dyn Unit> = units.iter().map(|u| u as &dyn Unit).collect();
    let config = engine::Config {
        threads: 2,
        budget: 1 << 20,
        cell: 1_000_000,
        cells: 4,
        spill: dir.path().to_owned(),
        fan_in: 0,
        memory_spill: true,
        progress: None,
        pipe_blocks: 64,
    };
    let (bytes, _) = engine::generate(bus_header(), &units, &config, Vec::new()).unwrap();
    let checked = validate(
        LogReader::new(std::io::Cursor::new(&bytes)).unwrap(),
        &NoHost,
        &limits_in(dir.path()),
    )
    .unwrap();
    assert!(checked.violations.is_empty(), "{:?}", checked.violations);
    let records: Vec<Record> = LogReader::new(std::io::Cursor::new(bytes))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(records.len() as u64, 2 * GROUPS);
    (
        records,
        Plan::assumed(Arc::new(bus_header()), checked.peaks),
    )
}

/// `records` run through the library's `Kafka` from one `Live` source, the
/// carrier's gates passed first — the producer made ready, the reader
/// positioned.
fn ran(records: &[Record], plan: &Plan, topics: &Topics) -> Ran<Vec<Line>> {
    let live = Live::start(1, 1_024).unwrap();
    let header = plan.header().clone();
    let stand = Stand {
        published: topics.published.clone(),
        facts: topics.facts.clone(),
    };
    let carrier = Arc::new(
        BusCarrier::<RealClock, _, _>::new(
            plan,
            stand,
            kafka(),
            Config::new(RunSecret::new([7; 32])),
        )
        .unwrap(),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let opening = Opening {
            header: &header,
            namespace: NAMESPACE,
            bound: 10_000_000,
        };
        let mut passed = Vec::new();
        for i in 0..64 {
            match Carrier::<RealClock>::gate(&*carrier, i, opening).await {
                Some(Ok(gate)) => passed.push(gate),
                Some(Err(refused)) => panic!("{}: {}", refused.gate, refused.why),
                None => break,
            }
        }
        assert_eq!(passed, ["bus.producing", "bus.positioned"]);
        let admitted = admitted(
            plan.clone(),
            header.read_ahead,
            carrier.clone(),
            live.runtimes(),
            Journal::new(64, 0),
        )
        .unwrap();
        run(
            Ready::assumed(
                admitted,
                Arc::new(RealClock::start(2_000).unwrap()),
                Lines::new(),
                NAMESPACE,
            ),
            Records::new(records.iter().cloned()),
        )
        .await
        .unwrap()
    })
}

fn report_of(ran: &Ran<Vec<Line>>) -> Report {
    let h = bus_header();
    let jh = journal::Header {
        journal: journal::JOURNAL_VERSION,
        machine: ascetic_ddd_scheduler::machine::MACHINE_REVISION,
        source: "load-run realbroker".to_owned(),
        log: "0".repeat(64),
        validator: ascetic_ddd_command_log::live::validator(),
        catch_up: 0,
        read_ahead: h.read_ahead,
        jitter: h.profile.jitter,
        resend: h.profile.resend,
        namespace: 1,
        t0: Some(0),
        gates: Vec::new(),
        judging: None,
        admission: None,
    };
    report(&jh, h.window, ran.journal.iter().cloned().map(Ok))
}

/// An operation's row by its action.
fn row(r: &Report, action: Action) -> Row {
    r.operations
        .iter()
        .find(|o| o.action == action)
        .unwrap_or_else(|| panic!("no {action:?} row: {r}"))
        .row
        .clone()
}

/// No group of this process committed an offset on `topics`: every group the
/// broker lists of this process's readers, its committed offsets none.
fn nothing_committed(topics: &Topics) {
    let probe: BaseConsumer = client().create().unwrap();
    let ours = prefix();
    let groups = probe
        .fetch_group_list(None, Duration::from_secs(10))
        .unwrap();
    let mut partitions = TopicPartitionList::new();
    for topic in [&topics.published, &topics.facts] {
        for p in 0..PARTITIONS {
            partitions.add_partition(topic, p);
        }
    }
    for g in groups
        .groups()
        .iter()
        .filter(|g| g.name().starts_with(&ours))
    {
        let consumer: BaseConsumer = client().set("group.id", g.name()).create().unwrap();
        let committed = consumer
            .committed_offsets(partitions.clone(), Duration::from_secs(10))
            .unwrap();
        for e in committed.elements() {
            assert_eq!(e.offset(), Offset::Invalid, "{}: {e:?}", g.name());
        }
    }
}

/// Each publish's fact, echoed after a delay, ends its observation: every
/// step expected, one attempt each, the time to the fact at least the delay;
/// the run valid. With no delay, the broker's round trip, printed.
#[test]
#[ignore = "requires Kafka at ASCETIC_DDD_TEST_KAFKA_BROKERS"]
fn an_echoed_fact_ends_its_observation() {
    let (records, plan) = generated();
    let topics = Topics::make("echoed");
    for delay in [0, DELAY] {
        let echo = Echo::start(&topics, delay);
        let ran = ran(&records, &plan, &topics);
        drop(echo);
        assert!(matches!(ran.end, RunEnd::Ended), "{:?}", ran.journal.last());
        let r = report_of(&ran);
        eprintln!("the echo {delay} µs late:\n{r}");
        assert_eq!(
            (r.all.read, r.all.expected),
            (2 * GROUPS, 2 * GROUPS),
            "{r}"
        );
        let published = row(&r, Action::Bus);
        assert_eq!(
            (published.expected, published.attempts),
            (GROUPS, GROUPS),
            "{r}"
        );
        let observed = row(&r, Action::Observe);
        assert_eq!((observed.expected, observed.unknown), (GROUPS, 0), "{r}");
        if delay > 0 {
            assert!(observed.latency.p50 >= Some(delay), "{r}");
        }
        assert!(r.validity.valid, "{r}");
    }
    nothing_committed(&topics);
    topics.delete();
}

/// No echo: every publish acknowledged and expected, every observation
/// unknown at its deadline — a publish's acknowledgement is not its fact.
#[test]
#[ignore = "requires Kafka at ASCETIC_DDD_TEST_KAFKA_BROKERS"]
fn with_no_echo_every_observation_is_unknown() {
    let (records, plan) = generated();
    let topics = Topics::make("silent");
    let ran = ran(&records, &plan, &topics);
    assert!(matches!(ran.end, RunEnd::Ended), "{:?}", ran.journal.last());
    let r = report_of(&ran);
    eprintln!("no echo:\n{r}");
    let published = row(&r, Action::Bus);
    assert_eq!(
        (published.expected, published.attempts),
        (GROUPS, GROUPS),
        "{r}"
    );
    let observed = row(&r, Action::Observe);
    assert_eq!((observed.expected, observed.unknown), (0, GROUPS), "{r}");
    nothing_committed(&topics);
    topics.delete();
}
