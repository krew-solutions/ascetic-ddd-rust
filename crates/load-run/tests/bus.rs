//! K3c-1 (ADR-0054 decision 25): the bus carrier under the virtual clock and a
//! broker of the test's own — a publish one attempt, sent at its enqueue and
//! ended at its acknowledgement; an observation armed under its cause's
//! correlation and ended by its fact; a fact read before its arm held for the
//! hold and no longer; a decoder's error, an overflow, a reader that cannot be
//! positioned, each the harness's.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::record::{Channel, Header, Of, On, Record, Rendering, StepId};
use ascetic_ddd_command_log::render::{Filled, RunSecret, render};
use ascetic_ddd_command_log::validate::{NoHost, Peaks};
use ascetic_ddd_load_run::bus::{
    Broker, BusCarrier, BusStand, Config, Fact, Failed, Message, Part, Refusal, Seen, Unreadiness,
    Unready, Wire,
};
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::{Clock, Deadline, VirtualClock};
use ascetic_ddd_load_run::run::{Ran, Ready, RunEnd, Runtimes, admitted, run};
use ascetic_ddd_load_run::sink::{Journal, Lines};
use ascetic_ddd_load_run::source::{Plan, Records};
use ascetic_ddd_load_run::stand::{Opening, Refused};
use ascetic_ddd_scheduler::journal::{self, Action, FaultClass, Line};
use ascetic_ddd_scheduler::report::{Report, report};
use fixture::*;

const NAMESPACE: Namespace = Namespace(1);

/// The correlation a step's messages carry, and its observations' key.
fn correlation_of(step: &StepId) -> Vec<u8> {
    match render(
        NAMESPACE,
        &RunSecret::new([7; 32]),
        &Of::Step(step.clone()),
        "correlation",
        Rendering::UuidText,
    ) {
        Filled::Text(s) => s.into_bytes(),
        other => panic!("{other:?}"),
    }
}

fn header_of(wire: &Wire, name: &str) -> Option<Vec<u8>> {
    wire.headers
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.clone())
}

/// The stand: a channel's topic its name prefixed; the observed channel `c`;
/// a message's correlation in a clear header; a fact its event's header and
/// its correlation — a message headed `fail` undecodable; `gates` gates of
/// its own, each asking counted.
#[derive(Default)]
struct Stand {
    gates: usize,
    asked: Arc<Mutex<BTreeMap<usize, u32>>>,
}

impl BusStand for Stand {
    fn topic(&self, channel: &str) -> Result<String, String> {
        Ok(format!("t.{channel}"))
    }

    fn frame(
        &self,
        record: &Record,
        message: Message,
    ) -> impl Future<Output = Result<Wire, String>> + Send {
        std::future::ready(Ok(Wire {
            key: message.key.into_bytes(),
            headers: vec![("correlation".to_owned(), correlation_of(&record.step))],
            payload: message.payload,
        }))
    }

    fn facts(&self, _: &str, wire: &Wire, out: &mut Vec<Fact>) -> Result<(), String> {
        if header_of(wire, "fail").is_some() {
            return Err("undecodable".to_owned());
        }
        if let (Some(event), Some(key)) = (header_of(wire, "event"), header_of(wire, "correlation"))
        {
            out.push(Fact {
                event: String::from_utf8(event).unwrap(),
                key,
            });
        }
        Ok(())
    }

    fn gate(
        &self,
        i: usize,
        _: Opening<'_>,
    ) -> impl Future<Output = Option<Result<String, Refused>>> + Send {
        *self.asked.lock().unwrap().entry(i).or_insert(0) += 1;
        std::future::ready((i < self.gates).then(|| Ok(format!("stand.g{i}"))))
    }
}

/// A fact of event `e` with `correlation`, as the system would publish it on
/// the observed channel.
fn fact(correlation: Vec<u8>) -> Wire {
    Wire {
        key: b"tenant".to_vec(),
        headers: vec![
            ("event".to_owned(), b"e".to_vec()),
            ("correlation".to_owned(), correlation),
        ],
        payload: vec![],
    }
}

type Readers = Arc<Mutex<Vec<(Vec<String>, Seen)>>>;

/// The test's broker: a publish acknowledged `ack` µs after its send, or as
/// `refused` says, or never; the system it stands for answering a publish
/// with its fact `echo` µs after it; facts published unbidden at instants of
/// the test's.
struct Scripted {
    clock: Arc<VirtualClock>,
    ack: Option<(u64, Result<(), Refusal>)>,
    echo: Option<u64>,
    unbidden: Vec<(u64, Wire)>,
    unpositioned: bool,
    /// The producer's answer before T0: ready, or not.
    unready: Option<Unready>,
    /// The topics it was made ready on, each time.
    readied: Arc<Mutex<Vec<Vec<String>>>>,
    /// When the reader fails after it was positioned, if it does.
    fails: Option<u64>,
    /// Whether it fails as soon as it is positioned, before T0.
    fails_at_once: bool,
    readers: Readers,
    /// Its producer's delivery timeout.
    delivery: Duration,
}

impl Scripted {
    fn new(clock: Arc<VirtualClock>) -> Scripted {
        Scripted {
            clock,
            ack: Some((300, Ok(()))),
            echo: Some(2_000),
            unbidden: vec![],
            unpositioned: false,
            unready: None,
            readied: Arc::new(Mutex::new(Vec::new())),
            fails: None,
            fails_at_once: false,
            readers: Arc::new(Mutex::new(Vec::new())),
            // The fixture's publish bound.
            delivery: Duration::from_micros(TIMEOUT),
        }
    }
}

/// `wire` delivered on `topic` at `at` to its readers.
fn deliver(clock: Arc<VirtualClock>, readers: Readers, at: u64, topic: &str, wire: Wire) {
    let topic = topic.to_owned();
    tokio::spawn(async move {
        clock.sleep_until(at).await;
        for (topics, seen) in readers.lock().unwrap().iter_mut() {
            if topics.contains(&topic) {
                seen(&topic, wire.clone());
            }
        }
    });
}

impl Broker for Scripted {
    type Reading = ();

    fn delivery(&self) -> Duration {
        self.delivery
    }

    fn send(
        &self,
        _: &str,
        wire: Wire,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static {
        let now = self.clock.now();
        if let (Some(after), Some(c)) = (self.echo, header_of(&wire, "correlation")) {
            let (clock, readers) = (self.clock.clone(), self.readers.clone());
            deliver(clock, readers, now + after, "t.c", fact(c));
        }
        let (clock, ack) = (self.clock.clone(), self.ack.clone());
        async move {
            match ack {
                Some((after, answer)) => {
                    clock.sleep_until(now + after).await;
                    answer
                }
                None => std::future::pending().await,
            }
        }
    }

    fn ready(
        &self,
        topics: Vec<String>,
        _: Deadline,
    ) -> impl Future<Output = Result<(), Unready>> + Send {
        self.readied.lock().unwrap().push(topics);
        std::future::ready(self.unready.clone().map_or(Ok(()), Err))
    }

    fn read(
        &self,
        topics: Vec<String>,
        seen: Seen,
        failed: Failed,
        _: Deadline,
    ) -> impl Future<Output = Result<(), Unready>> + Send {
        let failed = if self.fails_at_once {
            failed("the reader's broker went away before T0".to_owned());
            Box::new(|_: String| {}) as Failed
        } else {
            failed
        };
        if let Some(at) = self.fails {
            let clock = self.clock.clone();
            tokio::spawn(async move {
                clock.sleep_until(at).await;
                failed("the reader's broker went away".to_owned());
            });
        }
        let positioned = if self.unpositioned {
            Err(Unready {
                part: Part::Topic {
                    name: "t.c".to_owned(),
                    partition: Some(0),
                },
                kind: Unreadiness::Leaderless,
                why: "no leader".to_owned(),
            })
        } else {
            self.readers.lock().unwrap().push((topics, seen));
            for (at, wire) in &self.unbidden {
                deliver(
                    self.clock.clone(),
                    self.readers.clone(),
                    *at,
                    "t.c",
                    wire.clone(),
                );
            }
            Ok(())
        };
        std::future::ready(positioned)
    }
}

/// The fixture's header, a log of the bus alone.
fn bus_header() -> Header {
    let mut h = header();
    h.operations.clear();
    h.calls.clear();
    h
}

/// A device's fact published at 1,000 µs, and its observation armed at once.
fn plan() -> (Record, Record) {
    let cause = message(step(id("device", 1, "fact", 0), 1_000), "lifecycle", 1);
    let watch = observe(
        after(
            step(id("device", 1, "observed", 0), 1_001),
            &cause.step,
            On::Sent,
        ),
        50_000,
    );
    (cause, watch)
}

/// The plan of `records` under `header`, its peaks — the channels it
/// publishes to and observes among them — its validator's.
fn plan_of(header: Header, records: &[Record]) -> Plan {
    let peaks = run_with(header.clone(), records, &NoHost, 1_000).peaks;
    Plan::assumed(Arc::new(header), peaks)
}

/// The plan run over `broker`, the carrier's gates passed first — the
/// producer made ready, the reader positioned —: the run, or the gate's
/// refusal.
fn ran(
    records: Vec<Record>,
    config: Config,
    broker: impl FnOnce(Arc<VirtualClock>) -> Scripted,
) -> Result<Ran<Vec<Line>>, String> {
    ran_on(records, config, Stand::default(), broker).map(|(ran, _)| ran)
}

/// [`ran`] over `stand`: the run and the gates passed, or the refusal.
fn ran_on(
    records: Vec<Record>,
    config: Config,
    stand: Stand,
    broker: impl FnOnce(Arc<VirtualClock>) -> Scripted,
) -> Result<(Ran<Vec<Line>>, Vec<String>), String> {
    let plan = plan_of(bus_header(), &records);
    ran_plan(plan, records, config, stand, broker)
}

/// [`ran_on`] of `plan`, whatever its peaks say.
fn ran_plan(
    plan: Plan,
    records: Vec<Record>,
    config: Config,
    stand: Stand,
    broker: impl FnOnce(Arc<VirtualClock>) -> Scripted,
) -> Result<(Ran<Vec<Line>>, Vec<String>), String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let clock = Arc::new(VirtualClock::start(0));
        let header = plan.header().clone();
        let carrier =
            Arc::new(BusCarrier::new(&plan, stand, broker(clock.clone()), config).unwrap());
        let runtimes = Runtimes::assumed(vec![tokio::runtime::Handle::current()], 1_024);
        let admitted = admitted(
            plan,
            header.read_ahead,
            carrier.clone(),
            &runtimes,
            Journal::new(64, 0),
        )
        .map_err(|e| e.to_string())?;
        let opening = Opening {
            header: &header,
            namespace: NAMESPACE,
            bound: 1_000_000,
        };
        let mut passed = Vec::new();
        for i in 0..64 {
            match Carrier::<VirtualClock>::gate(&*carrier, i, opening).await {
                Some(Ok(gate)) => passed.push(gate),
                Some(Err(refused)) => return Err(refused.gate),
                None => break,
            }
        }
        let ran = clock
            .within(run(
                Ready::assumed(admitted, clock.clone(), Lines::new(), NAMESPACE),
                Records::new(records.into_iter()),
            ))
            .await
            .map_err(|e| e.to_string())?;
        Ok((ran, passed))
    })
}

fn config() -> Config {
    Config::new(RunSecret::new([7; 32]))
}

fn report_of(ran: &Ran<Vec<Line>>) -> Report {
    let h = bus_header();
    let jh = journal::Header {
        journal: journal::JOURNAL_VERSION,
        machine: ascetic_ddd_scheduler::machine::MACHINE_REVISION,
        source: "load-run bus".to_owned(),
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
fn row(r: &Report, action: Action) -> &ascetic_ddd_scheduler::report::Row {
    &r.operations
        .iter()
        .find(|o| o.action == action)
        .unwrap_or_else(|| panic!("no {action:?} row: {r}"))
        .row
}

/// The fault a stopped run's journal ends on.
fn fault_of(ran: &Ran<Vec<Line>>) -> FaultClass {
    assert!(
        matches!(ran.end, RunEnd::Stopped(_)),
        "{:?}",
        ran.journal.last()
    );
    match ran.journal.last() {
        Some(Line::Fault(f)) => f.class.clone(),
        other => panic!("{other:?}"),
    }
}

/// A publish acknowledged 300 µs after its send and its fact read 2,000 µs
/// after it: the publish expected, its service the acknowledgement's; the
/// observation expected, its time to the fact from its cause's planned start.
#[test]
fn a_fact_ends_its_observation_and_the_report_gives_its_time() {
    let (cause, watch) = plan();
    let ran = ran(vec![cause, watch], config(), Scripted::new).unwrap();
    assert!(matches!(ran.end, RunEnd::Ended), "{:?}", ran.journal.last());
    let r = report_of(&ran);
    let publish = row(&r, Action::Bus);
    assert_eq!((publish.expected, publish.attempts), (1, 1), "{r}");
    assert_eq!(publish.service.p50, Some(300), "{r}");
    let observed = row(&r, Action::Observe);
    assert_eq!((observed.expected, observed.unknown), (1, 0), "{r}");
    let latency = observed.latency.p50.unwrap();
    assert!((2_000..=2_016).contains(&latency), "{latency}: {r}");
    assert!(r.validity.valid, "{r}");
}

/// A publish is one attempt: refused, unexpected; its persistence unknown,
/// unknown; never acknowledged, censored at its deadline — none resent.
#[test]
fn a_publish_is_one_attempt_whatever_its_end() {
    let ends = |ack: Option<(u64, Result<(), Refusal>)>| {
        let (cause, _) = plan();
        let ran = ran(vec![cause], config(), move |clock| Scripted {
            ack,
            echo: None,
            ..Scripted::new(clock)
        })
        .unwrap();
        let r = report_of(&ran);
        let p = row(&r, Action::Bus).clone();
        (p.expected, p.unexpected, p.unknown, p.attempts)
    };
    assert_eq!(
        ends(Some((300, Err(Refusal::NotPersisted("refused".into()))))),
        (0, 1, 0, 1)
    );
    assert_eq!(
        ends(Some((300, Err(Refusal::Unknown("timed out".into()))))),
        (0, 0, 1, 1)
    );
    assert_eq!(ends(None), (0, 0, 1, 1));
    // Its deadline the publish bound from its planned start: an
    // acknowledgement a millisecond inside it, expected; one past it,
    // censored.
    assert_eq!(ends(Some((TIMEOUT - 1_000, Ok(())))), (1, 0, 0, 1));
    assert_eq!(ends(Some((TIMEOUT + 1_000, Ok(())))), (0, 0, 1, 1));
}

/// A reader failing before T0 stops the run at T0 — `bus.reader` —, before
/// any publish is sent.
#[test]
fn a_reader_failing_before_t0_stops_the_run_before_any_publish() {
    let (cause, watch) = plan();
    let ran = ran(vec![cause, watch], config(), |clock| Scripted {
        fails_at_once: true,
        ..Scripted::new(clock)
    })
    .unwrap();
    assert_eq!(cannot_of(&ran), code("bus.reader"));
    let r = report_of(&ran);
    assert!(
        r.operations
            .iter()
            .all(|o| o.action != Action::Bus || o.row.attempts == 0),
        "{r}"
    );
}

/// A fact read before its observation arms ends it at the arm within the
/// hold; past the hold it is let go, and the observation ends unknown.
#[test]
fn a_fact_read_before_the_arm_is_held_for_the_hold() {
    let (cause, watch) = plan();
    let early = fact(correlation_of(&cause.step));
    let outcome = |hold: u64| {
        let (cause, watch, early) = (cause.clone(), watch.clone(), early.clone());
        let ran = ran(
            vec![cause, watch],
            Config { hold, ..config() },
            move |clock| Scripted {
                echo: None,
                unbidden: vec![(500, early)],
                ..Scripted::new(clock)
            },
        )
        .unwrap();
        let r = report_of(&ran);
        let o = row(&r, Action::Observe).clone();
        (o.expected, o.unknown, o.latency.p50)
    };
    // Armed at 1,001 µs, the fact read at 500: within 10,000 µs of hold, it
    // ends the observation at its arm, 1 µs from its cause's planned start.
    assert_eq!(outcome(10_000), (1, 0, Some(1)));
    // Within 100 µs, let go before the arm: the observation's deadline ends it.
    let (expected, unknown, _) = outcome(100);
    assert_eq!((expected, unknown), (0, 1));
}

/// A message the stand cannot decode stops the run: the carrier's own fault,
/// at line 0.
#[test]
fn an_undecodable_fact_is_the_harness_s() {
    let (cause, watch) = plan();
    let mut bad = fact(correlation_of(&cause.step));
    bad.headers.push(("fail".to_owned(), vec![]));
    let ran = ran(vec![cause, watch], config(), move |clock| Scripted {
        echo: None,
        unbidden: vec![(500, bad)],
        ..Scripted::new(clock)
    })
    .unwrap();
    match fault_of(&ran) {
        FaultClass::Carrier { line, cannot, .. } => {
            assert_eq!(line, 0);
            assert_eq!(
                format!("{cannot:?}"),
                format!(
                    "{:?}",
                    journal::Code::from(&ascetic_ddd_scheduler::machine::Code::of("bus.facts"))
                )
            );
        }
        other => panic!("{other:?}"),
    }
}

/// More keys held at once than the table's bound stop the run: never a fact
/// dropped in silence.
#[test]
fn facts_past_the_table_s_bound_are_the_harness_s() {
    let (cause, watch) = plan();
    let ran = ran(
        vec![cause, watch],
        Config {
            held: 1,
            ..config()
        },
        move |clock| Scripted {
            echo: None,
            unbidden: vec![(400, fact(b"one".to_vec())), (500, fact(b"two".to_vec()))],
            ..Scripted::new(clock)
        },
    )
    .unwrap();
    assert!(
        matches!(fault_of(&ran), FaultClass::Carrier { line: 0, .. }),
        "{:?}",
        ran.journal.last()
    );
}

/// A reader failing once positioned stops the run: the carrier's own fault.
#[test]
fn a_reader_failing_is_the_harness_s() {
    let (cause, watch) = plan();
    let ran = ran(vec![cause, watch], config(), |clock| Scripted {
        fails: Some(1_500),
        ..Scripted::new(clock)
    })
    .unwrap();
    assert!(
        matches!(fault_of(&ran), FaultClass::Carrier { line: 0, .. }),
        "{:?}",
        ran.journal.last()
    );
}

/// A reader its broker cannot position refuses the run before T0, at its
/// gate.
#[test]
fn an_unpositioned_reader_refuses_the_run_before_t0() {
    let (cause, watch) = plan();
    let refused = ran(vec![cause, watch], config(), |clock| Scripted {
        unpositioned: true,
        ..Scripted::new(clock)
    });
    assert_eq!(
        refused.err().as_deref(),
        Some("bus.positioned.c0.p0.leaderless")
    );
}

/// The stand's gates first, each asked once and none after its first none;
/// then the carrier's own, the producer made ready on the published channel's
/// topic alone, the reader positioned on the observed one's alone, last
/// (ADR-0055 decision 7).
#[test]
fn the_stand_s_gates_come_first_each_asked_once() {
    let (cause, watch) = plan();
    let asked = Arc::new(Mutex::new(BTreeMap::new()));
    let readied = Arc::new(Mutex::new(Vec::new()));
    let stand = Stand {
        gates: 2,
        asked: asked.clone(),
    };
    let r = readied.clone();
    let (ran, passed) = ran_on(vec![cause, watch], config(), stand, move |clock| Scripted {
        readied: r,
        ..Scripted::new(clock)
    })
    .unwrap();
    assert!(matches!(ran.end, RunEnd::Ended), "{:?}", ran.journal.last());
    assert_eq!(
        passed,
        ["stand.g0", "stand.g1", "bus.producing", "bus.positioned"]
    );
    assert_eq!(
        *asked.lock().unwrap(),
        BTreeMap::from([(0, 1), (1, 1), (2, 1)])
    );
    assert_eq!(
        *readied.lock().unwrap(),
        [vec!["t.device.lifecycle".to_owned()]]
    );
}

/// A plan that observes nothing has no reader: its gate passes and nothing
/// is positioned.
#[test]
fn a_plan_observing_nothing_has_no_reader() {
    let (cause, _) = plan();
    let readers: Readers = Arc::new(Mutex::new(Vec::new()));
    let r = readers.clone();
    let (ran, passed) = ran_on(vec![cause], config(), Stand::default(), move |clock| {
        Scripted {
            echo: None,
            readers: r,
            ..Scripted::new(clock)
        }
    })
    .unwrap();
    assert!(matches!(ran.end, RunEnd::Ended), "{:?}", ran.journal.last());
    assert_eq!(passed, ["bus.producing", "bus.positioned"]);
    assert!(readers.lock().unwrap().is_empty());
}

/// The code a stopped run's carrier fault names, as journaled.
fn cannot_of(ran: &Ran<Vec<Line>>) -> String {
    match fault_of(ran) {
        FaultClass::Carrier { cannot, .. } => format!("{cannot:?}"),
        other => panic!("{other:?}"),
    }
}

fn code(name: &str) -> String {
    format!(
        "{:?}",
        journal::Code::from(&ascetic_ddd_scheduler::machine::Code::of(name))
    )
}

/// A publish or an observation on a channel outside the plan's sets — which
/// its validator derived, so only a plan not its own has one — is the
/// harness's: `bus.channel`, never a message sent or a reader awaited.
#[test]
fn a_step_outside_the_plan_s_channels_is_the_harness_s() {
    let (cause, watch) = plan();
    let records = vec![cause.clone(), watch];
    let unpublished = Plan::assumed(
        Arc::new(bus_header()),
        Peaks {
            observed: vec![0],
            ..Peaks::default()
        },
    );
    let ran = ran_plan(
        unpublished,
        records.clone(),
        config(),
        Stand::default(),
        Scripted::new,
    )
    .unwrap()
    .0;
    assert_eq!(cannot_of(&ran), code("bus.channel"));
    let unobserved = Plan::assumed(
        Arc::new(bus_header()),
        Peaks {
            published: vec![1],
            ..Peaks::default()
        },
    );
    let ran = ran_plan(
        unobserved,
        records,
        config(),
        Stand::default(),
        Scripted::new,
    )
    .unwrap()
    .0;
    assert_eq!(cannot_of(&ran), code("bus.channel"));
}

/// A publish its broker's authorization denies, or its producer's own queue
/// has no room for, is the harness's — never the system's unexpected
/// (ADR-0055 decision 10): `bus.denied`, `bus.queue`.
#[test]
fn a_denied_or_full_publish_is_the_harness_s() {
    for (refusal, name) in [
        (Refusal::Denied("denied".into()), "bus.denied"),
        (Refusal::Full("full".into()), "bus.queue"),
    ] {
        let (cause, _) = plan();
        let ran = ran(vec![cause], config(), move |clock| Scripted {
            ack: Some((300, Err(refusal))),
            echo: None,
            ..Scripted::new(clock)
        })
        .unwrap();
        assert_eq!(cannot_of(&ran), code(name));
    }
}

/// The producer's delivery timeout is every published channel's bound, in
/// whole milliseconds rounded up (ADR-0055 decision 6): equal, carried; a
/// millisecond either side, refused; two published channels of two bounds,
/// refused — one producer has one timeout.
#[test]
fn the_delivery_timeout_is_the_published_channels_bound() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let clock = Arc::new(VirtualClock::start(0));
        let carries = |bounds: &[(&str, u64)], published: Vec<u32>, delivery: u64| {
            let mut h = bus_header();
            h.channels.truncate(1);
            for (name, bound) in bounds {
                h.channels.push(Channel {
                    name: (*name).into(),
                    publish: Some(*bound),
                });
            }
            let plan = Plan::assumed(
                Arc::new(h),
                Peaks {
                    published,
                    ..Peaks::default()
                },
            );
            let carrier: BusCarrier<VirtualClock, _, _> = BusCarrier::new(
                &plan,
                Stand::default(),
                Scripted {
                    delivery: Duration::from_millis(delivery),
                    ..Scripted::new(clock.clone())
                },
                config(),
            )
            .unwrap();
            Carrier::<VirtualClock>::carries(&carrier, plan.header())
        };
        assert_eq!(carries(&[("p", 50_000)], vec![1], 50), Ok(()));
        assert!(carries(&[("p", 50_000)], vec![1], 51).is_err());
        assert!(carries(&[("p", 50_000)], vec![1], 49).is_err());
        assert_eq!(carries(&[("p", 50_400)], vec![1], 51), Ok(()));
        assert!(carries(&[("p", 5_000), ("q", 6_000)], vec![1, 2], 6).is_err());
        assert!(carries(&[("p", 5_000), ("q", 6_000)], vec![1, 2], 5).is_err());
        // Bounds equal in whole milliseconds are one.
        assert_eq!(
            carries(&[("p", 5_000), ("q", 4_001)], vec![1, 2], 5),
            Ok(())
        );
        // Nothing published, nothing held.
        assert_eq!(carries(&[("p", 5_000)], vec![], 99), Ok(()));
    });
}

/// A producer not ready refuses the run before T0, its code naming the topic
/// and the kind; the reader is never positioned.
#[test]
fn an_unready_producer_refuses_the_run_before_t0() {
    let (cause, watch) = plan();
    let readers: Readers = Arc::new(Mutex::new(Vec::new()));
    let r = readers.clone();
    let refused = ran(vec![cause, watch], config(), move |clock| Scripted {
        unready: Some(Unready {
            part: Part::Topic {
                name: "t.device.lifecycle".to_owned(),
                partition: None,
            },
            kind: Unreadiness::Absent,
            why: "not on the broker".to_owned(),
        }),
        readers: r,
        ..Scripted::new(clock)
    });
    assert_eq!(refused.err().as_deref(), Some("bus.producing.c1.absent"));
    assert!(readers.lock().unwrap().is_empty());
}

/// The carrier carries a log of the bus alone: one with REST operations is
/// the REST carrier's.
#[test]
fn a_log_with_rest_operations_is_refused() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let clock = Arc::new(VirtualClock::start(0));
        let plan = Plan::assumed(Arc::new(header()), Peaks::default());
        let carrier: BusCarrier<VirtualClock, _, _> = BusCarrier::new(
            &plan,
            Stand::default(),
            Scripted::new(clock.clone()),
            config(),
        )
        .unwrap();
        assert!(Carrier::<VirtualClock>::carries(&carrier, plan.header()).is_err());
        let bus = Plan::assumed(Arc::new(bus_header()), Peaks::default());
        let carrier: BusCarrier<VirtualClock, _, _> =
            BusCarrier::new(&bus, Stand::default(), Scripted::new(clock), config()).unwrap();
        assert!(Carrier::<VirtualClock>::carries(&carrier, bus.header()).is_ok());
    });
}
