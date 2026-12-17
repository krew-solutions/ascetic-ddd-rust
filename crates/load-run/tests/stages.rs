//! The stages before T0 (ADR-0054 decision 18): the judging time measured by
//! a stopwatch, the stand's gates in turn, a gate's refusal journaled.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

mod pinned;

use ascetic_ddd_load_run::sink::Journal;
use std::collections::VecDeque;
use std::future::Future;
use std::io::Cursor;
use std::sync::{Arc, Mutex};

use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::record::Header;
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::{Clock, VirtualClock};
use ascetic_ddd_load_run::run::{Runtimes, admitted};
use ascetic_ddd_load_run::sink::{Lines, Written};
use ascetic_ddd_load_run::stages::{
    self, Identity, RUNS, SHAPES, document, gates, journal_header, judging, measure, refused,
};
use ascetic_ddd_load_run::stamps::Attempt;
use ascetic_ddd_load_run::stand::{Opening, Refused};
use ascetic_ddd_scheduler::journal::{Code, FaultClass, Judging, Line, Reader, Shape};
use ascetic_ddd_scheduler::verdict::{Log, Verdict, Void, fold};
use fixture::*;

/// A stopwatch reading a script: each read the next value.
struct Scripted(Mutex<VecDeque<u64>>);

impl Clock for Scripted {
    fn now(&self) -> u64 {
        self.0
            .lock()
            .unwrap()
            .pop_front()
            .expect("a read past the script")
    }

    fn wall(&self) -> i64 {
        0
    }

    fn idle_since(&self) -> u64 {
        0
    }

    fn sleep_until(&self, _: u64) -> impl Future<Output = ()> + Send + '_ {
        std::future::ready(())
    }

    fn settled(&self, _: u64) -> impl Future<Output = ()> + Send + '_ {
        std::future::ready(())
    }
}

/// The reads a stopwatch gives when each shape's runs take `took`, in
/// [`SHAPES`]' order, the first of each a warm-up.
fn script(took: [[u64; RUNS + 1]; 4]) -> Scripted {
    let mut reads = VecDeque::new();
    let mut t = 0;
    for runs in took {
        for d in runs {
            reads.push_back(t);
            t += d;
            reads.push_back(t);
        }
    }
    Scripted(Mutex::new(reads))
}

/// The worst shape by its median of the runs after the warm-up — not by its
/// mean, its maximum, nor with its warm-up counted — and neither the first
/// nor the last shape measured.
#[test]
fn the_judging_time_is_the_worst_shape_s_median() {
    assert_eq!(SHAPES[2], Shape::Numbers);
    let mut h = header();
    h.profile.answer_cap = 4_096;
    let stopwatch = script([
        // Flat: median 3, mean and maximum the highest, its warm-up longest.
        [1_000, 1, 2, 3, 400, 500],
        [1, 10, 10, 10, 10, 10],
        // Numbers: the highest median.
        [0, 20, 21, 22, 23, 90],
        [500, 5, 5, 5, 5, 5],
    ]);
    assert_eq!(
        judging(&h, &stopwatch),
        Judging {
            cap: 4_096,
            took: 22,
            shape: Shape::Numbers,
        }
    );
    assert!(stopwatch.0.lock().unwrap().is_empty(), "every read taken");
}

/// Each shape's document fills its cap, at most, is JSON, and holds its last
/// member at its pointer: what judging it captures.
#[test]
fn each_shape_fills_its_cap_and_holds_its_last_member() {
    for cap in [64, 4_096, 65_536] {
        for shape in SHAPES {
            let (body, last) = document(shape, cap);
            assert!(
                body.len() <= cap && body.len() + 64 > cap,
                "{shape:?} at {cap}"
            );
            let json = ascetic_ddd_command_log::json::parse(&body).unwrap();
            assert!(
                json.at(&last).unwrap().is_some(),
                "{shape:?} at {cap}: {last}"
            );
        }
    }
}

/// A carrier whose stand's gates pass and refuse as scripted, each after a
/// wait of the virtual clock.
struct Gated {
    clock: Arc<VirtualClock>,
    gates: Vec<(u64, Result<String, Refused>)>,
}

impl Carrier<VirtualClock> for Gated {
    fn sockets(&self) -> Option<u64> {
        None
    }

    fn carries(&self, _: &Header) -> Result<(), String> {
        Ok(())
    }

    fn needs(
        &self,
        _: &ascetic_ddd_command_log::validate::Peaks,
        _: u32,
    ) -> Result<ascetic_ddd_load_run::carrier::Needs, String> {
        Ok(ascetic_ddd_load_run::carrier::Needs::Nothing)
    }

    fn source_costs(
        &self,
        _: &ascetic_ddd_command_log::validate::Peaks,
        _: u32,
    ) -> Result<ascetic_ddd_load_run::carrier::SourceCosts, String> {
        Ok(ascetic_ddd_load_run::carrier::SourceCosts::NOTHING)
    }

    fn attempts(
        &self,
        _: &ascetic_ddd_command_log::validate::Peaks,
    ) -> Result<ascetic_ddd_load_run::carrier::AttemptCosts, ascetic_ddd_load_run::carrier::Unstated>
    {
        Ok(ascetic_ddd_load_run::carrier::AttemptCosts::NOTHING)
    }

    fn gate_bytes(&self) -> ascetic_ddd_load_run::stand::GateBytes {
        ascetic_ddd_load_run::stand::GateBytes::NONE
    }

    fn probe(
        &self,
        _: u32,
        _: std::sync::Arc<VirtualClock>,
        _: u64,
    ) -> impl std::future::Future<Output = Vec<ascetic_ddd_load_run::carrier::Unprobed>> + Send + 'static
    {
        std::future::ready(Vec::new())
    }

    fn carry(&self, a: Attempt<VirtualClock>) -> impl Future<Output = ()> + Send + 'static {
        a.unanswered();
        std::future::ready(())
    }

    fn gate(
        &self,
        i: usize,
        _: Opening<'_>,
    ) -> impl Future<Output = Option<Result<String, Refused>>> + Send {
        let gate = self.gates.get(i).cloned();
        let clock = self.clock.clone();
        async move {
            let (wait, answer) = gate?;
            let until = clock.now() + wait;
            clock.sleep_until(until).await;
            Some(answer)
        }
    }
}

fn pass(name: &str) -> Result<String, Refused> {
    Ok(name.to_owned())
}

fn refuse(gate: &str, why: &str) -> Result<String, Refused> {
    Err(Refused {
        gate: gate.to_owned(),
        why: why.to_owned(),
    })
}

/// The stand's gates against `gates`, each bounded to `bound` µs.
fn gated(
    gates: Vec<(u64, Result<String, Refused>)>,
    bound: u64,
) -> Result<Vec<ascetic_ddd_scheduler::journal::Gate>, Refused> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let clock = Arc::new(VirtualClock::start(0));
        let runtimes = Runtimes::assumed(vec![tokio::runtime::Handle::current()], 1_024);
        let h = Arc::new(header());
        let admitted = admitted(
            ascetic_ddd_load_run::source::Plan::assumed(h.clone(), Default::default()),
            W,
            Arc::new(Gated {
                clock: clock.clone(),
                gates,
            }),
            &runtimes,
            Journal::new(64, 0),
        )
        .unwrap();
        let opening = Opening {
            header: &h,
            namespace: Namespace(1),
            bound,
        };
        clock.within(gates_of(&admitted, opening, &clock)).await
    })
}

async fn gates_of(
    admitted: &ascetic_ddd_load_run::run::Admitted<VirtualClock, Gated>,
    opening: Opening<'_>,
    clock: &Arc<VirtualClock>,
) -> Result<Vec<ascetic_ddd_scheduler::journal::Gate>, Refused> {
    gates(admitted, opening, &**clock).await
}

/// The gates in turn: each passed named and timed; the first refusal stops
/// them, its reason the caller's; one unanswered within its bound refused as
/// such; a stand with none passes none.
#[test]
fn the_stand_s_gates_in_turn() {
    let passed = gated(
        vec![
            (10, pass("stand.namespace_unseen")),
            (100, pass("gateway.buckets_refilled")),
        ],
        1_000,
    )
    .unwrap();
    let named: Vec<(Code, u64)> = passed.into_iter().map(|g| (g.name, g.took)).collect();
    assert_eq!(
        named,
        vec![
            (Code::Named("stand.namespace_unseen".to_owned()), 10),
            (Code::Named("gateway.buckets_refilled".to_owned()), 100),
        ]
    );
    let refusal = gated(
        vec![
            (0, pass("stand.namespace_unseen")),
            (5, refuse("stand.clock_skew", "skew 5 ms")),
            (0, pass("never.asked")),
        ],
        1_000,
    )
    .unwrap_err();
    assert_eq!(refusal.gate, "stand.clock_skew");
    let unanswered = gated(vec![(5_000, pass("gateway.buckets_refilled"))], 1_000).unwrap_err();
    assert_eq!(unanswered.gate, "stand.unanswered");
    assert!(gated(vec![], 1_000).unwrap().is_empty());
}

/// A gate's name or refusal code the journal would not take in — no dotted
/// name, past its length — is refused as the stand's, `stand.code`, before
/// it is journaled as no code (ADR-0055 decision 9); a gate past the first
/// that does is never asked.
#[test]
fn a_gate_s_name_or_code_outside_the_grammar_is_refused() {
    let long = format!("stand.{}", "a".repeat(64));
    for name in ["Stand.G0", "stand", "stand.t0.Absent", long.as_str()] {
        let passed = gated(vec![(0, pass(name)), (0, pass("never.asked"))], 1_000);
        let refused = passed.unwrap_err();
        assert_eq!(refused.gate, "stand.code", "{name}");
        assert!(refused.why.contains(name), "{name}: {}", refused.why);
        let refusal = gated(vec![(0, refuse(name, "its words"))], 1_000).unwrap_err();
        assert_eq!(refusal.gate, "stand.code", "{name}");
    }
    let passed = gated(vec![(0, pass("bus.positioned.c0.p0.leaderless"))], 1_000).unwrap();
    assert_eq!(passed.len(), 1);
}

/// A gate's refusal journaled: the header with no T0, its fault the only line
/// at 0, the trailer — void by its fault, its reason nowhere in it.
#[test]
fn a_gate_s_refusal_is_journaled_alone() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let h = Arc::new(header());
    let admitted = rt.block_on(async {
        let runtimes = Runtimes::assumed(vec![tokio::runtime::Handle::current()], 1_024);
        let clock = Arc::new(VirtualClock::start(0));
        admitted(
            ascetic_ddd_load_run::source::Plan::assumed(h.clone(), Default::default()),
            W,
            Arc::new(Gated {
                clock,
                gates: vec![],
            }),
            &runtimes,
            Journal::new(64, 0),
        )
        .unwrap()
    });
    let identity = Identity {
        source: "stages".to_owned(),
        log: "ab".repeat(32),
        validator: ascetic_ddd_command_log::live::validator(),
        namespace: Namespace(1),
    };
    let jh = journal_header(&admitted, identity, None, vec![], None);
    let why = refuse("stand.clock_skew", "the stand's own words");
    let refusal = why.unwrap_err();
    let lines = refused(Lines::new(), &refusal).unwrap();
    assert_eq!(lines.len(), 1);
    let (bytes, _) = refused(
        Written::assumed(Vec::new(), jh.clone(), 4).unwrap(),
        &refusal,
    )
    .unwrap();
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(!text.contains("own words"), "{text}");
    let open = || Reader::new(Cursor::new(bytes.clone())).unwrap();
    let folded = fold(
        &jh,
        &Log {
            sha256: jh.log.clone(),
            records: 1,
        },
        open(),
        open(),
    );
    assert_eq!(
        folded.verdict,
        Verdict::Void(Void::Fault {
            class: FaultClass::Gate {
                name: Code::Named("stand.clock_skew".to_owned()),
            },
        })
    );
    let read: Vec<Line> = open().collect::<Result<_, _>>().unwrap();
    assert_eq!(read.len(), 1);
}

/// The measurement runs on a source's runtime, at the header's cap.
#[test]
fn the_judging_time_is_measured_on_a_source() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let judged = rt.block_on(async {
        let clock = Arc::new(VirtualClock::start(0));
        let runtimes = Runtimes::assumed(vec![tokio::runtime::Handle::current()], 1_024);
        let mut h = header();
        h.profile.answer_cap = 2_048;
        let admitted = admitted(
            ascetic_ddd_load_run::source::Plan::assumed(Arc::new(h), Default::default()),
            W,
            Arc::new(Gated {
                clock: clock.clone(),
                gates: vec![],
            }),
            &runtimes,
            Journal::new(64, 0),
        )
        .unwrap();
        measure(&admitted, clock).await.unwrap()
    });
    assert_eq!(judged.cap, 2_048);
    let _ = stages::GATES;
}

/// Admission refuses a read-ahead past the header's — the machine's own
/// refusal, before any journal.
#[test]
fn a_read_ahead_past_the_header_s_is_refused_at_admission() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let refused = rt.block_on(async {
        let clock = Arc::new(VirtualClock::start(0));
        let runtimes = Runtimes::assumed(vec![tokio::runtime::Handle::current()], 1_024);
        let h = header();
        let past = h.read_ahead + 1;
        admitted(
            ascetic_ddd_load_run::source::Plan::assumed(Arc::new(h), Default::default()),
            past,
            Arc::new(Gated {
                clock,
                gates: vec![],
            }),
            &runtimes,
            Journal::new(64, 0),
        )
        .err()
    });
    assert!(
        matches!(refused, Some(ascetic_ddd_load_run::run::RunError::Log(_))),
        "{refused:?}"
    );
}

/// Decision 20: `Live` takes each source's cap and its driver's own events a
/// turn, recorded where admission reads them; a cap no driver can take is
/// refused.
#[test]
fn live_takes_each_cap_and_its_driver_s_events() {
    use ascetic_ddd_load_run::live::Live;
    use ascetic_ddd_load_run::run::DRIVER_EVENTS;
    let live = Live::for_caps(&[62, 1_000]).unwrap();
    let r = live.runtimes();
    assert_eq!(
        (r.events(0), r.events(1), r.events(2)),
        (Some(62 + DRIVER_EVENTS), Some(1_000 + DRIVER_EVENTS), None)
    );
    assert_eq!(r.sources().len(), 2);
    assert!(Live::for_caps(&[usize::MAX]).is_err());
    assert!(Live::for_caps(&[i32::MAX as usize]).is_err());
    let uniform = Live::start(2, 64).unwrap();
    assert_eq!(uniform.runtimes().events(1), Some(64));
}

/// Decision 20: a replayed log's plan is its header and its commitment's
/// peaks, one commitment's.
#[test]
fn a_replayed_plan_carries_its_commitment_s_peaks() {
    use ascetic_ddd_command_log::live::{Commitment, commit_file};
    use ascetic_ddd_command_log::validate::NoHost;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("plan.jsonl");
    let records: Vec<_> = (1..=3).map(|g| call("read", g, 0, 0, 0)).collect();
    ascetic_ddd_command_log::write_file(
        &log,
        header(),
        records,
        ascetic_ddd_command_log::Compression::None,
    )
    .unwrap();
    let path = dir.path().join("plan.commitment");
    let report = commit_file(
        &log,
        &NoHost,
        &limits_in(dir.path()),
        "build",
        4,
        &path,
        &ascetic_ddd_command_log::disk::LocalDisk,
    )
    .unwrap();
    assert!(report.violations.is_empty(), "{:?}", report.violations);
    let commitment = Commitment::read(&path).unwrap();
    assert!(commitment.peaks.pending >= 3, "{:?}", commitment.peaks);
    let (plan, _) = ascetic_ddd_load_run::source::Replayed::open(&log, &commitment, 4).unwrap();
    assert_eq!(*plan.peaks(), commitment.peaks);
    assert_eq!(**plan.header(), header());
    assert_eq!(plan.log(), commitment.sha256);
    // Read, not assumed: admitted on runtimes built for its carrier's caps —
    // none, the gated carrier's —, its evidence says so.
    assert!(!plan.is_assumed());
    let live = ascetic_ddd_load_run::live::Live::for_caps(&[0]).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let clock = rt.block_on(async { Arc::new(VirtualClock::start(0)) });
    let admitted = |runtimes: &Runtimes| {
        rt.block_on(async {
            admitted(
                plan.clone(),
                W,
                Arc::new(Gated {
                    clock: clock.clone(),
                    gates: vec![],
                }),
                runtimes,
                Journal::new(64, 0),
            )
            .unwrap()
            .admission()
            .assumed
        })
    };
    assert_eq!(admitted(live.runtimes()), Default::default());
    // The same plan on a test's runtimes: the runtimes' assumption alone,
    // apart (version 10).
    let assumed = Runtimes::assumed(vec![rt.handle().clone()], 1_024);
    assert_eq!(
        admitted(&assumed),
        ascetic_ddd_scheduler::journal::Assumed {
            runtimes: true,
            ..Default::default()
        }
    );
}

/// Decision 22: a run reading its lines through a reader holding more records
/// ahead than the one its plan was admitted with is refused before its first
/// line — what admission charged is what runs.
#[test]
fn a_run_reading_past_its_admitted_reader_is_refused() {
    use ascetic_ddd_command_log::live::{Commitment, commit_file};
    use ascetic_ddd_command_log::validate::NoHost;
    use ascetic_ddd_load_run::run::{Inadmissible, Ready, RunError, run};
    use ascetic_ddd_load_run::source::Replayed;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("plan.jsonl");
    let records: Vec<_> = (1..=3).map(|g| call("read", g, 0, 0, 0)).collect();
    ascetic_ddd_command_log::write_file(
        &log,
        header(),
        records,
        ascetic_ddd_command_log::Compression::None,
    )
    .unwrap();
    let path = dir.path().join("plan.commitment");
    commit_file(
        &log,
        &NoHost,
        &limits_in(dir.path()),
        "build",
        4,
        &path,
        &ascetic_ddd_command_log::disk::LocalDisk,
    )
    .unwrap();
    let commitment = Commitment::read(&path).unwrap();
    let (plan, _) = Replayed::open(&log, &commitment, 4).unwrap();
    assert_eq!(plan.reader().map(|r| r.ahead), Some(4));
    let (_, wider) = Replayed::open(&log, &commitment, 8).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let clock = rt.block_on(async { Arc::new(VirtualClock::start(0)) });
    let runtimes = Runtimes::assumed(vec![rt.handle().clone()], 1_024);
    let admitted = rt.block_on(async {
        admitted(
            plan,
            W,
            Arc::new(Gated {
                clock: clock.clone(),
                gates: vec![],
            }),
            &runtimes,
            Journal::new(64, 0),
        )
        .unwrap()
    });
    // Its reader priced by its records ahead and the two beside, its
    // decoder once (K2b-7e-2b-3d-3a).
    let count = |part| {
        admitted
            .admission()
            .memory
            .terms
            .iter()
            .find(|t| t.part == part)
            .map(|t| t.count)
    };
    use ascetic_ddd_scheduler::journal::Part;
    assert_eq!(
        (count(Part::Reader), count(Part::Decoder)),
        (Some(4 + 2), Some(1))
    );
    let ready = Ready::assumed(admitted, clock, Lines::new(), Namespace(1));
    match rt.block_on(run(ready, wider)) {
        Err(RunError::Inadmissible(Inadmissible::Reader { admitted, ahead })) => {
            assert_eq!((admitted, ahead), (4, 8));
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
}

/// The header admission journals of a plan replayed through its reader
/// (K2b-7e-2b-3d-3b-4b): its records ahead and its decoder counted, carried
/// by a carrier of no sockets.
fn replayed_header() -> Vec<u8> {
    replayed(|_, _| ())
}

/// The header admission journals of a replayed plan, `check` given the
/// fitted run and its reader as priced by itself first.
fn replayed(
    check: impl FnOnce(
        &ascetic_ddd_load_run::run::Fitted<VirtualClock, Gated>,
        ascetic_ddd_scheduler::fits::Priced,
    ),
) -> Vec<u8> {
    use ascetic_ddd_command_log::live::{Commitment, commit_file};
    use ascetic_ddd_command_log::validate::NoHost;
    use ascetic_ddd_load_run::live::Limit;
    use ascetic_ddd_load_run::memory::Memory;
    use ascetic_ddd_load_run::run::fit;
    use ascetic_ddd_load_run::source::Replayed;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("plan.jsonl");
    let records: Vec<_> = (1..=3).map(|g| call("read", g, 0, 0, 0)).collect();
    ascetic_ddd_command_log::write_file(
        &log,
        header(),
        records,
        ascetic_ddd_command_log::Compression::None,
    )
    .unwrap();
    let path = dir.path().join("plan.commitment");
    commit_file(
        &log,
        &NoHost,
        &limits_in(dir.path()),
        "build",
        4,
        &path,
        &ascetic_ddd_command_log::disk::LocalDisk,
    )
    .unwrap();
    let commitment = Commitment::read(&path).unwrap();
    let (plan, _) = Replayed::open(&log, &commitment, 4).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let clock = rt.block_on(async { Arc::new(VirtualClock::start(0)) });
    let memory = 1u64 << 40;
    let reader = plan.reader().unwrap().priced(&plan.peaks().record);
    let fitted = fit(
        plan,
        W,
        ascetic_ddd_load_run::run::Lags::NONE,
        Arc::new(Gated {
            clock,
            gates: vec![],
        }),
        Journal::new(64, 0),
        Memory::declared(memory),
        Limit::assumed(Some((memory, 0)), None),
    )
    .unwrap();
    check(&fitted, reader);
    pinned::header(fitted)
}

/// K2b-7e-6b-2c-3: a replayed plan's reader priced by its reader — its
/// records ahead, each at the record's bound, and its rest, the reading's
/// heap, its channel and its thread. The scheduler pins a writer's header by
/// its shape, which masks it: its rest dropped was red under the golden's
/// bytes alone (K2b-7e-6b-2c's measurement).
#[test]
fn a_replayed_plan_s_reader_is_priced_by_its_reader() {
    use ascetic_ddd_load_run::memory::Part;
    use ascetic_ddd_load_run::source::THREAD;
    replayed(|fitted, reader| {
        let terms: Vec<_> = fitted
            .fit()
            .terms
            .iter()
            .filter(|t| t.part == Part::Reader)
            .collect();
        assert_eq!(terms.len(), 1);
        assert!(reader.rest > THREAD, "{reader:?}");
        assert_eq!(
            (terms[0].count, terms[0].cost, terms[0].rest),
            (reader.count, reader.cost, reader.rest)
        );
    });
}

/// K2b-7e-2b-3d-3b-4b: a replayed plan's header, pinned.
#[test]
fn a_replayed_plan_s_header_is_pinned() {
    pinned::check("replayed-reader", &replayed_header());
}

/// Writes the replayed plan's pinned header. Run only on purpose, after
/// settling.
#[test]
#[ignore = "regenerates golden/admitted"]
fn regenerate_admitted() {
    pinned::write("replayed-reader", &replayed_header());
}
