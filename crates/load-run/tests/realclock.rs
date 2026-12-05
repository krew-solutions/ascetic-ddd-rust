//! K2b-6b (ADR-0047 decision 16, K2-3): the shell on the real clock, its
//! sources on `Live`'s runtimes — the stand's requests one for each attempt
//! the journal holds, certified refusals resent and nothing else; a request
//! the stand read and then closed on, unknown; an answer in by its deadline,
//! judged past it on a busy thread, expected; the machine's own work stamped
//! at the instant taken while answers are judged and a burst keeps it busy;
//! a resend whose deadline the stuck loop already released censored at once.
//! A log the engine generated, run over loopback into its report (ADR-0047
//! decision 24). And the timed wait's lateness, the judge's time at the cap,
//! and two answers on one source within one judging, measured.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use ascetic_ddd_load_run::sink::Journal;
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::record::{Header, Record, Rest, Safety};
use ascetic_ddd_command_log::render::{self, RunSecret};
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::{Clock, RealClock};
use ascetic_ddd_load_run::live::Live;
use ascetic_ddd_load_run::rest::{Config, RestCarrier};
use ascetic_ddd_load_run::run::{RunError, admitted, run};
use ascetic_ddd_load_run::sink::Lines;
use ascetic_ddd_load_run::source::Records;
use ascetic_ddd_load_run::stamps::Attempt;
use ascetic_ddd_load_run::stand::{Route, Stand};
use ascetic_ddd_load_run::tcp::TcpEgress;
use ascetic_ddd_scheduler::journal::{self, End, Judged, Line};
use ascetic_ddd_scheduler::machine::{Judgement, Seen};
use fixture::*;

const NAMESPACE: Namespace = Namespace(1);

struct OneStand;

impl Stand for OneStand {
    fn gate_bytes(&self) -> ascetic_ddd_load_run::stand::GateBytes {
        ascetic_ddd_load_run::stand::GateBytes::NONE
    }
    fn route(&self, _: &Record, _: &Rest) -> Result<Route, String> {
        Ok(Route {
            authority: "stand.test".to_owned(),
            endpoint: "gateway".to_owned(),
        })
    }
    fn gate(
        &self,
        _: usize,
        _: ascetic_ddd_load_run::stand::Opening<'_>,
    ) -> impl Future<Output = Option<Result<String, ascetic_ddd_load_run::stand::Refused>>> + Send
    {
        std::future::ready(None)
    }

    fn endpoints(&self, _: &ascetic_ddd_command_log::record::Header, _: u32) -> Vec<String> {
        vec!["gateway".to_owned()]
    }
}

/// What the TCP stub does with a request, by its correlation id.
#[derive(Clone, Copy)]
enum Answer {
    Ok,
    /// A certified refusal, its wait none.
    Refused,
    /// Read, and the connection closed with no answer.
    Closed,
}

fn field(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|l| {
        let (n, v) = l.split_once(':')?;
        n.trim()
            .eq_ignore_ascii_case(name)
            .then(|| v.trim().to_owned())
    })
}

/// A TCP stub on loopback: its answers by correlation id, and the requests
/// it saw by id.
fn stub(
    answers: BTreeMap<String, Answer>,
) -> (std::net::SocketAddr, Arc<Mutex<BTreeMap<String, u32>>>) {
    stub_after(answers, 0)
}

/// [`stub`], each answer written `delay` µs after its request was read.
fn stub_after(
    answers: BTreeMap<String, Answer>,
    delay: u64,
) -> (std::net::SocketAddr, Arc<Mutex<BTreeMap<String, u32>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(BTreeMap::new()));
    let (answers, s) = (Arc::new(answers), seen.clone());
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut c) = conn else { return };
            let (answers, s) = (answers.clone(), s.clone());
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let end = loop {
                        if let Some(i) = buf.windows(4).position(|x| x == b"\r\n\r\n") {
                            break i + 4;
                        }
                        match c.read(&mut chunk) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                    buf.drain(..end);
                    let id = field(&head, "x-correlation-id").unwrap_or_default();
                    *s.lock().unwrap().entry(id.clone()).or_insert(0) += 1;
                    if delay > 0 {
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "a stand that answers late, on purpose"
                        )]
                        std::thread::sleep(std::time::Duration::from_micros(delay));
                    }
                    let reply: &[u8] = match answers.get(&id).copied().unwrap_or(Answer::Ok) {
                        Answer::Ok => b"HTTP/1.1 200 X\r\ncontent-length: 2\r\n\r\n{}",
                        Answer::Refused => b"HTTP/1.1 503 X\r\ncontent-type: application/problem+json\r\ncontent-length: 30\r\n\r\n{\"code\":\"service.unavailable\"}",
                        Answer::Closed => {
                            let _ = c.shutdown(std::net::Shutdown::Both);
                            return;
                        }
                    };
                    if c.write_all(reply).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, seen)
}

fn rest_header(sources: u32) -> Header {
    let mut h = header();
    h.channels.clear();
    h.calls.clear();
    h.profile.sources = sources;
    h.profile.jitter = 2_000;
    for o in &mut h.operations {
        o.safety = Safety::NotTaken;
        o.not_run = vec!["service.unavailable".into()];
    }
    h
}

/// `records` over TCP to `addr` from one `Live` source: the journal.
fn over_tcp(
    header: Header,
    records: &[Record],
    addr: std::net::SocketAddr,
) -> Result<Vec<Line>, RunError> {
    over_tcp_on(
        header,
        records,
        addr,
        Arc::new(RealClock::start(2_000).unwrap()),
    )
}

/// [`over_tcp`] on `clock`, which a stub may read too.
fn over_tcp_on(
    header: Header,
    records: &[Record],
    addr: std::net::SocketAddr,
    clock: Arc<RealClock>,
) -> Result<Vec<Line>, RunError> {
    let live = Live::start(1, 1_024).unwrap();
    let header = Arc::new(header);
    let carrier = RestCarrier::new(
        header.clone(),
        OneStand,
        TcpEgress::new(
            [("gateway".to_owned(), addr)].into_iter().collect(),
            vec![None],
        )
        .with_ports(1_000),
        Config::new(RunSecret::new([7; 32])),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(run(
        ascetic_ddd_load_run::run::Ready::assumed(
            admitted(
                ascetic_ddd_load_run::source::Plan::assumed(header, Default::default()),
                W,
                Arc::new(carrier),
                live.runtimes(),
                Journal::new(64, 0),
            )
            .unwrap(),
            clock,
            Lines::new(),
            ascetic_ddd_command_log::fills::Namespace(1),
        ),
        Records::new(records.iter().cloned()),
    ))
    .map(|r| r.journal)
}

fn id(r: &Record, attempt: u32) -> String {
    render::correlation(NAMESPACE, &r.step, attempt)
}

/// K2-3: on the real clock, every attempt the journal holds is one request
/// the stand saw, and no request it saw is not one — certified refusals
/// resent, every other answer taken; hyper retries nothing of its own.
#[test]
fn the_stand_sees_each_attempt_once() {
    let records: Vec<Record> = (0..40u64)
        .map(|i| call("update", i + 1, 0, i * 200, 0))
        .collect();
    let answers = records
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 3 == 0)
        .map(|(_, r)| (id(r, 1), Answer::Refused))
        .collect();
    let (addr, seen) = stub(answers);
    let journal = over_tcp(rest_header(1), &records, addr).unwrap();
    let dispatched: Vec<(u64, u32)> = journal
        .iter()
        .filter_map(|l| match l {
            Line::Dispatch(d) => Some((d.line, d.attempt)),
            _ => None,
        })
        .collect();
    let seen = seen.lock().unwrap();
    assert!(seen.values().all(|n| *n == 1), "{seen:?}");
    assert_eq!(seen.len(), dispatched.len());
    for (line, attempt) in &dispatched {
        let r = &records[(*line - 2) as usize];
        assert!(
            seen.contains_key(&id(r, *attempt)),
            "line {line} attempt {attempt} not seen"
        );
    }
    assert_eq!(dispatched.len(), 40 + 14, "fourteen refusals resent");
    let ends = journal
        .iter()
        .filter(|l| matches!(l, Line::End(e) if e.end == End::Expected))
        .count();
    assert_eq!(ends, 40);
}

/// K2-3: a request the stand read, then closed on without answering, is the
/// system's unknown, and is not resent.
#[test]
fn a_request_read_then_closed_on_is_unknown() {
    let records = vec![call("update", 1, 0, 0, 0)];
    let (addr, seen) = stub([(id(&records[0], 1), Answer::Closed)].into_iter().collect());
    let journal = over_tcp(rest_header(1), &records, addr).unwrap();
    let judged = journal.iter().find_map(|l| match l {
        Line::Answer(a) => Some((a.judged, a.status)),
        _ => None,
    });
    assert_eq!(judged, Some((Judged::Unknown, None)));
    assert_eq!(seen.lock().unwrap().len(), 1);
}

/// What a load engine reports of a run (ADR-0047 decision 24, D24-2): a log
/// the engine generated from its units — a group updated, then read, and
/// watched until its state shows — validated, run over loopback against the
/// TCP stub, its journal folded into the report: every step read and ended as
/// expected, every answer a 200, three operations, the run valid. Against a
/// stub that answers `DELAY` µs late, the latency's and the service's medians
/// are at least that.
#[test]
fn a_generated_log_runs_over_loopback_into_its_report() {
    use ascetic_ddd_command_log::engine::{self, EngineError, Unit};
    use ascetic_ddd_command_log::log::Reader as LogReader;
    use ascetic_ddd_command_log::record::On;
    use ascetic_ddd_command_log::validate::{NoHost, validate};
    use ascetic_ddd_scheduler::report::report;

    /// A stub's answer this late, µs.
    const DELAY: u64 = 5_000;
    const GROUPS: u64 = 30;

    /// One group: its update, a read awaiting it, and a poll of it.
    struct Group(u64);
    impl Unit for Group {
        fn emit(
            &self,
            out: &mut dyn FnMut(Record) -> Result<(), EngineError>,
        ) -> Result<(), EngineError> {
            let g = self.0;
            let at = 100_000 + g * 4_000;
            let update = call("update", g, 0, at, 0);
            // After its update in the log's order too: the log sorts by
            // (at, step), and "read" sorts before "update".
            let read = after(call("read", g, 0, at + 1, 0), &update.step, On::Expected);
            out(update)?;
            out(read)?;
            out(polling(g, 0, at + 1_000, 10_000, 1_000_000))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let mut header = rest_header(1);
    // A generous J: a debug build on a loaded box, the run's validity is not
    // what this test is about.
    header.profile.jitter = 200_000;
    let groups: Vec<Group> = (1..=GROUPS).map(Group).collect();
    let units: Vec<&dyn Unit> = groups.iter().map(|u| u as &dyn Unit).collect();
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
    let (bytes, _) = engine::generate(header.clone(), &units, &config, Vec::new()).unwrap();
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
    let steps = 3 * GROUPS;
    assert_eq!(records.len() as u64, steps);
    let jh = journal::Header {
        journal: journal::JOURNAL_VERSION,
        machine: ascetic_ddd_scheduler::machine::MACHINE_REVISION,
        source: "load-run realclock".to_owned(),
        log: "0".repeat(64),
        validator: ascetic_ddd_command_log::live::validator(),
        catch_up: 0,
        read_ahead: W,
        jitter: header.profile.jitter,
        resend: header.profile.resend,
        namespace: 1,
        t0: Some(0),
        gates: Vec::new(),
        judging: None,
        admission: None,
    };
    for delay in [0, DELAY] {
        let (addr, _) = stub_after(BTreeMap::new(), delay);
        let lines = over_tcp(header.clone(), &records, addr).unwrap();
        let r = report(&jh, header.window, lines.into_iter().map(Ok));
        eprintln!("the stub {delay} µs late:\n{r}");
        assert_eq!((r.all.read, r.all.expected), (steps, steps), "{r}");
        assert_eq!(r.all.statuses.s2xx, r.all.attempts, "{r}");
        assert_eq!(r.operations.len(), 3, "{r}");
        assert!(r.validity.valid, "{r}");
        if delay > 0 {
            assert!(r.all.latency.p50 >= Some(delay), "{r}");
            assert!(r.all.service.p50 >= Some(delay), "{r}");
        }
    }
}

/// What the two drills carry: an answer `answer` µs after dispatch, judged
/// at once — or, for `slow`, judged while its thread is held `block` µs.
struct Drill {
    slow: u64,
    answer: u64,
    block: u64,
}

impl<C: Clock> Carrier<C> for Drill {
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
        _: std::sync::Arc<C>,
        _: u64,
    ) -> impl std::future::Future<Output = Vec<ascetic_ddd_load_run::carrier::Unprobed>> + Send + 'static
    {
        std::future::ready(Vec::new())
    }

    fn carry(&self, mut a: Attempt<C>) -> impl Future<Output = ()> + Send + 'static {
        let (slow, answer, block) = (self.slow, self.answer, self.block);
        async move {
            a.sent();
            let at = a.dispatched() + answer;
            a.clock().sleep_until(at).await;
            a.arrived();
            if a.line() == slow {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "a judging that holds its thread, on purpose"
                )]
                std::thread::sleep(std::time::Duration::from_micros(block));
            }
            a.ended(Judgement::Expected(vec![]), Seen::default());
        }
    }
}

fn drill(records: &[Record], header: Header, carrier: Drill) -> Result<Vec<Line>, RunError> {
    drill_timed(records, header, carrier).map(|(j, _)| j)
}

/// [`drill`], and the clock's reading once the run returned.
fn drill_timed(
    records: &[Record],
    header: Header,
    carrier: Drill,
) -> Result<(Vec<Line>, u64), RunError> {
    let live = Live::start(header.profile.sources as usize, 1_024).unwrap();
    let clock = Arc::new(RealClock::start(2_000).unwrap());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ran = rt.block_on(run(
        ascetic_ddd_load_run::run::Ready::assumed(
            admitted(
                ascetic_ddd_load_run::source::Plan::assumed(Arc::new(header), Default::default()),
                W,
                Arc::new(carrier),
                live.runtimes(),
                Journal::new(64, 0),
            )
            .unwrap(),
            clock.clone(),
            Lines::new(),
            ascetic_ddd_command_log::fills::Namespace(1),
        ),
        Records::new(records.iter().cloned()),
    ));
    ran.map(|r| (r.journal, clock.now()))
}

/// K2-3: an answer that came 10 ms before its deadline, judged while its
/// thread is held 30 ms past it, is expected — its end at its arrival, its
/// judgement taken past the deadline, however late (ADR-0047 decision 23).
/// On a loaded box the answer may itself come late: a run whose answer did
/// not arrive by its deadline is retried, never counted.
#[test]
fn an_answer_in_by_its_deadline_judged_past_it_is_expected() {
    let mut header = rest_header(1);
    header
        .operations
        .iter_mut()
        .for_each(|o| o.timeout = 20_000);
    let records = [call("read", 1, 0, 0, 0)];
    for _ in 0..8 {
        let (journal, returned) = drill_timed(
            &records,
            header.clone(),
            Drill {
                slow: 2,
                answer: 10_000,
                block: 30_000,
            },
        )
        .unwrap();
        let deadline = journal.iter().find_map(|l| match l {
            Line::Dispatch(d) => Some(d.deadline),
            _ => None,
        });
        let answer = journal.iter().find_map(|l| match l {
            Line::Answer(a) if !a.censored && a.ignored.is_none() => Some((a.arrived, a.at)),
            _ => None,
        });
        let (Some(deadline), Some((arrived, judged))) = (deadline, answer) else {
            continue;
        };
        if arrived > deadline {
            continue;
        }
        let end = journal.iter().find_map(|l| match l {
            Line::End(e) => Some((e.end, e.ended, e.at)),
            _ => None,
        });
        // Ended at its arrival, decided at its judgement past the deadline,
        // the run's end with it.
        let (end, ended, at) = end.unwrap();
        assert_eq!((end, ended, at), (End::Expected, arrived, judged));
        assert!(
            judged > deadline,
            "judged at {judged}, its deadline {deadline}"
        );
        assert!(
            returned > deadline,
            "the run returned at {returned}, its deadline {deadline}"
        );
        return;
    }
    panic!("no run's answer arrived by its deadline: the box too loaded for the twin");
}

/// The lateness drill, its state placed, past T0's own reading: 4,000 lines
/// planned at 600,000 read from 599,000, the machine busy reading them; twenty
/// calls released at 599,000 first, sending meanwhile; a slow call's answer
/// at 599,500 on source 1, its judging holding that thread 20 ms; and, due
/// behind the reading while it is judged, a release wake and a line readable
/// at 599,200. Under the judging floor they were held, and a loop taking
/// them would have stamped them at the floor less one; with nothing held
/// (ADR-0047 decision 23, K2b-7e-6b-4) they are taken while the answer is
/// judged, at the instant taken, and every line ends.
#[test]
fn the_machine_s_own_work_is_stamped_when_taken() {
    use ascetic_ddd_command_log::record::Action;
    let mut header = rest_header(2);
    header
        .operations
        .iter_mut()
        .for_each(|o| o.timeout = 5_000_000);
    let mut slow = call("read", 1, 0, 598_000, 0);
    if let Action::Rest(rest) = &mut slow.action {
        rest.source = 1;
    }
    let mut records = vec![slow];
    records.extend((0..20u64).map(|i| call("read", i + 2, 0, 599_000, 0)));
    // Released by a wake of its own at 599,200, read ahead.
    records.push(call("read", 100, 0, 599_200, 0));
    records.extend((0..4_000u64).map(|i| call("read", i + 200, 0, 600_000, 0)));
    // Readable at 599,200, behind the reading.
    records.push(call("read", 9_000, 0, 599_200 + W, 0));
    for _ in 0..3 {
        let journal = drill(
            &records,
            header.clone(),
            Drill {
                slow: 2,
                answer: 1_500,
                block: 20_000,
            },
        )
        .unwrap_or_else(|e| panic!("{e}"));
        let ends = journal.iter().filter(|l| matches!(l, Line::End(_))).count();
        assert_eq!(ends, records.len());
    }
}

/// The timed wait's lateness on this machine (decision 16's owed
/// measurement): sleeps on the real clock's own timer thread, past their
/// instants by how much — p50, p99, p99.9, the worst.
#[test]
#[ignore]
fn the_timed_wait_s_lateness() {
    let clock = Arc::new(RealClock::start(2_000).unwrap());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let key = ascetic_ddd_faker::Key::root(ascetic_ddd_faker::Seed(5)).child("waits");
    let mut late: Vec<u64> = rt.block_on(async {
        let mut out = Vec::new();
        for n in 0..20_000u64 {
            let wait = key.at(n).unit().raw() % 2_000;
            let at = clock.now() + wait;
            clock.sleep_until(at).await;
            out.push(clock.now() - at);
        }
        out
    });
    late.sort_unstable();
    let q = |p: f64| late[((late.len() as f64 - 1.0) * p) as usize];
    eprintln!(
        "timed wait late by µs: p50 {} p99 {} p99.9 {} max {}",
        q(0.5),
        q(0.99),
        q(0.999),
        late[late.len() - 1]
    );
}

/// A document of `cap` bytes at most of one of four shapes — a flat
/// object, an object of small objects, an array of zeros, an array of
/// strings of escapes —, and the pointer to its last member.
fn shape(kind: &str, cap: usize) -> (String, String) {
    let (open, close) = if kind.starts_with("array") {
        ("[", "]")
    } else {
        ("{", "}")
    };
    let mut body = String::from(open);
    let mut last = String::new();
    for i in 0u64.. {
        let member = match kind {
            "flat" => format!("\"k{i}\":{i}"),
            "objects" => format!("\"k{i}\":{{\"v\":{i},\"s\":\"x{i}\"}}"),
            "array of zeros" => "0".to_owned(),
            _ => "\"\\u00e9\\n\\t\\\"\\\\\"".to_owned(),
        };
        let sep = if i == 0 { "" } else { "," };
        if body.len() + sep.len() + member.len() + close.len() > cap {
            break;
        }
        body.push_str(sep);
        body.push_str(&member);
        last = match kind {
            "flat" => format!("/k{i}"),
            "objects" => format!("/k{i}/v"),
            _ => format!("/{i}"),
        };
    }
    body.push_str(close);
    (body, last)
}

/// The judge's time on answers of a cap (decision 16's owed measurement):
/// documents of four shapes — a flat object, an object of small objects, an
/// array of zeros, an array of strings of escapes — filling each cap, a
/// capture at the last member making each parsed; read, judged and dropped
/// on the real clock, the median of five after one warm-up, and the parse
/// alone.
#[test]
#[ignore]
fn the_judge_s_time_at_the_cap() {
    use ascetic_ddd_command_log::answer::{self, Reply};
    use ascetic_ddd_command_log::fills::Fills;
    use ascetic_ddd_command_log::record::{Capture, Source, Subject};
    use ascetic_ddd_scheduler::judge::{Contract, Transport, judge};
    let headers = vec![("content-type".to_owned(), b"application/json".to_vec())];
    let clock = RealClock::start(2_000).unwrap();
    let secret = RunSecret::new([7; 32]);
    let fills = Fills {
        namespace: NAMESPACE,
        secret: &secret,
        run_start: 0,
        sent: 0,
        captured: &[],
    };
    let median = |mut v: Vec<u64>| {
        v.sort_unstable();
        v[v.len() / 2]
    };
    for cap in [4usize << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20] {
        for kind in ["flat", "objects", "array of zeros", "array of escapes"] {
            let (body, last) = shape(kind, cap);
            let mut r = call("read", 1, 0, 0, 0);
            r.capture.push(Capture {
                subject: Subject {
                    kind: "device".into(),
                    scope: vec![],
                    index: 0,
                },
                slot: "group".into(),
                source: Source::Json(last.as_str().into()),
                secret: false,
            });
            let (mut parse, mut took) = (Vec::new(), Vec::new());
            for n in 0..6 {
                let start = clock.now();
                drop(ascetic_ddd_command_log::json::parse(body.as_bytes()).unwrap());
                let parsed = clock.now() - start;
                let start = clock.now();
                let reply = Reply {
                    status: 200,
                    headers: &headers,
                    body: Some(body.as_bytes()),
                };
                let judged = judge(
                    &r,
                    Contract {
                        not_run: &[],
                        problem: "/code",
                    },
                    &fills,
                    &Transport::Answered(answer::read(&reply)),
                )
                .unwrap();
                let expected = matches!(judged.judgement, Judgement::Expected(_));
                drop(judged);
                let t = clock.now() - start;
                assert!(expected, "{kind} at {cap}");
                if n > 0 {
                    parse.push(parsed);
                    took.push(t);
                }
            }
            eprintln!(
                "judge: cap {:>4} KiB {kind:>16} ({:>7} bytes): read+judge+drop p50 {:>6} µs, parse p50 {:>6} µs, {:.1} ns/B",
                cap >> 10,
                body.len(),
                median(took.clone()),
                median(parse),
                median(took) as f64 * 1_000.0 / body.len() as f64
            );
        }
    }
}

/// A TCP stub on loopback that answers once it has read every request
/// `script` names: in its order, each reply's bytes written `gap` µs on
/// `clock` after the write before it returned; the instant each write began,
/// by correlation id. It stops accepting once it has them.
fn paired(
    clock: Arc<RealClock>,
    script: Vec<(String, u64, Vec<u8>)>,
) -> (std::net::SocketAddr, Arc<Mutex<BTreeMap<String, u64>>>) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<(String, std::net::TcpStream)>();
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            if stopped.load(Ordering::SeqCst) {
                return;
            }
            let Ok(mut c) = conn else { return };
            let tx = tx.clone();
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let end = loop {
                        if let Some(i) = buf.windows(4).position(|x| x == b"\r\n\r\n") {
                            break i + 4;
                        }
                        match c.read(&mut chunk) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                    buf.drain(..end);
                    let id = field(&head, "x-correlation-id").unwrap_or_default();
                    let Ok(w) = c.try_clone() else { return };
                    if tx.send((id, w)).is_err() {
                        return;
                    }
                }
            });
        }
    });
    let written = Arc::new(Mutex::new(BTreeMap::new()));
    let w = written.clone();
    std::thread::spawn(move || {
        let mut conns = BTreeMap::new();
        while script.iter().any(|(id, _, _)| !conns.contains_key(id)) {
            let Ok((id, c)) = rx.recv() else { return };
            conns.insert(id, c);
        }
        stop.store(true, Ordering::SeqCst);
        drop(std::net::TcpStream::connect(addr));
        let mut last = clock.now();
        for (id, gap, reply) in &script {
            // A spin, not a sleep: the write's instant is what is measured.
            while clock.now() < last + gap {
                std::hint::spin_loop();
            }
            let Some(c) = conns.get_mut(id) else { return };
            let began = clock.now();
            if c.write_all(reply).is_err() {
                return;
            }
            last = clock.now();
            w.lock().unwrap().insert(id.clone(), began);
        }
    });
    (addr, written)
}

/// The plan's instant of [`serialised`]'s steps: past the run's start.
const PAIRED_AT: u64 = 100_000;

/// What [`serialised`] reads of a step: its answer's write, arrival and
/// judgement, and whether the answer carries a mark — found late, censored
/// or ignored.
#[derive(Clone, Copy, Debug)]
struct Taken {
    written: i64,
    arrived: i64,
    judged: i64,
    marked: bool,
}

/// One run on one source over loopback: each of `answers` — a body, and the
/// pointer a capture reads, none if empty — a step's answer, every step due
/// at one instant, the answers written in order once every request was read,
/// the last `gap` µs after the write before it; what each step's answer was.
fn serialised(answers: &[(String, String)], gap: u64) -> Option<Vec<Taken>> {
    use ascetic_ddd_command_log::record::{Capture, Source, Subject};
    let records: Vec<Record> = (0u64..)
        .zip(answers)
        .map(|(i, (_, last))| {
            let mut r = call("read", i + 1, 0, PAIRED_AT, 0);
            if !last.is_empty() {
                r.capture.push(Capture {
                    subject: Subject {
                        kind: "device".into(),
                        scope: vec![],
                        index: i,
                    },
                    slot: "group".into(),
                    source: Source::Json(last.as_str().into()),
                    secret: false,
                });
            }
            r
        })
        .collect();
    let script = records
        .iter()
        .zip(answers)
        .enumerate()
        .map(|(i, (r, (body, _)))| {
            let mut reply = format!(
                "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                body.len()
            )
            .into_bytes();
            reply.extend_from_slice(body.as_bytes());
            let after = if i + 1 == answers.len() { gap } else { 0 };
            (id(r, 1), after, reply)
        })
        .collect();
    let mut header = rest_header(1);
    header.profile.answer_cap = answers
        .iter()
        .map(|(b, _)| b.len() as u64)
        .fold(1 << 10, u64::max);
    let clock = Arc::new(RealClock::start(2_000).unwrap());
    let (addr, written) = paired(clock.clone(), script);
    let journal = over_tcp_on(header, &records, addr, clock).ok()?;
    let written = written.lock().unwrap().clone();
    let signed = |v: u64| i64::try_from(v).unwrap();
    (2u64..)
        .zip(&records)
        .map(|(line, r)| {
            let a = journal.iter().find_map(|l| match l {
                Line::Answer(a) if a.line == line && a.attempt == 1 => Some(a),
                _ => None,
            })?;
            Some(Taken {
                written: signed(*written.get(&id(r, 1))?),
                arrived: signed(a.arrived),
                judged: signed(a.at),
                marked: a.found.is_some() || a.censored || a.ignored.is_some(),
            })
        })
        .collect()
}

/// The judge's time a byte on a flat object of 1 MiB, a capture at its last
/// member: read, judged and dropped, the median of five after a warm-up, in
/// nanoseconds.
fn judged_per_byte() -> f64 {
    use ascetic_ddd_command_log::answer::{self, Reply};
    use ascetic_ddd_command_log::fills::Fills;
    use ascetic_ddd_command_log::record::{Capture, Source, Subject};
    use ascetic_ddd_scheduler::judge::{Contract, Transport, judge};
    let (body, last) = shape("flat", 1 << 20);
    let headers = vec![("content-type".to_owned(), b"application/json".to_vec())];
    let clock = RealClock::start(2_000).unwrap();
    let secret = RunSecret::new([7; 32]);
    let fills = Fills {
        namespace: NAMESPACE,
        secret: &secret,
        run_start: 0,
        sent: 0,
        captured: &[],
    };
    let mut r = call("read", 1, 0, 0, 0);
    r.capture.push(Capture {
        subject: Subject {
            kind: "device".into(),
            scope: vec![],
            index: 0,
        },
        slot: "group".into(),
        source: Source::Json(last.as_str().into()),
        secret: false,
    });
    let mut took: Vec<u64> = (0..6)
        .map(|_| {
            let start = clock.now();
            let reply = Reply {
                status: 200,
                headers: &headers,
                body: Some(body.as_bytes()),
            };
            let judged = judge(
                &r,
                Contract {
                    not_run: &[],
                    problem: "/code",
                },
                &fills,
                &Transport::Answered(answer::read(&reply)),
            )
            .unwrap();
            assert!(matches!(judged.judgement, Judgement::Expected(_)));
            drop(judged);
            clock.now() - start
        })
        .skip(1)
        .collect();
    took.sort_unstable();
    took[took.len() / 2] as f64 * 1_000.0 / body.len() as f64
}

/// ADR-0047 K2b-7e-6b's owed, same-source serialisation (decision 23's step
/// 4's question): on the REST carrier, an answer written while its source's
/// thread judges another — when is it stamped arrived? Step a's answer
/// judged about J, 2J or 4J, step b's two bytes written a gap after a's,
/// five trials a cell; then three a's of about J ahead of b. Prints each
/// trial and the predictions' verdicts (§ Measured, K2b-7e-6b-5f).
#[test]
#[ignore]
fn two_answers_on_one_source_within_one_judging() {
    type Row = (u64, u64, i64, i64, i64, i64, bool);
    let j = rest_header(1).profile.jitter;
    let per_byte = judged_per_byte();
    eprintln!("judge: {per_byte:.2} ns/B on a flat object of 1 MiB; J {j} µs");
    let small = || ("{}".to_owned(), String::new());
    let size = |judging: u64| (judging as f64 * 1_000.0 / per_byte) as usize;
    let (mut within, mut after, mut before): (Vec<Row>, Vec<Row>, Vec<Row>) =
        (Vec::new(), Vec::new(), Vec::new());
    for times in [1u64, 2, 4] {
        let big = shape("flat", size(times * j));
        for quarters in [0u64, 1, 2, 3, 6, 12] {
            let gap = quarters * times * j / 4;
            for _ in 0..5 {
                let Some(r) = serialised(&[big.clone(), small()], gap) else {
                    eprintln!("{times}J gap {gap}: the run failed");
                    continue;
                };
                let (a, b) = (r[0], r[1]);
                let row: Row = (
                    times,
                    gap,
                    a.judged - a.arrived,
                    b.written - a.arrived,
                    b.arrived - b.written,
                    b.arrived - a.judged,
                    b.marked || a.marked,
                );
                eprintln!(
                    "{times}J ({:>7} B) gap {gap:>5}: judging {:>5}, W_b − A_a {:>+6}, A_b − W_b {:>5}, A_b − T_a {:>+6}, marked {}",
                    big.0.len(),
                    row.2,
                    row.3,
                    row.4,
                    row.5,
                    row.6
                );
                if b.written < a.arrived {
                    before.push(row);
                } else if b.written < a.judged {
                    within.push(row);
                } else {
                    after.push(row);
                }
            }
        }
    }
    let span = |rows: &[Row], f: fn(&Row) -> i64| {
        (
            rows.iter().map(f).min().unwrap_or(0),
            rows.iter().map(f).max().unwrap_or(0),
        )
    };
    let verdict = |held: bool| if held { "holds" } else { "REFUTED" };
    let p1 = within.iter().all(|r| (0..=500).contains(&r.5) && !r.6);
    eprintln!(
        "P1, b written inside a's judgement ({} trials): {}; A_b − T_a {:?}, A_b − W_b {:?}",
        within.len(),
        verdict(p1),
        span(&within, |r| r.5),
        span(&within, |r| r.4)
    );
    let p2 = after.iter().all(|r| r.4 <= 500 && !r.6);
    eprintln!(
        "P2, b written past it ({} trials): {}; A_b − W_b {:?}",
        after.len(),
        verdict(p2),
        span(&after, |r| r.4)
    );
    eprintln!(
        "b written before A_a ({} trials): A_b − W_b {:?}, A_b − T_a {:?}, W_b − A_a {:?}",
        before.len(),
        span(&before, |r| r.4),
        span(&before, |r| r.5),
        span(&before, |r| r.3)
    );
    let one = shape("flat", size(j));
    let (mut p3, mut trials) = (true, 0);
    for _ in 0..10 {
        let Some(r) = serialised(&[one.clone(), one.clone(), one.clone(), small()], j / 2) else {
            eprintln!("three a's: the run failed");
            continue;
        };
        let b = r[3];
        let ahead: Vec<&Taken> = r[..3].iter().filter(|a| a.arrived <= b.written).collect();
        let held = ahead.iter().all(|a| b.arrived >= a.judged) && !r.iter().any(|x| x.marked);
        let judged_first = r[..3].iter().filter(|a| a.judged <= b.arrived).count();
        eprintln!(
            "three a's: judgings {:?}, arrived before W_b {}, judged before A_b {judged_first}, A_b − W_b {}, {}",
            r[..3]
                .iter()
                .map(|a| a.judged - a.arrived)
                .collect::<Vec<_>>(),
            ahead.len(),
            b.arrived - b.written,
            verdict(held)
        );
        p3 &= held;
        trials += 1;
    }
    eprintln!("P3, three a's ({trials} trials): {}", verdict(p3));
}

/// A line source holding the loop's thread `block` µs on the poll after its
/// `after`-th record: a loop stuck mid-turn, on purpose.
struct Stuck<I> {
    records: Records<I>,
    yielded: usize,
    after: usize,
    block: u64,
}

impl<I: Iterator<Item = Record> + Send> ascetic_ddd_load_run::source::LineSource for Stuck<I> {
    fn poll_next(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<Arc<Record>>, ascetic_ddd_command_log::LogError>> {
        if self.yielded == self.after {
            self.yielded = usize::MAX;
            #[expect(
                clippy::disallowed_methods,
                reason = "a loop stuck on its thread, on purpose"
            )]
            std::thread::sleep(std::time::Duration::from_micros(self.block));
        }
        let next = self.records.poll_next(cx);
        if matches!(next, std::task::Poll::Ready(Ok(Some(_)))) {
            self.yielded = self.yielded.saturating_add(1);
        }
        next
    }
}

/// What the censored-at-once drill carries: line 2's first attempt answered
/// `answer` µs after its dispatch, refused as not run, judged `judging` µs
/// after it arrived; a later one, handed past its deadline, never sent and
/// left with its closing report — a conforming carrier's way with an attempt
/// it got too late; any other line's answered as expected a millisecond
/// after it was sent.
struct Refusing {
    answer: u64,
    judging: u64,
}

impl<C: Clock> Carrier<C> for Refusing {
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
        _: std::sync::Arc<C>,
        _: u64,
    ) -> impl std::future::Future<Output = Vec<ascetic_ddd_load_run::carrier::Unprobed>> + Send + 'static
    {
        std::future::ready(Vec::new())
    }

    fn carry(&self, a: Attempt<C>) -> impl Future<Output = ()> + Send + 'static {
        let (answer, judging) = (self.answer, self.judging);
        async move {
            if a.line() != 2 {
                a.sent();
                let at = a.dispatched() + 1_000;
                a.clock().sleep_until(at).await;
                let mut a = a;
                a.arrived();
                a.ended(Judgement::Expected(vec![]), Seen::default());
                return;
            }
            if a.attempt() == 1 {
                a.sent();
                let at = a.dispatched() + answer;
                a.clock().sleep_until(at).await;
                let mut a = a;
                a.arrived();
                let until = a.clock().now() + judging;
                a.clock().sleep_until(until).await;
                a.ended(Judgement::NotTaken, Seen::default());
                return;
            }
            let past = a.deadline().saturating_add(1);
            if a.clock().now() < past {
                a.clock().sleep_until(past).await;
            }
            let report = a.report("drill.handed_past_its_deadline", 0, None);
            a.left(report);
        }
    }
}

/// ADR-0047 K2b-7e-6b-4's owed, censored at once end to end: an answer
/// refused as not run, judged 5 ms after it arrived, licenses its resend at
/// the judgement, the jitter before the deadline; the loop, stuck on its
/// thread from before the judgement to past the deadline, takes it then and
/// dispatches the resend at the judgement's instant, its deadline already
/// released — censored at once: at its deadline, nothing sent, its closing
/// report journaled, the step unknown at its deadline and its dependent
/// skipped, undecided. A line read in the same turn is stamped past the
/// deadline: a censor released after it would come below it — the frontier's
/// `Below`, a harness fault —, and two things keep it in order, the censor at
/// once and the loop's settle after every step, each enough alone. A run
/// whose preconditions a loaded box broke is retried.
#[test]
fn a_resend_whose_deadline_was_released_is_censored_at_once() {
    use ascetic_ddd_command_log::record::On;
    let mut header = rest_header(1);
    header
        .operations
        .iter_mut()
        .for_each(|o| o.timeout = 200_000);
    // The dependent read 5 ms in, within the window of what it awaits.
    header.window = 20_000;
    let first = call("read", 1, 0, 0, 0);
    // Line 4 read while the loop is stuck: taken in the turn that takes the
    // judgement, stamped then.
    let records = vec![
        first.clone(),
        after(call("read", 2, 0, 5_000, 0), &first.step, On::Expected),
        call("read", 3, 0, 100_000, 0),
    ];
    for _ in 0..8 {
        let live = Live::start(1, 1_024).unwrap();
        let clock = Arc::new(RealClock::start(2_000).unwrap());
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let ran = rt.block_on(run(
            ascetic_ddd_load_run::run::Ready::assumed(
                admitted(
                    ascetic_ddd_load_run::source::Plan::assumed(
                        Arc::new(header.clone()),
                        Default::default(),
                    ),
                    W,
                    Arc::new(Refusing {
                        answer: 10_000,
                        judging: 5_000,
                    }),
                    live.runtimes(),
                    Journal::new(64, 0),
                )
                .unwrap(),
                clock.clone(),
                Lines::new(),
                NAMESPACE,
            ),
            Stuck {
                records: Records::new(records.clone().into_iter()),
                yielded: 0,
                after: 2,
                block: 300_000,
            },
        ));
        let journal = ran.expect("never a stamp below the last taken").journal;
        let judged = journal.iter().find_map(|l| match l {
            Line::Answer(a) if a.line == 2 && a.attempt == 1 => Some(a.at),
            _ => None,
        });
        let resend = journal.iter().find_map(|l| match l {
            Line::Dispatch(d) if d.line == 2 && d.attempt == 2 => Some((d.at, d.deadline)),
            _ => None,
        });
        let (Some(judged), Some((dispatched, deadline))) = (judged, resend) else {
            continue;
        };
        // The resend licensed at its judgement, the jitter before the
        // deadline; the loop past the deadline when it took it.
        if dispatched != judged || judged + header.profile.jitter >= deadline {
            continue;
        }
        // Never a stamp below the last taken: no `Below`, no `Disordered`.
        let faults: Vec<_> = journal
            .iter()
            .filter(|l| matches!(l, Line::Fault(_)))
            .collect();
        assert!(faults.is_empty(), "{faults:?}");
        let answers: Vec<_> = journal
            .iter()
            .filter_map(|l| match l {
                Line::Answer(a) if a.line == 2 && a.attempt == 2 => Some(a.clone()),
                _ => None,
            })
            .collect();
        // Its censor at the deadline, then its closing report, the step
        // ended by then.
        assert!(
            matches!(&answers[..], [c, r]
                if c.censored && c.at == deadline && c.unsent.is_none()
                    && r.ignored == Some(journal::Ignored::Ended)
                    && r.at > deadline
                    && r.unsent.as_ref().is_some_and(|u| u.code == journal::Code::Named("drill.handed_past_its_deadline".to_owned()))),
            "the resend's censor and closing report: {answers:?}"
        );
        assert!(
            !journal
                .iter()
                .any(|l| matches!(l, Line::Sent(s) if s.line == 2 && s.attempt == 2)),
            "the resend never sent"
        );
        let ends: Vec<(u64, End, u64)> = journal
            .iter()
            .filter_map(|l| match l {
                Line::End(e) => Some((e.line, e.end, e.ended)),
                _ => None,
            })
            .collect();
        let folded = folded(&header, &records, &journal);
        eprintln!(
            "judged at {judged}, its resend's deadline {deadline}; ends {ends:?}; {} {:?}",
            folded.verdict.name(),
            folded.classes
        );
        // The harness's lateness, not the system's: the step undecided, its
        // dependent its consequence, the run void.
        let classes: Vec<&str> = folded.classes.iter().map(|c| c.name()).collect();
        assert_eq!(
            (folded.verdict.name(), &classes[..]),
            ("void:undecided", &["undecided", "consequent", "passed"][..])
        );
        assert_eq!(ends.len(), 3, "{ends:?}");
        let read = journal.iter().find_map(|l| match l {
            Line::Read(r) if r.line == 4 => Some(r.at),
            _ => None,
        });
        assert!(
            read.is_some_and(|r| r > deadline),
            "line 4 read past the deadline, in the turn that took the judgement: {read:?}"
        );
        assert!(
            ends.contains(&(2, End::Unknown, deadline)),
            "the step unknown at its deadline: {ends:?}"
        );
        assert!(
            ends.iter().any(|&(line, end, ended)| line == 3
                && matches!(end, End::Skipped(_))
                && ended == deadline),
            "its dependent skipped at its cause's end: {ends:?}"
        );
        return;
    }
    panic!("no run took the judgement past the deadline: the box too loaded for the drill");
}

/// The journal of `lines` folded against `records`' log, under `header`.
fn folded(
    header: &Header,
    records: &[Record],
    lines: &[Line],
) -> ascetic_ddd_scheduler::verdict::Folded {
    use ascetic_ddd_scheduler::journal::{JOURNAL_VERSION, Reader, Writer};
    use ascetic_ddd_scheduler::machine::MACHINE_REVISION;
    use ascetic_ddd_scheduler::verdict::{Log, fold};
    let log = String::from_utf8(bytes(header.clone(), records)).unwrap();
    let sha256 =
        serde_json::from_str::<serde_json::Value>(log.lines().last().unwrap()).unwrap()["trailer"]
            ["sha256"]
            .as_str()
            .unwrap()
            .to_owned();
    let h = journal::Header {
        journal: JOURNAL_VERSION,
        machine: MACHINE_REVISION,
        source: "load-run realclock".to_owned(),
        log: sha256.clone(),
        validator: ascetic_ddd_command_log::live::validator(),
        catch_up: header.profile.reserve / 2,
        read_ahead: W,
        jitter: header.profile.jitter,
        resend: header.profile.resend,
        namespace: 1,
        t0: Some(0),
        gates: Vec::new(),
        judging: None,
        admission: None,
    };
    let mut w = Writer::new(Vec::new(), h.clone()).unwrap();
    for l in lines {
        w.line(l).unwrap();
    }
    let bytes = w.finish().unwrap().0;
    let open = || Reader::new(std::io::Cursor::new(bytes.clone())).unwrap();
    fold(
        &h,
        &Log {
            sha256,
            records: records.len() as u64,
        },
        open(),
        open(),
    )
}
