//! The journal's bytes (ADR-0047 decision 14, K1e-3b): one byte form, pinned
//! by its golden, which holds every line and variant; no shorter journal and
//! no other version mistaken for the whole.

// The command log's fixture reads its corpus's directory; the lint gate refuses
// files to the machine, not to its tests (ADR-0047 K1e-3).
#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::collections::BTreeSet;
use std::io::Cursor;

use ascetic_ddd_command_log::record::{On, Safety};
use ascetic_ddd_scheduler::journal::{
    self, Action, Code, Critical, Dep, End, FaultClass, Header, Ignored, JOURNAL, JOURNAL_VERSION,
    JournalError, Judged, Judging, Line, LogFault, Reader, Shape, Skip, Writer, sample,
};
use sha2::{Digest, Sha256};

const GOLDEN: &[u8] = include_bytes!("../golden/journal.jsonl");

fn write(header: Header, lines: &[Line]) -> Vec<u8> {
    let mut writer = Writer::new(Vec::new(), header).unwrap();
    for l in lines {
        writer.line(l).unwrap();
    }
    writer.finish().unwrap().0
}

fn golden_bytes() -> Vec<u8> {
    write(sample::header(), &sample::lines())
}

fn read_all(bytes: &[u8]) -> Result<(Header, Vec<Line>), JournalError> {
    let reader = Reader::new(Cursor::new(bytes.to_vec()))?;
    let header = reader.header().clone();
    Ok((header, reader.collect::<Result<_, _>>()?))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The writer gives the golden bytes, and `JOURNAL` is their digest — a changed
/// byte form changes the pin in the same edit.
#[test]
fn the_golden_journal_is_the_byte_form() {
    assert_eq!(
        golden_bytes(),
        GOLDEN,
        "regenerate with the ignored `regenerate` test, then set JOURNAL"
    );
    assert_eq!(hex(&Sha256::digest(GOLDEN)), JOURNAL);
}

/// Every line and variant reads back as itself.
#[test]
fn every_line_round_trips() {
    let (header, lines) = read_all(GOLDEN).unwrap();
    assert_eq!(header, sample::header());
    assert_eq!(lines, sample::lines());
}

// Each enum's variants, by an exhaustive match: a variant added fails to
// compile here until it is given a number, and the golden fails until it holds
// it.
fn line_kind(l: &Line) -> usize {
    match l {
        Line::Header(_) => 0,
        Line::Read(_) => 1,
        Line::Released(_) => 2,
        Line::Dispatch(_) => 3,
        Line::Sent(_) => 4,
        Line::Answer(_) => 5,
        Line::End(_) => 6,
        Line::Fault(_) => 7,
        Line::Sample(_) => 8,
        Line::Trailer(_) => 9,
    }
}

/// A sample's vocabulary (version 11): why it was taken, why a group was
/// not read, the allocator's state.
fn sample_kinds(
    s: &journal::Sample,
    seen: &mut [BTreeSet<usize>],
    options: &mut BTreeSet<(&str, bool)>,
) {
    use journal::{AllocatorState, Reading, SampleWhy, Unread};
    seen[13].insert(match s.why {
        SampleWhy::Baseline => 0,
        SampleWhy::Due => 1,
        SampleWhy::Finish => 2,
    });
    let unread = |u: Unread| match u {
        Unread::Absent => 0,
        Unread::Permission => 1,
        Unread::NoCgroupV2 => 2,
        Unread::Failed => 3,
    };
    for (name, read, why) in [
        (
            "process",
            matches!(s.process, Reading::Read(_)),
            match s.process {
                Reading::Unread(u) => Some(unread(u)),
                Reading::Read(_) => None,
            },
        ),
        (
            "cgroup",
            matches!(s.cgroup, Reading::Read(_)),
            match s.cgroup {
                Reading::Unread(u) => Some(unread(u)),
                Reading::Read(_) => None,
            },
        ),
        (
            "host",
            matches!(s.host, Reading::Read(_)),
            match s.host {
                Reading::Unread(u) => Some(unread(u)),
                Reading::Read(_) => None,
            },
        ),
    ] {
        options.insert((name, read));
        if let Some(w) = why {
            seen[14].insert(w);
        }
    }
    if let Reading::Read(p) = &s.process {
        options.insert(("process.swap", p.swap.is_some()));
    }
    if let Reading::Read(c) = &s.cgroup {
        options.insert(("cgroup.peak", c.peak.is_some()));
        options.insert(("cgroup.events", c.events.is_some()));
        options.insert(("cgroup.binding", c.binding.is_some()));
        if let Some(b) = &c.binding {
            options.insert(("binding.events", b.events.is_some()));
        }
    }
    options.insert(("live.wakes", s.live.wakes.is_some()));
    options.insert(("live.sockets", s.live.sockets.is_some()));
    options.insert(("live.judging_since", s.live.judging_since.is_some()));
    options.insert(("allocator.name", s.allocator.name.is_some()));
    seen[15].insert(match s.allocator.state {
        AllocatorState::Unstated => 0,
        AllocatorState::Failed => 1,
        AllocatorState::Skipped => 2,
        AllocatorState::Read => 3,
    });
}

fn dep_kind(d: &Dep) -> usize {
    match d {
        Dep::Step { .. } => 0,
        Dep::Each { .. } => 1,
    }
}

fn on_kind(on: On) -> usize {
    match on {
        On::Sent => 0,
        On::Expected => 1,
        On::Settled => 2,
    }
}

fn judged_kind(j: Judged) -> usize {
    match j {
        Judged::Expected => 0,
        Judged::Unexpected => 1,
        Judged::NotTaken => 2,
        Judged::Unknown => 3,
    }
}

fn ignored_kind(i: Option<Ignored>) -> usize {
    match i {
        None => 0,
        Some(Ignored::Ended) => 1,
        Some(Ignored::Stale) => 2,
        Some(Ignored::Late) => 3,
    }
}

fn end_kind(e: End) -> usize {
    match e {
        End::Expected => 0,
        End::Unexpected => 1,
        End::Unknown => 2,
        End::Skipped(Skip::Dependency(_)) => 3,
        End::Skipped(Skip::Member(_)) => 4,
        End::Skipped(Skip::MissingCapture(_)) => 5,
    }
}

fn critical_kind(c: Option<Critical>) -> usize {
    match c {
        None => 0,
        Some(Critical::Step(_)) => 1,
        Some(Critical::Member(_)) => 2,
    }
}

fn action_kind(a: Action) -> usize {
    match a {
        Action::Rest => 0,
        Action::Bus => 1,
        Action::Observe => 2,
        Action::Host => 3,
        Action::Poll => 4,
    }
}

fn safety_kind(s: Safety) -> usize {
    match s {
        Safety::Never => 0,
        Safety::NotTaken => 1,
        Safety::Idempotent => 2,
    }
}

fn code_kind(c: &Option<Code>) -> usize {
    match c {
        None => 0,
        Some(Code::Named(_)) => 1,
        Some(Code::Other) => 2,
    }
}

fn fault_kind(f: &FaultClass) -> usize {
    match f {
        FaultClass::Backstop { .. } => 0,
        FaultClass::Below { .. } => 1,
        FaultClass::Disordered { .. } => 2,
        FaultClass::Dropped { .. } => 3,
        FaultClass::Carrier { .. } => 4,
        FaultClass::Held { .. } => 5,
        FaultClass::Stalled => 6,
        FaultClass::Poisoned => 7,
        FaultClass::Saturated { .. } => 8,
        FaultClass::Clock => 9,
        FaultClass::Log(LogFault::Diverged) => 10,
        FaultClass::Log(LogFault::Truncated) => 11,
        FaultClass::Log(LogFault::Malformed) => 12,
        FaultClass::Log(LogFault::Io) => 13,
        FaultClass::Gate { .. } => 14,
    }
}

/// K2b-7e-2b-3d-3b of ADR-0047: the golden's header holds the memory's whole
/// vocabulary (version 10) — every part once, in order, every phase, holder,
/// stater and basis, a term of no source and of one, a limit present and
/// absent. A variant added fails to compile here until it is given a number.
#[test]
fn the_golden_holds_the_memory_s_vocabulary() {
    use ascetic_ddd_scheduler::journal::{Basis, Held, Part, Phase, StatedBy};
    let part = |p: Part| match p {
        Part::Reader => 0,
        Part::Decoder => 1,
        Part::Runtime => 2,
        Part::CarrierSource => 3,
        Part::Keeping => 4,
        Part::Journal => 5,
        Part::JournalOut => 6,
        Part::Connections => 7,
        Part::Io => 8,
        Part::Answers => 9,
        Part::Judging => 10,
        Part::Probes => 11,
        Part::ProbesIo => 12,
        Part::GateStages => 13,
        Part::GateRun => 14,
        Part::Cells => 15,
        Part::Pending => 16,
        Part::Barriers => 17,
        Part::Records => 18,
        Part::BoundTo => 19,
        Part::Kept => 20,
        Part::Binding => 21,
        Part::ShellAttempts => 22,
        Part::CarrierAttempts => 23,
        Part::Decorations => 24,
        Part::Evidence => 25,
        Part::Probe => 26,
    };
    let phase = |p: Phase| match p {
        Phase::Fixed => 0,
        Phase::Stages => 1,
        Phase::Gates => 2,
        Phase::Run => 3,
        Phase::Pool => 4,
    };
    let held = |h: Held| match h {
        Held::Built => 0,
        Held::Channel => 1,
        Held::Cap => 2,
        Held::Once => 3,
        Held::Gate { built: false } => 4,
        Held::Gate { built: true } => 5,
        Held::Host => 6,
    };
    let stated = |s: StatedBy| match s {
        StatedBy::Library => 0,
        StatedBy::Host => 1,
    };
    let basis = |b: Basis| match b {
        Basis::Heap => 0,
        Basis::Outside => 1,
    };
    let (header, _) = read_all(GOLDEN).unwrap();
    let memory = header.admission.unwrap().memory;
    let all = |f: &dyn Fn(&journal::MemoryTerm) -> usize, n: usize| {
        let seen: BTreeSet<usize> = memory.terms.iter().map(f).collect();
        assert_eq!(seen, (0..n).collect(), "{n}");
    };
    assert_eq!(
        memory
            .terms
            .iter()
            .map(|t| part(t.part))
            .collect::<Vec<_>>(),
        (0..27).collect::<Vec<_>>()
    );
    all(&|t| phase(t.phase), 5);
    all(&|t| held(t.held), 7);
    all(&|t| stated(t.stated), 2);
    all(&|t| basis(t.basis), 2);
    all(&|t| usize::from(t.source.is_some()), 2);
    assert!(memory.limit.max.is_some() && memory.limit.high.is_none());
    assert!(memory.model.event.is_none());
}

/// The memory's origins by name (version 10): the golden holds one limit's
/// and one memory's, these the rest.
#[test]
fn the_memory_s_origins_are_named() {
    use ascetic_ddd_scheduler::journal::{LimitOrigin, MemoryOrigin};
    assert_eq!(
        [LimitOrigin::Read, LimitOrigin::Tree, LimitOrigin::Assumed]
            .map(|o| serde_json::to_string(&o).unwrap()),
        [r#""read""#, r#""tree""#, r#""assumed""#]
    );
    assert_eq!(
        serde_json::to_string(&MemoryOrigin::Declared).unwrap(),
        r#""declared""#
    );
}

/// The golden holds every variant of every enum its lines carry, both sides
/// of every optional field, and a `u64` at its top in every kind of field.
#[test]
fn the_golden_holds_every_variant() {
    let (_, lines) = read_all(GOLDEN).unwrap();
    let mut seen: [BTreeSet<usize>; 16] = Default::default();
    // The header and the trailer are lines of every journal.
    seen[0].extend([0, 9]);
    let mut options = BTreeSet::new();
    for l in &lines {
        seen[0].insert(line_kind(l));
        match l {
            Line::Read(r) => {
                seen[8].insert(action_kind(r.action));
                seen[9].insert(safety_kind(r.safety));
                options.insert(("cause", r.cause.is_some()));
                for d in &r.after {
                    seen[1].insert(dep_kind(d));
                    let (Dep::Step { on, .. } | Dep::Each { on, .. }) = d;
                    seen[2].insert(on_kind(*on));
                }
            }
            Line::Answer(a) => {
                seen[3].insert(judged_kind(a.judged));
                seen[4].insert(ignored_kind(a.ignored));
                options.insert(("captured", !a.captured.is_empty()));
                seen[10].insert(code_kind(&a.code));
                options.insert(("status", a.status.is_some()));
                options.insert(("after", a.after.is_some()));
                // Version 7's closing report, each of its options, every
                // refusal's kind.
                options.insert(("unsent", a.unsent.is_some()));
                if let Some(u) = &a.unsent {
                    options.insert(("handed", u.handed.is_some()));
                    options.insert(("connected", u.connected.is_some()));
                    seen[12].insert(match u.refused_by {
                        None => 0,
                        Some(journal::Refusal::Refused) => 1,
                        Some(journal::Refusal::Reset) => 2,
                        Some(journal::Refusal::Aborted) => 3,
                        Some(journal::Refusal::Closed) => 4,
                    });
                }
            }
            Line::End(e) => {
                seen[5].insert(end_kind(e.end));
                seen[6].insert(critical_kind(e.critical));
                options.insert(("dispatched", e.dispatched.is_some()));
                options.insert(("sent", e.sent.is_some()));
                options.insert(("bound", !e.bound.is_empty()));
                options.insert(("fault", e.fault));
            }
            Line::Fault(f) => {
                seen[7].insert(fault_kind(&f.class));
                if let FaultClass::Carrier { cannot: c, .. } | FaultClass::Gate { name: c } =
                    &f.class
                {
                    seen[11].insert(code_kind(&Some(c.clone())) - 1);
                }
            }
            Line::Sample(sample) => sample_kinds(sample, &mut seen, &mut options),
            Line::Header(_) | Line::Released(_) | Line::Dispatch(_) | Line::Sent(_) => {}
            Line::Trailer(_) => unreachable!("the reader hands no trailer out"),
        }
    }
    let counts = [10, 2, 3, 4, 4, 6, 3, 15, 5, 3, 3, 2, 5, 3, 4, 4];
    for (i, n) in counts.iter().enumerate() {
        assert_eq!(seen[i], (0..*n).collect(), "enum {i}");
    }
    for name in [
        "captured",
        "dispatched",
        "sent",
        "bound",
        "fault",
        "cause",
        "status",
        "after",
        "unsent",
        "handed",
        "connected",
        "process",
        "cgroup",
        "host",
        "process.swap",
        "cgroup.peak",
        "cgroup.events",
        "cgroup.binding",
        "binding.events",
        "live.wakes",
        "live.sockets",
        "live.judging_since",
        "allocator.name",
    ] {
        assert!(
            options.contains(&(name, true)) && options.contains(&(name, false)),
            "{name}"
        );
    }
    let text = std::str::from_utf8(GOLDEN).unwrap();
    for field in [
        "at",
        "line",
        "members",
        "deadline",
        "index",
        "read_ahead",
        "sent",
        "cause",
        "after",
        "namespace",
        "lag",
        "released",
        "last",
        "since",
        "alive",
        "cells",
        "judging_since",
        "took",
        "cap",
    ] {
        assert!(
            text.contains(&format!(r#""{field}":"18446744073709551615""#)),
            "{field}"
        );
    }
    assert!(text.contains(r#""bound":["2","18446744073709551615"]"#));
    assert!(text.contains(r#""missing_capture":"18446744073709551615""#));
    assert!(!text.contains(":18446744073709551615"));
}

fn golden_lines() -> Vec<String> {
    std::str::from_utf8(GOLDEN)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn joined(lines: &[String]) -> Vec<u8> {
    let mut bytes = lines.join("\n").into_bytes();
    bytes.push(b'\n');
    bytes
}

/// A run killed partway: every strict prefix of the golden's bytes is refused,
/// none read as a shorter run.
#[test]
fn a_truncated_journal_is_refused() {
    for cut in 0..GOLDEN.len() {
        let error = read_all(&GOLDEN[..cut]).unwrap_err();
        assert!(
            match error {
                JournalError::Header { line: 1 } => cut == 0,
                JournalError::Truncated => cut > 0,
                _ => false,
            },
            "cut at {cut}: {error:?}"
        );
    }
}

/// The trailer commits to every line before it: a line dropped, swapped or
/// changed, or a trailer that miscounts, is refused.
#[test]
fn the_trailer_is_checked() {
    let lines = golden_lines();
    let n = lines.len();
    let mut dropped = lines.clone();
    dropped.remove(3);
    let mut swapped = lines.clone();
    swapped.swap(3, 4);
    let mut changed = lines.clone();
    changed[3] = changed[3].replacen(r#""at":"1""#, r#""at":"2""#, 1);
    assert_ne!(changed, lines);
    for (name, bytes) in [
        ("dropped", joined(&dropped)),
        ("swapped", joined(&swapped)),
        ("changed", joined(&changed)),
    ] {
        assert!(
            matches!(read_all(&bytes), Err(JournalError::Trailer { .. })),
            "{name}"
        );
    }
    let mut miscounted = lines.clone();
    miscounted[n - 1] = miscounted[n - 1].replacen(r#""steps":"7""#, r#""steps":"6""#, 1);
    assert_ne!(miscounted, lines);
    assert!(matches!(
        read_all(&joined(&miscounted)),
        Err(JournalError::Trailer { .. })
    ));
}

/// The header is the first line and only it; nothing follows the trailer.
#[test]
fn the_header_and_the_trailer_bound_the_journal() {
    let lines = golden_lines();
    let mut second = lines.clone();
    second.insert(2, lines[0].clone());
    assert!(matches!(
        read_all(&joined(&second)),
        Err(JournalError::Header { line: 3 })
    ));
    let mut headless = lines.clone();
    headless.remove(0);
    assert!(matches!(
        read_all(&joined(&headless)),
        Err(JournalError::Header { line: 1 })
    ));
    let mut after = lines.clone();
    after.push(lines[1].clone());
    assert!(matches!(
        read_all(&joined(&after)),
        Err(JournalError::AfterTrailer)
    ));
    // A writer hands out no header or trailer of its own making.
    let mut writer = Writer::new(Vec::new(), sample::header()).unwrap();
    assert!(
        writer
            .line(&Line::Header(Box::new(sample::header())))
            .is_err()
    );
}

/// Another version is refused by the writer and the reader alike.
#[test]
fn another_version_is_refused() {
    let other = Header {
        journal: JOURNAL_VERSION + 1,
        ..sample::header()
    };
    assert!(matches!(
        Writer::new(Vec::new(), other),
        Err(JournalError::Version(v)) if v == JOURNAL_VERSION + 1
    ));
    let mut lines = golden_lines();
    lines[0] = lines[0].replacen(
        &format!(r#""journal":{JOURNAL_VERSION}"#),
        &format!(r#""journal":{}"#, JOURNAL_VERSION + 1),
        1,
    );
    assert!(matches!(
        read_all(&joined(&lines)),
        Err(JournalError::Version(_))
    ));
}

/// K2b-7e-2b-3d-3b of ADR-0047: another version is refused by its number
/// before its schema — version 8's header, before `catch_up`, and a later
/// one's, with a field this reader lacks, are each `Version`, not a malformed
/// line; a header of this version with that field stays malformed.
#[test]
fn another_version_is_refused_before_its_schema() {
    let lines = golden_lines();
    let ours = format!(r#""journal":{JOURNAL_VERSION}"#);
    assert!(lines[0].contains(&ours) && lines[0].contains(r#""catch_up":999,"#));
    let at = |version: u32, line: String| {
        let mut l = lines.clone();
        l[0] = line.replacen(&ours, &format!(r#""journal":{version}"#), 1);
        read_all(&joined(&l))
    };
    let eight = lines[0].replacen(r#""catch_up":999,"#, "", 1);
    assert!(matches!(at(8, eight), Err(JournalError::Version(8))));
    let later = lines[0].replacen(r#""admission":{"#, r#""admission":{"memory":{},"#, 1);
    assert!(later.contains(r#""memory":{}"#));
    assert!(matches!(
        at(JOURNAL_VERSION + 1, later.clone()),
        Err(JournalError::Version(v)) if v == JOURNAL_VERSION + 1
    ));
    assert!(matches!(
        at(JOURNAL_VERSION, later),
        Err(JournalError::Frame(_))
    ));
}

/// One byte form: a line that parses but is not in its canonical bytes, an
/// unknown field, a number where a decimal string belongs — each refused.
#[test]
fn a_line_not_in_its_canonical_bytes_is_refused() {
    let lines = golden_lines();
    // The release: a line of several numbers.
    let i = lines
        .iter()
        .position(|l| l.starts_with(r#"{"released":"#))
        .unwrap();
    let number = i as u64 + 1;
    let cases = [
        (
            lines[i].replacen(r#"{"released":{"#, r#"{ "released":{"#, 1),
            "space",
        ),
        (
            lines[i].replacen(r#""at":"1","#, r#""at":"1","extra":0,"#, 1),
            "unknown field",
        ),
        (lines[i].replacen(r#""at":"1""#, r#""at":1"#, 1), "a number"),
        (
            lines[i].replacen(r#""at":"1""#, r#""at":"01""#, 1),
            "a leading zero",
        ),
    ];
    for (line, name) in cases {
        assert_ne!(line, lines[i], "{name}");
        let mut changed = lines.clone();
        changed[i] = line;
        let error = read_all(&joined(&changed)).unwrap_err();
        assert!(
            matches!(
                error,
                JournalError::Frame(
                    ascetic_ddd_command_log::frame::FrameError::NotCanonical { .. }
                        | ascetic_ddd_command_log::frame::FrameError::Malformed { .. }
                )
            ) && error_line(&error) == number,
            "{name}: {error:?}"
        );
    }
}

fn error_line(e: &JournalError) -> u64 {
    match e {
        JournalError::Frame(
            ascetic_ddd_command_log::frame::FrameError::NotCanonical { line }
            | ascetic_ddd_command_log::frame::FrameError::Malformed { line, .. },
        ) => *line,
        _ => 0,
    }
}

/// `journal::events` tells one step's story in order: read, released,
/// dispatched, sent, answered, ended.
#[test]
fn a_step_s_story_is_told_in_order() {
    use ascetic_ddd_scheduler::sim::{Attempt, run};
    let (name, records) = fixture::corpus::logs()
        .into_iter()
        .find(|(_, r)| r.iter().all(|r| r.after.is_empty()))
        .expect("a corpus log of independent steps");
    let first = vec![records[0].clone()];
    let ran = run(fixture::corpus::corpus_header(), &first, 0, &|_, _, _| {
        Attempt::expected(100)
    })
    .unwrap();
    let kinds: Vec<usize> = ran.journal.iter().map(line_kind).collect();
    assert_eq!(kinds, vec![1, 2, 3, 4, 5, 6], "{name}: {:?}", ran.journal);
    let _ = journal::JOURNAL_VERSION;
}

/// An answer the machine took nothing from is journaled with why: one to an
/// attempt a retry replaced, one past its deadline, one to a step that ended.
#[test]
fn an_answer_taken_nowhere_is_marked_with_why() {
    use std::sync::Arc;

    use ascetic_ddd_scheduler::machine::{GRACE, Input, Judgement, Machine, Output, Seen};
    let r = Arc::new(fixture::call("read", 1, 0, 0, 0));
    let mut header = fixture::header();
    for o in &mut header.operations {
        o.safety = ascetic_ddd_command_log::record::Safety::Idempotent;
    }
    let mut m = Machine::new(Arc::new(header), fixture::W).unwrap();
    let mut lines = Vec::new();
    // An answer arrives at its judgement's instant (decision 23): its
    // arrival first, which the machine takes only for an attempt out and in
    // time.
    let mut step = |m: &mut Machine, at: u64, input: Input| {
        if let Input::Ended { line, attempt, .. } = &input {
            let arrived = Input::Arrived {
                line: *line,
                attempt: *attempt,
            };
            m.step(at, arrived).unwrap();
        }
        let out = m.step(at, input.clone()).unwrap();
        lines.extend(journal::events(at, &input, &out));
        out
    };
    let dispatched = |out: &[Output], attempt: u32| {
        out.iter().find_map(|o| match o {
            Output::Dispatch {
                attempt: a,
                deadline,
                ..
            } if *a == attempt => Some(*deadline),
            _ => None,
        })
    };
    let wake = |out: &[Output]| {
        out.iter().find_map(|o| match o {
            Output::WakeAt(t) => Some(*t),
            _ => None,
        })
    };
    let ended = |at: u64, line: u64, attempt: u32, judgement: Judgement| Input::Ended {
        line,
        attempt,
        judgement,
        seen: Seen::default(),
        arrived: at,
    };
    let out = step(&mut m, 0, Input::Line { line: 2, record: r });
    assert!(dispatched(&out, 1).is_some());
    // The first attempt unknown before its deadline: an idempotent call is
    // resent.
    let mut out = step(&mut m, 1, ended(1, 2, 1, Judgement::Unknown));
    let mut at = 1;
    let second = loop {
        if let Some(d) = dispatched(&out, 2) {
            break d;
        }
        at = wake(&out).expect("a read resent after an unknown attempt");
        out = step(&mut m, at, Input::Wake);
    };
    step(&mut m, at, ended(at, 2, 1, Judgement::Expected(vec![])));
    step(
        &mut m,
        second + 1,
        ended(second + 1, 2, 2, Judgement::Expected(vec![])),
    );
    step(&mut m, second.saturating_add(GRACE), Input::Wake);
    step(
        &mut m,
        second.saturating_add(GRACE) + 1,
        ended(
            second.saturating_add(GRACE) + 1,
            2,
            2,
            Judgement::Unexpected,
        ),
    );
    let answers: Vec<(u32, Option<Ignored>)> = lines
        .iter()
        .filter_map(|l| match l {
            Line::Answer(a) => Some((a.attempt, a.ignored)),
            _ => None,
        })
        .collect();
    assert_eq!(
        answers,
        vec![
            (1, None),
            (1, Some(Ignored::Stale)),
            (2, Some(Ignored::Late)),
            (2, Some(Ignored::Ended)),
        ],
        "{lines:?}"
    );
    // The backstop ended it: a fault, journaled after its end.
    let tail: Vec<usize> = lines.iter().map(line_kind).rev().take(3).collect();
    assert_eq!(tail, vec![5, 7, 6], "{lines:?}");
}

/// Writes `golden/journal.jsonl` from the sample as it is. Run only on purpose,
/// then set `JOURNAL` to its digest.
#[test]
#[ignore = "regenerates golden/journal.jsonl"]
#[expect(
    clippy::disallowed_methods,
    reason = "the golden is a file (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn regenerate() {
    let bytes = golden_bytes();
    std::fs::write(
        concat!(env!("CARGO_MANIFEST_DIR"), "/golden/journal.jsonl"),
        &bytes,
    )
    .unwrap();
    eprintln!("JOURNAL = {}", hex(&Sha256::digest(&bytes)));
}

/// Decision 15: what came back beside an answer's judgement is journaled as the
/// machine took it — the status, the code as the journal may carry it, the wait.
#[test]
fn an_answer_journals_what_came_back() {
    use std::sync::Arc;

    use ascetic_ddd_scheduler::machine::{Code as Taken, Input, Judgement, Machine, Seen};
    let fresh = || {
        let r = Arc::new(fixture::call("read", 1, 0, 0, 0));
        let mut m = Machine::new(Arc::new(fixture::header()), fixture::W).unwrap();
        m.step(0, Input::Line { line: 2, record: r }).unwrap();
        m
    };
    for (seen, journaled) in [
        (
            Seen {
                status: Some(503),
                code: Some(Taken::of("service.unavailable")),
                after: Some(5_000_000),
                censored: false,
                found: None,
                unsent: None,
            },
            (
                Some(503),
                Some(Code::Named("service.unavailable".into())),
                Some(5_000_000),
            ),
        ),
        (
            Seen {
                status: Some(400),
                code: Some(Taken::OTHER),
                after: None,
                censored: false,
                found: None,
                unsent: None,
            },
            (Some(400), Some(Code::Other), None),
        ),
        (Seen::default(), (None, None, None)),
    ] {
        let input = Input::Ended {
            line: 2,
            attempt: 1,
            judgement: Judgement::Unexpected,
            seen,
            arrived: 5,
        };
        let mut m = fresh();
        m.step(
            5,
            Input::Arrived {
                line: 2,
                attempt: 1,
            },
        )
        .unwrap();
        let out = m.step(5, input.clone()).unwrap();
        let answer = journal::events(5, &input, &out)
            .into_iter()
            .find_map(|l| match l {
                Line::Answer(a) => Some(a),
                _ => None,
            })
            .unwrap();
        assert_eq!((answer.status, answer.code, answer.after), journaled);
    }
    // Version 12 (K2b-7e-6b-3): its arrival beside its judgement's instant —
    // what the machine was told, the step's stamp apart.
    let input = Input::Ended {
        line: 2,
        attempt: 1,
        judgement: Judgement::Unexpected,
        seen: Seen::default(),
        arrived: 5,
    };
    let mut m = fresh();
    m.step(
        5,
        Input::Arrived {
            line: 2,
            attempt: 1,
        },
    )
    .unwrap();
    let out = m.step(9, input.clone()).unwrap();
    let answer = journal::events(9, &input, &out)
        .find_map(|l| match l {
            Line::Answer(a) => Some(a),
            _ => None,
        })
        .unwrap();
    assert_eq!((answer.arrived, answer.at), (5, 9));
}

/// Version 6's header, each side of its options and every shape, written and
/// read back: a journal has one header, so the golden holds only one.
#[test]
fn every_header_variant_reads_back() {
    let shapes = [Shape::Flat, Shape::Objects, Shape::Numbers, Shape::Strings];
    let mut headers: Vec<Header> = shapes
        .iter()
        .map(|shape| Header {
            judging: Some(Judging {
                cap: 1 << 20,
                took: 189_678,
                shape: *shape,
            }),
            ..sample::header()
        })
        .collect();
    headers.push(Header {
        t0: None,
        gates: Vec::new(),
        judging: None,
        ..sample::header()
    });
    for h in headers {
        let mut w = Writer::new(Vec::new(), h.clone()).unwrap();
        w.line(&Line::Fault(journal::Fault {
            at: 0,
            class: FaultClass::Gate {
                name: Code::Named("stand.namespace_unseen".to_owned()),
            },
        }))
        .unwrap();
        let bytes = w.finish().unwrap().0;
        let (read, _) = read_all(&bytes).unwrap();
        assert_eq!(read, h);
    }
}

/// Version 9 (ADR-0047 decision 21): a step its plan deviates from the
/// validator's rate rule — expected refused at a rate limit — is read with
/// `refusal`; another rule's deviation, or none, without.
#[test]
fn a_rate_deviation_is_read_as_a_refusal() {
    use std::sync::Arc;

    use ascetic_ddd_command_log::record::Deviation;
    use ascetic_ddd_scheduler::machine::{Input, Machine};
    let read = |deviation: Option<&str>| {
        let mut r = fixture::call("read", 1, 0, 0, 0);
        r.deviation = deviation.map(|rule| Deviation {
            rule: rule.into(),
            reason: "a test's".to_owned(),
        });
        let input = Input::Line {
            line: 2,
            record: Arc::new(r),
        };
        let mut m = Machine::new(Arc::new(fixture::header()), fixture::W).unwrap();
        let out = m.step(0, input.clone()).unwrap();
        journal::events(0, &input, &out)
            .into_iter()
            .find_map(|l| match l {
                Line::Read(r) => Some(r.refusal),
                _ => None,
            })
            .unwrap()
    };
    assert!(read(Some("rate")));
    assert!(!read(Some("timeout")));
    assert!(!read(None));
}

/// K2b-7e-2b-3e-1: a sample is boxed, so that a line's size — what the
/// journal's channel prices each slot at (`load-run`'s `sink.rs`) — does
/// not grow with it.
#[test]
fn a_sample_does_not_grow_a_line() {
    // K2b-7e-6b-0: by value — the channel prices a slot by it (load-run's
    // `sink.rs`), so a field that grows it shows here, not only relatively;
    // journal 12's `arrived` takes 8 bytes (K2b-7e-6b-3).
    assert_eq!(size_of::<Line>(), 224);
    assert!(
        size_of::<Line>() <= size_of::<journal::Answer>() + 8,
        "a line of {} bytes, an answer's {}",
        size_of::<Line>(),
        size_of::<journal::Answer>()
    );
    assert!(size_of::<journal::Sample>() > size_of::<Line>());
}
