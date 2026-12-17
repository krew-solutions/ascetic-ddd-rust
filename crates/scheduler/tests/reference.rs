//! K1b of ADR-0054: the machine against the scheduler by definition
//! (`vectors/schedule.py`) on every clean corpus log, under scripts of mixed
//! latencies and judgements, at three read-aheads — and, from K2b-7e-6b-4,
//! with answers judged a drawn time after they arrive (decision 23).

// The command log's fixture reads its corpus's directory; the lint gate refuses
// files to the machine, not to its tests (ADR-0054 K1e-3).
#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::collections::BTreeMap;

use ascetic_ddd_command_log::record::{Header, Record, Safety};
use ascetic_ddd_command_log::validate::NoHost;
use ascetic_ddd_faker::{Key, Seed};
use ascetic_ddd_scheduler::journal::{self, JOURNAL_VERSION, Judged};
use ascetic_ddd_scheduler::machine::{
    Captured, Critical, End, Entry, Input, Judgement, MACHINE_REVISION, Skip,
};
use ascetic_ddd_scheduler::sim::{Attempt, Conduct, Run, run_reading, run_waking_late};
use ascetic_ddd_scheduler::verdict::{FOLD_REVISION, Log, fold};
use fixture::*;
use serde_json::{Value as Json, json};

const ATTEMPTS: u32 = 16;

/// A script drawn from a key of (seed, line, attempt): mostly expected, some
/// refusals of every kind, some answers never coming.
fn script(seed: u64, log: &str) -> impl Fn(u64, u32, &Record) -> Attempt + use<> {
    // Each log draws its own: lines of one number fare differently across logs.
    let root = Key::root(Seed(seed)).child(log);
    move |line, attempt, r| {
        let k = root.at(line).at(u64::from(attempt));
        let draw = |label: &str, m: u64| k.child(label).unit().raw() % m;
        let judgement = match draw("judgement", 20) {
            0 => Judgement::Unexpected,
            1 => Judgement::NotTaken,
            2 => Judgement::Unknown,
            // An expected answer without the values it was to capture: its
            // readers are skipped, and it is their root (K1e-3c-2).
            _ if !r.capture.is_empty() && draw("bare", 6) == 0 => Judgement::Expected(vec![]),
            _ => Judgement::Expected(
                r.capture
                    .iter()
                    .map(|c| Captured {
                        subject: c.subject.clone(),
                        slot: c.slot.clone(),
                        value: line.to_string().into_bytes(),
                    })
                    .collect(),
            ),
        };
        // A refusal's Retry-After: none, below the resend floor, above it,
        // past any deadline (ADR-0054 decision 15).
        let after = match draw("after", 4) {
            0 => None,
            1 => Some(RESEND / 2),
            2 => Some(RESEND * 3 + draw("by", 500)),
            _ => Some(u64::MAX / 4),
        };
        Attempt {
            code: None,
            after,
            sent_after: draw("sent", 300),
            answer_after: (draw("silent", 30) != 0).then(|| draw("answer", 3_000)),
            judgement,
            conduct: Conduct::default(),
        }
    }
}

/// What a run's handlers do, attempt by attempt.
type Script = dyn Fn(u64, u32, &Record) -> Attempt;

/// Every attempt sent at once and answered as expected exactly at its
/// deadline — an observation's past it, unknown there: the plan's own bound's
/// schedule (ADR-0054 K1e-2).
fn at_deadline(header: Header) -> impl Fn(u64, u32, &Record) -> Attempt {
    move |line, _, r| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(ascetic_ddd_command_log::plan::timeout(&header, &r.action)),
        judgement: Judgement::Expected(
            r.capture
                .iter()
                .map(|c| Captured {
                    subject: c.subject.clone(),
                    slot: c.slot.clone(),
                    value: line.to_string().into_bytes(),
                })
                .collect(),
        ),
        conduct: Conduct::default(),
    }
}

fn judgement_json(j: &Judgement) -> &'static str {
    match j {
        Judgement::Expected(_) => "expected",
        Judgement::Unexpected => "unexpected",
        Judgement::NotTaken => "not_taken",
        Judgement::Unknown => "unknown",
    }
}

fn end_json(e: &End) -> Json {
    match e {
        End::Expected => json!("expected"),
        End::Unexpected => json!("unexpected"),
        End::Unknown => json!("unknown"),
        End::Skipped(Skip::Dependency(l)) => json!(["skipped", ["dependency", l]]),
        End::Skipped(Skip::Member(l)) => json!(["skipped", ["member", l]]),
        End::Skipped(Skip::MissingCapture(l)) => json!(["skipped", ["missing_capture", l]]),
    }
}

fn entry_json(e: &Entry) -> Json {
    let critical = match e.critical {
        Some(Critical::Step(l)) => json!(["step", l]),
        Some(Critical::Member(l)) => json!(["member", l]),
        None => Json::Null,
    };
    // A skipped line's critical dependency is not compared: the definition
    // counts every dependency, the machine those met before the skip.
    let critical = if matches!(e.end, End::Skipped(_)) {
        Json::Null
    } else {
        critical
    };
    json!({
        "line": e.line,
        "end": end_json(&e.end),
        "read": e.read,
        "intended": e.intended,
        "released": e.released,
        "dispatched": e.dispatched,
        "sent": e.sent,
        "ended": e.ended,
        "attempts": e.attempts,
        "bound": e.bound,
        "critical": critical,
    })
}

/// What the machine decided in the differential's runs, their journals'
/// digests by journal version and machine revision (ADR-0054 K1e-3): a machine
/// that decides otherwise raises its revision, a journal written otherwise its
/// version. A corpus or a script that changes changes the digest with
/// neither: re-pin it then, as revision 6's MEANINGS was (K1e-3c-2's bare
/// answers re-pinned (2, 1)).
const JOURNALS: &[(u32, u32, &str)] = &[
    (
        1,
        1,
        "5f3f0a6c485c77c6c3c7ca916afda5f0bac9ccd76cd1363400e7a908a58bab91",
    ),
    (
        2,
        1,
        "adc7ab97553a58621e21f77d3c2fcf03763208ea069bb9073133604e4c2aa00e",
    ),
    (
        2,
        2,
        "fd777c4682da7021b139a7758a5e1d0915bb7a9af5535e3325c549f07fe42a4f",
    ),
    (
        3,
        2,
        "dd08d141ef8cef469e04a6a24bfe55d13611a551e4fca30e4e11f1232c5f4cf4",
    ),
    (
        3,
        3,
        "8ece1efca5fed0268ad6d4a4c2ba8821130805cf7538d5bb30210dccd238e34f",
    ),
    (
        4,
        4,
        "1a26d118700766afe7d805b210702f38d9ce41414b7e78a3539c15e66f5bf727",
    ),
    (
        5,
        4,
        "3f95c013e077896ca4f17fb32b7a54dbba0586a1ca35ef35d69f2f3d742f3b15",
    ),
    // Re-pinned once by K2b-7d, the journals unchanged but their header:
    // it names a test's validator now, not the live one, so the digest no
    // longer moves with the validator's revision.
    (
        6,
        4,
        "1166c150f0271b295cf9a639180bdda6426ddb3142a9b6c1af9a5cb1b45ec42b",
    ),
    // Version 7 (decision 19): a never-sent censor's closing report.
    (
        7,
        4,
        "70f34e7ccb12926086d905de269f8fdbc7b303d50d3b94040ddfccadf9cc062b",
    ),
    // Version 8 (decision 20): admission's evidence in the header.
    (
        8,
        4,
        "50954900fa530f47e6d46389a0bfa491af2e055b2174418fd904f9497584ed30",
    ),
    // Machine 5 (decision 21): a poll's grid at its line's planned instant —
    // 16 runs of 3,944 changed below the header, each first at a poll of an
    // observation released after its planned instant (§ Measured K2b-9a).
    (
        8,
        5,
        "890972f02702fb0198cb04ffc05c2839ee08568b2e644dde0ab660d1fbf80956",
    ),
    // Version 9 (decision 21): settled against version 8 run by run — its new
    // fields removed, every line the same; `decorated` equal to `handed`
    // throughout, until a gate stands between them (§ Measured K2b-9b-1).
    // Re-pinned with the corpus (K2b-7e-2b-3a-1): its logs with a call
    // queried, the other logs' draws their own keys'. Again (K2b-7e-4b-2):
    // its capture-pointer mutants, refused, number the barrier logs anew.
    (
        9,
        5,
        "c8d241b45c10ea54dd973c6b8660495dae42095baad8eed4dba59d74e4ff5c6a",
    ),
    // Version 10 (decision 22, K2b-7e-2b-3d-3b-2): admission's memory, which
    // no journal of the corpus carries; settled against version 9 run by run —
    // line 1 the same with its version restored, every line after it the same
    // but the trailer's digest.
    (
        10,
        5,
        "307d736f43406778be0a36a3346056698a40ddc79f198410c27d8778f9d2be5e",
    ),
    // Version 11 (decision 22, K2b-7e-2b-3e-1): the run's samples, none in
    // `sim`'s journals; settled against version 10 run by run — line 1 the
    // same with its version restored, every line after it the same but the
    // trailer's digest.
    (
        11,
        5,
        "399d6c395b1d60a63b86d69d4b818fe246cbae76c7aebd67298bf873ad3b3191",
    ),
    (
        11,
        6,
        "a71b47e842e5b559fb99910d957cc37c1089dcf2b002f733081130d9ed87b60f",
    ),
    (
        12,
        6,
        "2964f6ecb4e6b38808a23e6715063ad7744b750a11b29f34eba86ed30dc772ec",
    ),
    (
        12,
        7,
        "744a3d90c0341c834126b1f778939cb65df4df562b0370def1191b7e1751758a",
    ),
    (
        13,
        7,
        "4df01f39ce6880925addb256ba5c592461a0600ab63522a4f4b215e1b6760125",
    ),
];

/// What the fold decided of the differential's runs, the digest of their
/// verdicts and classes, by journal version, machine revision and fold
/// revision (ADR-0054 K1e-3c-2): a fold that decides otherwise raises its
/// revision.
const CLASSES: &[(u32, u32, u32, &str)] = &[
    (
        2,
        1,
        1,
        "2124597f7d52665afb12cf13b908b35e7ea8908ca31dfba5d3ee07e8bf13935a",
    ),
    (
        2,
        2,
        1,
        "67d4cdacc4d04099c1d62a5dd1d47ace78f6c4f3e4295f7f567201d3f0a5469e",
    ),
    (
        3,
        2,
        2,
        "b4690f124fe6bbb392ec46b476af57a0f43f4e7b0c589e92ea44af817d79be1b",
    ),
    (
        3,
        3,
        3,
        "b4690f124fe6bbb392ec46b476af57a0f43f4e7b0c589e92ea44af817d79be1b",
    ),
    (
        4,
        4,
        4,
        "913215b9afa0c80eb6dea3ab53f603b501fad921c62bfd1066e5cfd7afffec1d",
    ),
    (
        5,
        4,
        5,
        "913215b9afa0c80eb6dea3ab53f603b501fad921c62bfd1066e5cfd7afffec1d",
    ),
    // Version 6 (decision 18): a run's stop, a send's lag; no differential
    // run stops or lags, so their classes are version 5's.
    (
        6,
        4,
        6,
        "913215b9afa0c80eb6dea3ab53f603b501fad921c62bfd1066e5cfd7afffec1d",
    ),
    (
        7,
        4,
        7,
        "913215b9afa0c80eb6dea3ab53f603b501fad921c62bfd1066e5cfd7afffec1d",
    ),
    // Version 8 (decision 20): admission's evidence in the header; the fold
    // reads none of it.
    (
        8,
        4,
        7,
        "913215b9afa0c80eb6dea3ab53f603b501fad921c62bfd1066e5cfd7afffec1d",
    ),
    // Machine 5 (decision 21): a poll's grid at its line's planned instant.
    // Settled run by run against machine 4's journals (§ Measured K2b-9a):
    // five runs' classes moved, each a run whose first changed dispatch is a
    // poll of an observation released after its planned instant.
    (
        8,
        5,
        7,
        "b9b6085d247cc1ae6a17c52f66618294ffc4c4f76223aeb66078486891fa1f92",
    ),
    // Version 9 (decision 21): the run's catch-up, a hand-off's readiness,
    // a found answer's hand-off, a refusal read; the fold reads none of them
    // yet — the same classes. Re-pinned with the corpus (K2b-7e-2b-3a-1):
    // its logs with a call queried, the other logs' draws their own keys'.
    // Again (K2b-7e-4b-2): its capture-pointer mutants, each refused and
    // never run, number the barrier logs after them anew (their index is
    // the corpus's length when made); without the mutants both digests are
    // the last pins', measured.
    (
        9,
        5,
        7,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    // Version 10 (decision 22, K2b-7e-2b-3d-3b-2): admission's memory; the
    // corpus's journals journal no admission, the fold reads none — the same
    // classes.
    (
        10,
        5,
        7,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    // Revision 8 (decision 22, K2b-7e-2b-3d-3b-3): admission's evidence
    // rechecked; the corpus journals none — the same classes.
    (
        10,
        5,
        8,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    // Version 11 (decision 22, K2b-7e-2b-3e-1): the run's samples, which
    // `sim` writes none of and both folds drop — the same classes.
    (
        11,
        5,
        8,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    (
        11,
        6,
        8,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    (
        12,
        6,
        9,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    (
        12,
        7,
        10,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    (
        13,
        7,
        10,
        "c8dd9df07b94987b394344beda3d648f88a492b5d21a98370b9f2f379ac01cc3",
    ),
    // Re-pinned in place, as at FORMAT 4, with FORMAT 5 (ADR-0055): the
    // journals' headers name logs of another byte form; the corpus's
    // `every-halved` logs, a bus probe's interval halved, are gone with the
    // interval; the barrier logs after them numbered anew, their scripts
    // seeded by their names. Every run of a name both corpora hold journals
    // the same events, measured against main's.
    (
        13,
        7,
        11,
        "abf99b60541be93e3242599ef07efa52d2d348f9ec66c62817a1c4aef24c9dbf",
    ),
];

/// The judging differential's runs (ADR-0054 K2b-7e-6b-4): their journals'
/// digest by journal version and machine revision, and their verdicts' and
/// classes' by fold revision too — what the machine and the fold decide
/// when answers are judged after they arrive, pinned as `JOURNALS` and
/// `CLASSES` pin the runs judged at once.
const JUDGED_JOURNALS: &[(u32, u32, &str)] = &[
    (
        12,
        7,
        "1fcb21f3eb882c65d781d02bd8fc43f6295e0cd8a821659d0f09a2b31c60e093",
    ),
    (
        13,
        7,
        "8d386ada7cb64e0d72742203fa76717bbf0c43b9c2cbdf046b1a09d3ce2771cc",
    ),
];
const JUDGED_CLASSES: &[(u32, u32, u32, &str)] = &[
    (
        12,
        7,
        10,
        "2ed94297e5662985dfb1baafee63c41784fe0ad3aac2d3c1e0bc756ac72fc36b",
    ),
    (
        13,
        7,
        10,
        "2ed94297e5662985dfb1baafee63c41784fe0ad3aac2d3c1e0bc756ac72fc36b",
    ),
    (
        13,
        7,
        11,
        "c0badddfaa69eda93140bebcf428ab9cf643e6bd2ba842e18a58f8f6bbc16fd9",
    ),
];

/// The journal written, read back, and told against the run it journals
/// (ADR-0054 K1e-3b): every end and dispatch, every send and answer in the
/// order the machine took them, the bindings of every read, the releases.
/// A run's journal written under `SCHEDULER_JOURNALS_TO` when it is set: a
/// change to the machine or to the journal settled run by run against its
/// parent's journals, not only by the pins' one digest (ADR-0054 decision 21's
/// cut).
#[expect(
    clippy::disallowed_methods,
    reason = "a test's evidence, written on request: the machine reads and writes nothing"
)]
fn dumped(run: &str, bytes: &[u8]) {
    if let Some(dir) = std::env::var_os("SCHEDULER_JOURNALS_TO") {
        let path = std::path::Path::new(&dir).join(format!("{}.jsonl", run.replace('/', "_")));
        std::fs::write(path, bytes).unwrap();
    }
}

fn journal_of(
    name: &str,
    header: journal::Header,
    plan: &Header,
    ran: &Run,
    records: &[Record],
) -> Vec<u8> {
    use journal::Line;
    let mut writer = journal::Writer::new(Vec::new(), header.clone()).unwrap();
    for l in &ran.journal {
        writer.line(l).unwrap();
    }
    let bytes = writer.finish().unwrap().0;
    let reader = journal::Reader::new(std::io::Cursor::new(bytes.clone())).unwrap();
    assert_eq!(reader.header(), &header, "{name}");
    let lines: Vec<Line> = reader.collect::<Result<_, _>>().unwrap();
    assert_eq!(lines, ran.journal, "{name}: read back");
    let mut reads = Vec::new();
    let mut released = BTreeMap::new();
    let mut ends = BTreeMap::new();
    let mut dispatches = Vec::new();
    let mut taken = Vec::new();
    let mut faults = Vec::new();
    let mut seen = Vec::new();
    for l in &lines {
        match l {
            Line::Read(r) => {
                reads.push(r.line);
                // Its action as the log names it; an observation's cause the
                // step its log names, read before it, or itself.
                let record = &records[(r.line - 2) as usize];
                use ascetic_ddd_command_log::record::Action as Act;
                use ascetic_ddd_command_log::record::{Probe, Safety};
                let action = match &record.action {
                    Act::Rest(_) => journal::Action::Rest,
                    Act::Bus(_) => journal::Action::Bus,
                    Act::Observe(o) => match o.probe {
                        Probe::Rest(_) => journal::Action::Poll,
                        Probe::Bus { .. } => journal::Action::Observe,
                    },
                    Act::Host(_) => journal::Action::Host,
                };
                assert_eq!(r.action, action, "{name} line {}", r.line);
                // Its safety from the log's tables, looked up here.
                let safety = match &record.action {
                    Act::Rest(c) => plan
                        .operations
                        .iter()
                        .find(|o| o.name == c.op)
                        .map(|o| o.safety),
                    Act::Host(c) => plan.calls.iter().find(|x| x.name == c.op).map(|x| x.safety),
                    // One attempt, never resent (ADR-0054 decision 25).
                    Act::Bus(_) => Some(Safety::Never),
                    Act::Observe(_) => Some(Safety::Never),
                };
                assert_eq!(Some(r.safety), safety, "{name} line {}: safety", r.line);
                match (&record.action, r.cause) {
                    (ascetic_ddd_command_log::record::Action::Observe(o), Some(c)) => {
                        assert!(c <= r.line, "{name} line {}: a cause read later", r.line);
                        assert_eq!(
                            records[(c - 2) as usize].step,
                            o.cause,
                            "{name} line {}: cause",
                            r.line
                        );
                    }
                    (ascetic_ddd_command_log::record::Action::Observe(_), None) => {
                        panic!("{name} line {}: an observation without its cause", r.line)
                    }
                    (_, cause) => assert_eq!(cause, None, "{name} line {}", r.line),
                }
                let bound: Vec<u64> = r
                    .after
                    .iter()
                    .filter_map(|d| match d {
                        journal::Dep::Step { line, .. } => Some(*line),
                        journal::Dep::Each { .. } => None,
                    })
                    .collect();
                taken.push((r.at, r.line, 0, None));
                released.entry(r.line).or_insert((bound, None));
            }
            Line::Released(r) => {
                let slot = released.get_mut(&r.line).expect("released before read");
                assert!(slot.1.is_none(), "{name}: line {} released twice", r.line);
                slot.1 = Some((r.intended, r.released, r.at));
            }
            Line::Dispatch(d) => dispatches.push((d.at, d.line, d.attempt)),
            Line::Sent(t) => taken.push((t.at, t.line, t.attempt, None)),
            Line::Answer(a) => {
                taken.push((a.at, a.line, a.attempt, Some(a.judged)));
                seen.push((a.line, a.attempt, a.status, a.code.clone(), a.after));
            }
            Line::End(e) => {
                assert!(
                    ends.insert(e.line, e.clone()).is_none(),
                    "{name}: line {} ended twice",
                    e.line
                );
            }
            Line::Fault(f) => {
                if let Some((line, _)) = f.class.struck() {
                    faults.push(line);
                }
            }
            Line::Header(_) | Line::Trailer(_) => panic!("{name}: a header or trailer amid"),
            // `sim` samples nothing (version 11): no sample in its journals.
            Line::Sample(_) => panic!("{name}: a sample in a simulated run's journal"),
        }
    }
    // Reads in line order: the fold's second pass depends on it.
    assert!(reads.windows(2).all(|w| w[0] < w[1]), "{name}: reads");
    assert_eq!(ends.len(), ran.entries.len(), "{name}: ends");
    for e in &ran.entries {
        let j = &ends[&e.line];
        assert!(
            j.at >= e.ended,
            "{name} line {}: decided before its end",
            e.line
        );
        assert_eq!(
            **j,
            journal::Ended {
                at: j.at,
                ..journal_entry(e)
            },
            "{name}"
        );
        let (bound, rel) = &released[&e.line];
        assert_eq!(bound, &e.bound, "{name} line {}: bound", e.line);
        match rel {
            Some((intended, r, _)) => {
                assert_eq!(
                    (*intended, *r),
                    (e.intended, e.released),
                    "{name} line {}",
                    e.line
                )
            }
            None => assert!(
                e.dispatched.is_none(),
                "{name} line {}: dispatched unreleased",
                e.line
            ),
        }
    }
    let ran_dispatches: Vec<_> = ran.dispatches.iter().map(|d| (d.0, d.1, d.2)).collect();
    assert_eq!(dispatches, ran_dispatches, "{name}: dispatches");
    let ran_taken: Vec<_> = ran
        .inputs
        .iter()
        // An arrival is journaled on its answer from journal 12 (K2b-7e-6b-3).
        .filter(|(_, input)| !matches!(input, Input::Arrived { .. }))
        .map(|(at, input)| match input {
            Input::Line { line, .. } => (*at, *line, 0, None),
            Input::Sent { line, attempt, .. } => (*at, *line, *attempt, None),
            Input::Ended {
                line,
                attempt,
                judgement,
                ..
            } => (
                *at,
                *line,
                *attempt,
                Some(match judgement {
                    Judgement::Expected(_) => Judged::Expected,
                    Judgement::Unexpected => Judged::Unexpected,
                    Judgement::NotTaken => Judged::NotTaken,
                    Judgement::Unknown => Judged::Unknown,
                }),
            ),
            Input::Arrived { .. } | Input::Wake => unreachable!("a run keeps no wake"),
        })
        .collect();
    assert_eq!(taken, ran_taken, "{name}: inputs");
    // What came back beside each judgement, as the machine took it.
    let ran_seen: Vec<_> = ran
        .inputs
        .iter()
        .filter_map(|(_, input)| match input {
            Input::Ended {
                line,
                attempt,
                seen,
                ..
            } => Some((
                *line,
                *attempt,
                seen.status,
                seen.code.as_ref().map(journal::Code::from),
                seen.after,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(seen, ran_seen, "{name}: what came back");
    let ran_faults: Vec<u64> = ran
        .entries
        .iter()
        .filter(|e| e.fault)
        .map(|e| e.line)
        .collect();
    let mut sorted = faults.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, ran_faults, "{name}: faults");
    bytes
}

fn journal_entry(e: &Entry) -> journal::Ended {
    let skip = |s: &Skip| match s {
        Skip::Dependency(l) => journal::Skip::Dependency(*l),
        Skip::Member(l) => journal::Skip::Member(*l),
        Skip::MissingCapture(l) => journal::Skip::MissingCapture(*l),
    };
    journal::Ended {
        at: 0,
        line: e.line,
        end: match &e.end {
            End::Expected => journal::End::Expected,
            End::Unexpected => journal::End::Unexpected,
            End::Unknown => journal::End::Unknown,
            End::Skipped(s) => journal::End::Skipped(skip(s)),
        },
        read: e.read,
        ready: e.ready,
        intended: e.intended,
        released: e.released,
        dispatched: e.dispatched,
        sent: e.sent,
        ended: e.ended,
        attempts: e.attempts,
        critical: e.critical.map(|c| match c {
            Critical::Step(l) => journal::Critical::Step(l),
            Critical::Member(l) => journal::Critical::Member(l),
        }),
        bound: e.bound.clone(),
        fault: e.fault,
        wake: e.wake,
    }
}

#[test]
fn the_machine_is_the_scheduler_by_definition() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let script_py = concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/schedule.py");
    let mut child = Command::new("python3")
        .args(["-I", script_py])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3, which the library's gate requires");
    let mut runs = 0;
    let mut journals = <sha2::Sha256 as sha2::Digest>::new();
    let mut classes = <sha2::Sha256 as sha2::Digest>::new();
    // The verdict by definition, beside the scheduler by definition.
    let verdict_py = concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/verdict.py");
    let mut verdicts = Command::new("python3")
        .args(["-I", verdict_py])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3, which the library's gate requires");
    let mut verdicts_in = verdicts.stdin.take().unwrap();
    // The plan's own bound against the machine (ADR-0054 K1e-2): the runs
    // whose every read lies within [at − L, at] (A2), those of them with a
    // reader lagging, and the lines that ended exactly at their worst end.
    let (mut within, mut lagged, mut attained) = (0u64, 0u64, 0u64);
    {
        let mut stdin = child.stdin.take().unwrap();
        let mut cases = Vec::new();
        for (name, records) in fixture::corpus::logs() {
            // The base logs also under timeouts on the window's scale, where
            // the bound's terms turn within a log.
            if name.matches('-').count() == 1 {
                cases.push((
                    format!("{name}/short"),
                    fixture::corpus::short_header(),
                    records.clone(),
                ));
            }
            cases.push((name, fixture::corpus::corpus_header(), records));
        }
        for (name, header, records) in cases {
            let (report, bounds) = run_bounded(header.clone(), &records, &NoHost, 1_000);
            if !report.violations.is_empty() {
                continue;
            }
            let peaks = report.peaks;
            let log = String::from_utf8(bytes(header.clone(), &records)).unwrap();
            let identity = serde_json::from_str::<Json>(log.lines().last().unwrap()).unwrap()
                ["trailer"]["sha256"]
                .as_str()
                .unwrap()
                .to_owned();
            let scripts: Vec<(u64, Box<Script>)> = vec![
                (1, Box::new(script(1, &name))),
                (2, Box::new(script(2, &name))),
                (3, Box::new(script(3, &name))),
                (0, Box::new(at_deadline(header.clone()))),
            ];
            for (seed, s) in scripts {
                let mut table = BTreeMap::new();
                for (i, r) in records.iter().enumerate() {
                    let line = i as u64 + 2;
                    for attempt in 1..=ATTEMPTS {
                        let a = s(line, attempt, r);
                        let captures: Vec<Json> = match &a.judgement {
                            Judgement::Expected(c) => c
                                .iter()
                                .map(|c| {
                                    json!({
                                        "subject": serde_json::to_value(&c.subject).unwrap(),
                                        "slot": c.slot,
                                    })
                                })
                                .collect(),
                            _ => vec![],
                        };
                        table.insert(
                            format!("{line}/{attempt}"),
                            json!({
                                "sent_after": a.sent_after,
                                "answer_after": a.answer_after,
                                "judgement": judgement_json(&a.judgement),
                                "captures": captures,
                                "after": a.after,
                            }),
                        );
                    }
                }
                // A reader that lags on some lines, by up to 2 ms.
                let lag = move |line: u64| {
                    let k = || Key::root(Seed(seed)).child("lag").at(line);
                    if k().unit().raw() % 4 == 0 {
                        k().child("by").unit().raw() % 2_000
                    } else {
                        0
                    }
                };
                for read_ahead in [0u64, W / 2, 1 << 40] {
                    let ran = run_reading(header.clone(), &records, read_ahead, &lag, &s).unwrap();
                    // No step released or ended before it was read.
                    for e in &ran.entries {
                        assert!(
                            e.released >= e.read && e.ended >= e.read,
                            "{name}/{seed}/{read_ahead} line {}: read at {}, released at {}, ended at {}",
                            e.line,
                            e.read,
                            e.released,
                            e.ended
                        );
                    }
                    // The machine keeps the barrier keys the validator counted.
                    assert_eq!(
                        ran.barriers as u64, peaks.barriers,
                        "{name}/{seed}/{read_ahead}: barriers"
                    );
                    let l = header.read_ahead;
                    let at = |line: u64| records[(line - 2) as usize].at;
                    let a2 = read_ahead <= l
                        && ran.entries.iter().all(|e| {
                            e.read.saturating_add(l) >= at(e.line) && e.read <= at(e.line)
                        });
                    if a2 {
                        within += 1;
                        if ran
                            .entries
                            .iter()
                            .any(|e| e.read.saturating_add(read_ahead) > at(e.line))
                        {
                            lagged += 1;
                        }
                        for e in &ran.entries {
                            let [_, intended, end, _, _] = bounds[(e.line - 2) as usize];
                            assert!(
                                e.released <= intended && e.ended <= end,
                                "{name}/{seed}/{read_ahead} line {}: released {} and ended {}, past the bound's {intended} and {end}",
                                e.line,
                                e.released,
                                e.ended
                            );
                            if e.ended == end {
                                attained += 1;
                            }
                        }
                        assert!(
                            ran.held as u64 <= peaks.held && ran.pending as u64 <= peaks.pending,
                            "{name}/{seed}/{read_ahead}: {} held and {} pending past the bound's {} and {}",
                            ran.held,
                            ran.pending,
                            peaks.held,
                            peaks.pending
                        );
                    }
                    assert!(
                        ran.entries.iter().all(|e| e.attempts <= ATTEMPTS),
                        "{name}: more attempts than the table holds"
                    );
                    // Every cell the window let go is freed by the end.
                    assert_eq!(
                        ran.left, ran.kept,
                        "{name}/{seed}/{read_ahead}: cells left behind"
                    );
                    let run_name = format!("{name}/{seed}/{read_ahead}");
                    let journal_header = journal::Header {
                        journal: JOURNAL_VERSION,
                        machine: MACHINE_REVISION,
                        source: "differential".to_owned(),
                        log: identity.clone(),
                        // A test's input, not the machine's: pinned journals do not move
                        // with the validator's revision.
                        validator: "a test's validator".to_owned(),
                        read_ahead,
                        jitter: header.profile.jitter,
                        resend: header.profile.resend,
                        catch_up: header.profile.reserve / 2,
                        namespace: 1,
                        t0: Some(1_763_640_000_000_000),
                        gates: Vec::new(),
                        judging: None,
                        admission: None,
                    };
                    let journal_bytes =
                        journal_of(&run_name, journal_header.clone(), &header, &ran, &records);
                    sha2::Digest::update(&mut journals, &journal_bytes);
                    dumped(&run_name, &journal_bytes);
                    let open = || {
                        journal::Reader::new(std::io::Cursor::new(journal_bytes.clone())).unwrap()
                    };
                    let log_id = Log {
                        sha256: identity.clone(),
                        records: records.len() as u64,
                    };
                    let folded = fold(&journal_header, &log_id, open(), open());
                    let names: Vec<&str> = folded.classes.iter().map(|c| c.name()).collect();
                    sha2::Digest::update(
                        &mut classes,
                        format!("{} {}\n", folded.verdict.name(), names.join(" ")),
                    );
                    let parsed: Vec<Json> = std::str::from_utf8(&journal_bytes)
                        .unwrap()
                        .lines()
                        .map(|l| serde_json::from_str(l).unwrap())
                        .collect();
                    let case = json!({
                        "name": run_name,
                        "log": {"sha256": log_id.sha256, "records": log_id.records},
                        "journal": parsed,
                        "verdict": folded.verdict.name(),
                        "classes": names,
                    });
                    // The definition stops at its first difference: its
                    // reason, not a broken pipe, is the failure.
                    let _ = writeln!(verdicts_in, "{case}");
                    let journal: Vec<Json> = ran.entries.iter().map(entry_json).collect();
                    let line = json!({
                        "name": format!("{name}/{seed}/{read_ahead}"),
                        "log": log,
                        "read_ahead": read_ahead,
                        "reads": ran
                            .entries
                            .iter()
                            .map(|e| (e.line.to_string(), json!(e.read)))
                            .collect::<serde_json::Map<_, _>>(),
                        "script": table,
                        "journal": journal,
                    });
                    // The reference stops at its first difference: its
                    // reason, not a broken pipe, is the failure.
                    if writeln!(stdin, "{line}").is_err() {
                        break;
                    }
                    runs += 1;
                }
            }
        }
    }
    drop(verdicts_in);
    let verdicts_out = verdicts.wait_with_output().unwrap();
    let reached = String::from_utf8_lossy(&verdicts_out.stdout).into_owned();
    eprintln!("{reached}");
    assert!(
        verdicts_out.status.success(),
        "{reached}{}",
        String::from_utf8_lossy(&verdicts_out.stderr)
    );
    let out = child.wait_with_output().unwrap();
    eprintln!("{}", String::from_utf8_lossy(&out.stdout));
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(runs > 500, "{runs} runs");
    let digest: String = sha2::Digest::finalize(journals)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    // What the differential's verdicts reach (the definition counts them).
    for counter in [
        "conditional_doubtful",
        "conditional_transitive",
        "conditional_and_expected",
        "conditional_ended_before_its_dependency",
        "undecided_censor",
        "undecided_cause",
        "undecided_read",
        // Fold 11: a poll read late past J, its probe's answer past the
        // grid's last point (log-4 under the short timeouts).
        "undecided_poll",
        "producer_root",
        "root",
        "consequent",
        "inconclusive",
        "passed",
        "pass",
        "fail",
        "void:undecided",
        // Decision 19: a never-sent censor's closing report, every side of
        // its rule.
        "unsent_root",
        "unsent_unready",
        "unsent_unrefused",
        "unsent_late",
    ] {
        assert!(
            reached.contains(&format!("'{counter}'")),
            "{counter}: {reached}"
        );
    }
    // Decision 17's rule over an answer found past its deadline sees none
    // here: every script takes nothing past it (K2b-7e-6b-2d-1); its twin,
    // `answers_found_past_their_deadline_are_decided_by_their_bracket`, does.
    for counter in ["fired_found", "undecided_found"] {
        assert!(
            !reached.contains(&format!("'{counter}'")),
            "{counter} with no answer taken past its deadline: {reached}"
        );
    }
    // Decision 17's wake rule sees only a wake taken late: with none, it never
    // fires.
    assert!(
        !reached.contains("'fired_wake'"),
        "the wake rule with no wake late: {reached}"
    );
    let classes: String = sha2::Digest::finalize(classes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        CLASSES.last().copied(),
        Some((
            JOURNAL_VERSION,
            MACHINE_REVISION,
            FOLD_REVISION,
            classes.as_str()
        )),
        "the verdicts changed: bump FOLD_REVISION if the fold decides otherwise, and append their digest"
    );
    let revisions: Vec<(u32, u32)> = JOURNALS.iter().map(|m| (m.0, m.1)).collect();
    assert!(revisions.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(
        JOURNALS.last().copied(),
        Some((JOURNAL_VERSION, MACHINE_REVISION, digest.as_str())),
        "the journals changed: bump MACHINE_REVISION if the machine decides otherwise, \
         JOURNAL_VERSION if a journal is written otherwise, and append their digest"
    );
    eprintln!(
        "the bound: {within} runs within A2, {lagged} of them lagging; {attained} lines ended at it"
    );
    assert!(
        within > 0 && lagged > 0 && attained > 0,
        "{within} {lagged} {attained}"
    );
}

/// Every first attempt refused at once — not taken where the operation is
/// resent on it, unknown elsewhere —, every later one expected: resends
/// licensed at their answer's arrival, which a judgement past the deadline
/// less J leaves to end at their due (decision 23's amendment 10).
fn refused(header: Header) -> impl Fn(u64, u32, &Record) -> Attempt {
    move |line, attempt, r| {
        let judgement = if attempt > 1 {
            Judgement::Expected(
                r.capture
                    .iter()
                    .map(|c| Captured {
                        subject: c.subject.clone(),
                        slot: c.slot.clone(),
                        value: line.to_string().into_bytes(),
                    })
                    .collect(),
            )
        } else if ascetic_ddd_command_log::plan::safety(&header, &r.action) == Safety::NotTaken {
            Judgement::NotTaken
        } else {
            Judgement::Unknown
        };
        Attempt {
            code: None,
            after: None,
            sent_after: 0,
            answer_after: Some(10),
            judgement,
            conduct: Conduct::default(),
        }
    }
}

/// One answer in four judged at once, the rest a drawn time after it arrives,
/// up to 2 ms — J is 250 µs, a call's window under the short header 600 µs.
fn judging(seed: u64, log: &str) -> impl Fn(u64, u32) -> u64 + use<> {
    let root = Key::root(Seed(seed)).child(log).child("judging");
    move |line, attempt| {
        let k = root.at(line).at(u64::from(attempt));
        match k.child("none").unit().raw() % 4 {
            0 => 0,
            _ => 1 + k.child("by").unit().raw() % 2_000,
        }
    }
}

/// Decision 23 (K2b-7e-6b-4): the machine against the scheduler by
/// definition with every answer judged a drawn time after it arrives — what
/// it says of the system read at its arrival, what follows from it done at
/// its judgement —, nothing held meanwhile; the fold against the verdict by
/// definition on the same journals; both pinned.
#[test]
fn the_machine_is_the_scheduler_by_definition_while_judging() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    use ascetic_ddd_scheduler::sim::run_judging;

    let spawn = |script: &str| {
        Command::new("python3")
            .args(["-I", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("python3, which the library's gate requires")
    };
    let mut child = spawn(concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/schedule.py"));
    let mut verdicts = spawn(concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/verdict.py"));
    let mut stdin = child.stdin.take().unwrap();
    let mut verdicts_in = verdicts.stdin.take().unwrap();
    let mut journals = <sha2::Sha256 as sha2::Digest>::new();
    let mut classes = <sha2::Sha256 as sha2::Digest>::new();
    let (mut runs, mut late) = (0u64, 0u64);
    // The plan's own bound against runs judged late (ADR-0054 K1e-2): the
    // runs whose every read lies within [at − L, at], and those of them
    // holding more cells, or more steps not ended, than the bound counts.
    let (mut within, mut past_held, mut past_pending) = (0u64, 0u64, 0u64);
    let mut past_end: Option<String> = None;
    let mut cases = Vec::new();
    for (name, records) in fixture::corpus::logs() {
        if name.matches('-').count() == 1 {
            cases.push((
                format!("{name}/short"),
                fixture::corpus::short_header(),
                records.clone(),
            ));
        }
        cases.push((name, fixture::corpus::corpus_header(), records));
    }
    for (name, header, records) in cases {
        let (report, bounds) = run_bounded(header.clone(), &records, &NoHost, 1_000);
        if !report.violations.is_empty() {
            continue;
        }
        let peaks = report.peaks;
        let log = String::from_utf8(bytes(header.clone(), &records)).unwrap();
        let identity =
            serde_json::from_str::<Json>(log.lines().last().unwrap()).unwrap()["trailer"]["sha256"]
                .as_str()
                .unwrap()
                .to_owned();
        let scripts: Vec<(u64, Box<Script>)> = vec![
            (1, Box::new(script(1, &name))),
            (2, Box::new(script(2, &name))),
            (0, Box::new(at_deadline(header.clone()))),
            (4, Box::new(refused(header.clone()))),
        ];
        for (seed, s) in scripts {
            let j = judging(seed, &name);
            let mut table = BTreeMap::new();
            let mut delays = BTreeMap::new();
            for (i, r) in records.iter().enumerate() {
                let line = i as u64 + 2;
                for attempt in 1..=ATTEMPTS {
                    let a = s(line, attempt, r);
                    let captures: Vec<Json> = match &a.judgement {
                        Judgement::Expected(c) => c
                            .iter()
                            .map(|c| {
                                json!({
                                    "subject": serde_json::to_value(&c.subject).unwrap(),
                                    "slot": c.slot,
                                })
                            })
                            .collect(),
                        _ => vec![],
                    };
                    table.insert(
                        format!("{line}/{attempt}"),
                        json!({
                            "sent_after": a.sent_after,
                            "answer_after": a.answer_after,
                            "judgement": judgement_json(&a.judgement),
                            "captures": captures,
                            "after": a.after,
                        }),
                    );
                    delays.insert(format!("{line}/{attempt}"), json!(j(line, attempt)));
                }
            }
            for read_ahead in [0u64, W / 2] {
                let ran =
                    run_judging(header.clone(), &records, read_ahead, &|_| 0, &j, &s).unwrap();
                assert_eq!(
                    ran.left, ran.kept,
                    "{name}/{seed}/{read_ahead}: cells left behind"
                );
                assert!(ran.entries.iter().all(|e| e.attempts <= ATTEMPTS));
                let l = header.read_ahead;
                let at = |line: u64| records[(line - 2) as usize].at;
                if read_ahead <= l
                    && ran
                        .entries
                        .iter()
                        .all(|e| e.read.saturating_add(l) >= at(e.line) && e.read <= at(e.line))
                {
                    within += 1;
                    // An end dated by what decided it is never past the
                    // bound's (decision 23's amendment 10): A1 holds however
                    // long the judgements take.
                    for e in &ran.entries {
                        let [_, intended, end, _, _] = bounds[(e.line - 2) as usize];
                        if (e.released > intended || e.ended > end) && past_end.is_none() {
                            past_end = Some(format!(
                                "{name}/{seed}/{read_ahead} line {}: released {} ended {} ({:?}), the bound's {intended} and {end}",
                                e.line, e.released, e.ended, e.end
                            ));
                        }
                    }
                    // What the machine holds past the bound while it takes
                    // a judgement: counted, owed to the hold lag (§ Owed).
                    past_held += u64::from(ran.held as u64 > peaks.held);
                    past_pending += u64::from(ran.pending as u64 > peaks.pending);
                }
                // An answer judged past its arrival: the runs reach it.
                late += ran
                    .journal
                    .iter()
                    .filter(|l| matches!(l, journal::Line::Answer(a) if a.arrived < a.at))
                    .count() as u64;
                let run_name = format!("{name}/{seed}/{read_ahead}/judged");
                let journal_header = journal::Header {
                    journal: JOURNAL_VERSION,
                    machine: MACHINE_REVISION,
                    source: "differential".to_owned(),
                    log: identity.clone(),
                    validator: "a test's validator".to_owned(),
                    read_ahead,
                    jitter: header.profile.jitter,
                    resend: header.profile.resend,
                    catch_up: header.profile.reserve / 2,
                    namespace: 1,
                    t0: Some(1_763_640_000_000_000),
                    gates: Vec::new(),
                    judging: None,
                    admission: None,
                };
                let journal_bytes =
                    journal_of(&run_name, journal_header.clone(), &header, &ran, &records);
                sha2::Digest::update(&mut journals, &journal_bytes);
                dumped(&run_name, &journal_bytes);
                let open =
                    || journal::Reader::new(std::io::Cursor::new(journal_bytes.clone())).unwrap();
                let log_id = Log {
                    sha256: identity.clone(),
                    records: records.len() as u64,
                };
                let folded = fold(&journal_header, &log_id, open(), open());
                let names: Vec<&str> = folded.classes.iter().map(|c| c.name()).collect();
                sha2::Digest::update(
                    &mut classes,
                    format!("{} {}\n", folded.verdict.name(), names.join(" ")),
                );
                let parsed: Vec<Json> = std::str::from_utf8(&journal_bytes)
                    .unwrap()
                    .lines()
                    .map(|l| serde_json::from_str(l).unwrap())
                    .collect();
                let case = json!({
                    "name": run_name,
                    "log": {"sha256": log_id.sha256, "records": log_id.records},
                    "journal": parsed,
                    "verdict": folded.verdict.name(),
                    "classes": names,
                });
                let _ = writeln!(verdicts_in, "{case}");
                let entries: Vec<Json> = ran.entries.iter().map(entry_json).collect();
                let line = json!({
                    "name": run_name,
                    "log": log,
                    "read_ahead": read_ahead,
                    "reads": ran
                        .entries
                        .iter()
                        .map(|e| (e.line.to_string(), json!(e.read)))
                        .collect::<serde_json::Map<_, _>>(),
                    "script": table,
                    "judging": delays,
                    "journal": entries,
                });
                // The definition stops at its first difference: its
                // reason, not a broken pipe, is the failure.
                if writeln!(stdin, "{line}").is_err() {
                    break;
                }
                runs += 1;
            }
        }
    }
    drop(stdin);
    drop(verdicts_in);
    let verdicts_out = verdicts.wait_with_output().unwrap();
    let reached = String::from_utf8_lossy(&verdicts_out.stdout).into_owned();
    eprintln!("{reached}");
    assert!(
        verdicts_out.status.success(),
        "{reached}{}",
        String::from_utf8_lossy(&verdicts_out.stderr)
    );
    let out = child.wait_with_output().unwrap();
    eprintln!("{}", String::from_utf8_lossy(&out.stdout));
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        runs > 300 && late > 1_000,
        "{runs} runs, {late} answers judged late"
    );
    eprintln!(
        "judged against the plan's bound: {within} runs within A2, {past_held} holding more than it counts, \
         {past_pending} with more not ended"
    );
    assert!(within > 1_000, "{within} runs within A2");
    assert_eq!(past_end, None, "a line released or ended past the bound");
    let hex = |d: sha2::digest::Output<sha2::Sha256>| -> String {
        d.iter().map(|b| format!("{b:02x}")).collect()
    };
    let (journals, classes) = (
        hex(sha2::Digest::finalize(journals)),
        hex(sha2::Digest::finalize(classes)),
    );
    eprintln!("judged: journals {journals}, classes {classes}");
    assert_eq!(
        JUDGED_CLASSES.last().copied(),
        Some((
            JOURNAL_VERSION,
            MACHINE_REVISION,
            FOLD_REVISION,
            classes.as_str()
        )),
        "the verdicts of runs judged late changed: bump FOLD_REVISION if the fold decides otherwise, and append their digest"
    );
    assert_eq!(
        JUDGED_JOURNALS.last().copied(),
        Some((JOURNAL_VERSION, MACHINE_REVISION, journals.as_str())),
        "the journals of runs judged late changed: bump MACHINE_REVISION if the machine decides otherwise, \
         JOURNAL_VERSION if a journal is written otherwise, and append their digest"
    );
}

/// Decision 16: the machine's wakes taken late, as a real timer's slack takes
/// them (A3 broken on purpose). A resend or a poll taken too late to leave ends
/// the step as it stands; the fold never finds such a journal incoherent, and
/// counts what the late wake made undecided — the definition agreeing, and
/// reaching both rules.
#[test]
fn late_wakes_are_the_harness_s_lateness() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    use ascetic_ddd_scheduler::verdict::{Verdict, Void};

    let verdict_py = concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/verdict.py");
    let mut verdicts = Command::new("python3")
        .args(["-I", verdict_py])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3, which the library's gate requires");
    let mut verdicts_in = verdicts.stdin.take().unwrap();
    let mut runs = 0;
    // Deadlines a few answers long, answers fast, refusals and unknowns
    // common: resends and polls fall due near their deadlines, where a late
    // wake decides.
    let mut header = fixture::corpus::corpus_header();
    for o in &mut header.operations {
        o.timeout = 2_000;
    }
    for c in &mut header.channels {
        c.publish = c.publish.map(|_| 2_000);
    }
    for c in &mut header.calls {
        c.timeout = 2_000;
    }
    let quick = |seed: u64, log: &str| {
        let root = Key::root(Seed(seed)).child("quick").child(log);
        move |line: u64, attempt: u32, r: &Record| {
            let k = root.at(line).at(u64::from(attempt));
            let draw = |label: &str, m: u64| k.child(label).unit().raw() % m;
            let judgement = match draw("judgement", 4) {
                0 => Judgement::NotTaken,
                1 => Judgement::Unknown,
                _ => Judgement::Expected(
                    r.capture
                        .iter()
                        .map(|c| Captured {
                            subject: c.subject.clone(),
                            slot: c.slot.clone(),
                            value: line.to_string().into_bytes(),
                        })
                        .collect(),
                ),
            };
            Attempt {
                code: None,
                after: None,
                sent_after: draw("sent", 50),
                answer_after: Some(draw("answer", 300)),
                judgement,
                conduct: Conduct::default(),
            }
        }
    };
    for (name, records) in fixture::corpus::logs() {
        let (report, _) = run_bounded(header.clone(), &records, &NoHost, 1_000);
        if !report.violations.is_empty() {
            continue;
        }
        let j = header.profile.jitter;
        for seed in 1..=2u64 {
            let lags = Key::root(Seed(seed)).child("late").child(&name);
            let wake_lag = move |w: u64| {
                [0, 1, j, j + 1, 3 * j + 7, 1_000, 1_700][(lags.at(w).unit().raw() % 7) as usize]
            };
            let ran = run_waking_late(
                header.clone(),
                &records,
                1_000,
                &|_| 0,
                &wake_lag,
                &quick(seed, &name),
            )
            .unwrap();
            let log = String::from_utf8(bytes(header.clone(), &records)).unwrap();
            let identity = serde_json::from_str::<Json>(log.lines().last().unwrap()).unwrap()
                ["trailer"]["sha256"]
                .as_str()
                .unwrap()
                .to_owned();
            let journal_header = journal::Header {
                journal: JOURNAL_VERSION,
                machine: MACHINE_REVISION,
                source: "late wakes".to_owned(),
                log: identity.clone(),
                // A test's input, not the machine's: pinned journals do not move
                // with the validator's revision.
                validator: "a test's validator".to_owned(),
                read_ahead: 1_000,
                jitter: j,
                resend: header.profile.resend,
                catch_up: header.profile.reserve / 2,
                namespace: 1,
                t0: Some(1_763_640_000_000_000),
                gates: Vec::new(),
                judging: None,
                admission: None,
            };
            let mut w = journal::Writer::new(Vec::new(), journal_header.clone()).unwrap();
            for l in &ran.journal {
                w.line(l).unwrap();
            }
            let bytes = w.finish().unwrap().0;
            dumped(&format!("late/{j}/{}", journal_header.log), &bytes);
            let open = || journal::Reader::new(std::io::Cursor::new(bytes.clone())).unwrap();
            let log_id = Log {
                sha256: identity,
                records: records.len() as u64,
            };
            let folded = fold(&journal_header, &log_id, open(), open());
            assert!(
                !matches!(
                    folded.verdict,
                    Verdict::Void(Void::Incoherent { .. } | Void::Fault { .. })
                ),
                "{name}/{seed}: {:?}",
                folded.verdict
            );
            let parsed: Vec<Json> = std::str::from_utf8(&bytes)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let names: Vec<&str> = folded.classes.iter().map(|c| c.name()).collect();
            let case = json!({
                "name": format!("{name}/{seed}"),
                "log": {"sha256": log_id.sha256, "records": log_id.records},
                "journal": parsed,
                "verdict": folded.verdict.name(),
                "classes": names,
            });
            let _ = writeln!(verdicts_in, "{case}");
            runs += 1;
        }
    }
    drop(verdicts_in);
    let out = verdicts.wait_with_output().unwrap();
    let reached = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        out.status.success(),
        "{reached}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(runs > 100, "{runs} runs");
    assert!(reached.contains("'undecided_wake'"), "{reached}");
    eprintln!("{reached}");
}

/// K2b-7e-6b-2d-1: decision 17's rule over an answer found past its deadline,
/// the fold against its definition — the corpus's answers taken past their
/// deadline as each attempt's carrier's drawn conduct says: no look but the
/// hand-off, an earlier look before the deadline or past it, a closing look
/// on time or begun late by up to three jitters. Every cell of the rule
/// reached — known absent before the deadline or not, found within J of that
/// or not —, and both of the definition's counters; the pinned corpus,
/// taking nothing past a deadline, reaches neither (above).
#[test]
fn answers_found_past_their_deadline_are_decided_by_their_bracket() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    use ascetic_ddd_scheduler::verdict::{Verdict, Void};

    let verdict_py = concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/verdict.py");
    let mut verdicts = Command::new("python3")
        .args(["-I", verdict_py])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3, which the library's gate requires");
    let mut verdicts_in = verdicts.stdin.take().unwrap();
    let mut runs = 0;
    let mut cells = [[0u64; 2]; 2];
    // Deadlines a few answers long: the script's answers, up to 3 ms after
    // their bytes leave, often come past them.
    let mut header = fixture::corpus::corpus_header();
    for o in &mut header.operations {
        o.timeout = 2_000;
    }
    for c in &mut header.channels {
        c.publish = c.publish.map(|_| 2_000);
    }
    for c in &mut header.calls {
        c.timeout = 2_000;
    }
    let j = header.profile.jitter;
    for (name, records) in fixture::corpus::logs() {
        let (report, _) = run_bounded(header.clone(), &records, &NoHost, 1_000);
        if !report.violations.is_empty() {
            continue;
        }
        for seed in 1..=2u64 {
            let base = script(seed, &name);
            let root = Key::root(Seed(seed)).child("conduct").child(&name);
            let s = move |line: u64, attempt: u32, r: &Record| Attempt {
                conduct: conduct(&root.at(line).at(u64::from(attempt)), j),
                ..base(line, attempt, r)
            };
            let ran = run_reading(header.clone(), &records, 1_000, &|_| 0, &s).unwrap();
            for l in &ran.journal {
                if let journal::Line::Answer(a) = l
                    && let Some(f) = a.found
                {
                    let before = f.absent < f.deadline;
                    let wide = a.at.saturating_sub(f.absent) > j;
                    cells[usize::from(before)][usize::from(wide)] += 1;
                }
            }
            let log = String::from_utf8(bytes(header.clone(), &records)).unwrap();
            let identity = serde_json::from_str::<Json>(log.lines().last().unwrap()).unwrap()
                ["trailer"]["sha256"]
                .as_str()
                .unwrap()
                .to_owned();
            let journal_header = journal::Header {
                journal: JOURNAL_VERSION,
                machine: MACHINE_REVISION,
                source: "answers found past their deadline".to_owned(),
                log: identity.clone(),
                // A test's input, not the machine's: pinned journals do not move
                // with the validator's revision.
                validator: "a test's validator".to_owned(),
                read_ahead: 1_000,
                jitter: j,
                resend: header.profile.resend,
                catch_up: header.profile.reserve / 2,
                namespace: 1,
                t0: Some(1_763_640_000_000_000),
                gates: Vec::new(),
                judging: None,
                admission: None,
            };
            let mut w = journal::Writer::new(Vec::new(), journal_header.clone()).unwrap();
            for l in &ran.journal {
                w.line(l).unwrap();
            }
            let bytes = w.finish().unwrap().0;
            dumped(&format!("found/{j}/{}", journal_header.log), &bytes);
            let open = || journal::Reader::new(std::io::Cursor::new(bytes.clone())).unwrap();
            let log_id = Log {
                sha256: identity,
                records: records.len() as u64,
            };
            let folded = fold(&journal_header, &log_id, open(), open());
            assert!(
                !matches!(
                    folded.verdict,
                    Verdict::Void(Void::Incoherent { .. } | Void::Fault { .. })
                ),
                "{name}/{seed}: {:?}",
                folded.verdict
            );
            let parsed: Vec<Json> = std::str::from_utf8(&bytes)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let names: Vec<&str> = folded.classes.iter().map(|c| c.name()).collect();
            let case = json!({
                "name": format!("{name}/{seed}"),
                "log": {"sha256": log_id.sha256, "records": log_id.records},
                "journal": parsed,
                "verdict": folded.verdict.name(),
                "classes": names,
            });
            let _ = writeln!(verdicts_in, "{case}");
            runs += 1;
        }
    }
    drop(verdicts_in);
    let out = verdicts.wait_with_output().unwrap();
    let reached = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        out.status.success(),
        "{reached}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(runs > 100, "{runs} runs");
    for counter in ["fired_found", "undecided_found"] {
        assert!(
            reached.contains(&format!("'{counter}'")),
            "{counter}: {reached}"
        );
    }
    assert!(
        cells.iter().flatten().all(|&n| n > 0),
        "the rule's cells, [before the deadline][found past J of it]: {cells:?}"
    );
    eprintln!("{reached}\nthe rule's cells, [before the deadline][found past J of it]: {cells:?}");
}

/// One attempt's carrier's conduct past its deadline, drawn by `k`, its jitter
/// `j` — as `load-run`'s shell differentials draw it: half take nothing past
/// the deadline; the rest a closing look due at D + 1 and an earlier look due
/// at D − J/2 or none, each begun late by up to three jitters.
fn conduct(k: &Key, j: u64) -> Conduct {
    let draw = |label: &str, m: u64| k.child(label).unit().raw() % m;
    if draw("takes", 2) == 0 {
        return Conduct::default();
    }
    let late = |label: &str| [0, 1, j / 2, j, j + 1, 3 * j][draw(label, 6) as usize];
    let signed = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    let looked = (draw("looks", 3) != 0).then(|| signed(late("looked late")) - signed(j / 2));
    let closing = 1 + late("closing late") + looked.map_or(0, |l| l.max(0).unsigned_abs());
    Conduct {
        looked,
        closing,
        decorated: draw("decorated", 2) == 0,
    }
}

/// Answers judged up to `most` after they arrive, a quarter at once.
fn judging_within(seed: u64, log: &str, most: u64) -> impl Fn(u64, u32) -> u64 + use<> {
    let root = Key::root(Seed(seed)).child(log).child("judging within");
    move |line, attempt| {
        let k = root.at(line).at(u64::from(attempt));
        match k.child("none").unit().raw() % 4 {
            0 => 0,
            _ => 1 + k.child("by").unit().raw() % most.max(1),
        }
    }
}

/// Decision 23's amendment 11 (ADR-0054 K2b-7e-6b-5c): over the corpus and
/// the stands, a run reading θ less far ahead than its header, its answers
/// judged up to θ after they arrive, holds at every read no more than the
/// plan's bound counts there — cells and steps not ended —, its reads within
/// [at − L_run, at]; the same judging with no slack, the run reading as far
/// ahead as its header, holds more somewhere, cells and steps not ended
/// each: the slack is what allows the taking lag.
#[test]
fn the_read_ahead_s_slack_allows_the_taking_lag() {
    use ascetic_ddd_scheduler::sim::run_judging;

    let mut cases = Vec::new();
    for (name, records) in fixture::corpus::logs() {
        if name.matches('-').count() == 1 {
            cases.push((
                format!("{name}/short"),
                fixture::corpus::short_header(),
                records.clone(),
            ));
        }
        cases.push((name, fixture::corpus::corpus_header(), records));
    }
    let (mut within, mut reads) = (0u64, 0u64);
    let (mut past_held, mut past_pending) = (0u64, 0u64);
    for (name, header, records) in cases {
        let (report, bounds) = run_bounded(header.clone(), &records, &NoHost, 1_000);
        if !report.violations.is_empty() {
            continue;
        }
        let l = header.read_ahead;
        let at = |line: u64| records[(line - 2) as usize].at;
        let scripts: Vec<(u64, Box<Script>)> = vec![
            (1, Box::new(script(1, &name))),
            (2, Box::new(script(2, &name))),
            (0, Box::new(at_deadline(header.clone()))),
            (4, Box::new(refused(header.clone()))),
        ];
        for (seed, s) in scripts {
            for theta in [l / 2, l] {
                let j = judging_within(seed, &name, theta);
                let ran = run_judging(header.clone(), &records, l - theta, &|_| 0, &j, &s).unwrap();
                if ran
                    .entries
                    .iter()
                    .all(|e| e.read.saturating_add(l - theta) >= at(e.line) && e.read <= at(e.line))
                {
                    within += 1;
                    // Cells are made only at reads: the reads' counts reach
                    // the run's peak.
                    assert_eq!(
                        ran.reads.iter().map(|r| r.1).max().unwrap_or(0),
                        ran.held,
                        "{name}/{seed}/θ {theta}: the reads' cells and the run's peak"
                    );
                    for &(line, held, pending) in &ran.reads {
                        let [_, _, _, h, p] = bounds[(line - 2) as usize];
                        assert!(
                            held as u64 <= h && pending as u64 <= p,
                            "{name}/{seed}/θ {theta}, line {line}: {held} held, {pending} not ended, \
                             the bound's {h} and {p}"
                        );
                        reads += 1;
                    }
                }
                // No slack: the witness.
                let tight = run_judging(header.clone(), &records, l, &|_| 0, &j, &s).unwrap();
                let over = |pick: fn(&(u64, usize, usize)) -> usize, of: usize| {
                    tight
                        .reads
                        .iter()
                        .any(|r| pick(r) as u64 > bounds[(r.0 - 2) as usize][of])
                };
                past_held += u64::from(over(|r| r.1, 3));
                past_pending += u64::from(over(|r| r.2, 4));
            }
        }
    }
    eprintln!(
        "the taking lag within the slack: {within} runs, {reads} reads within the bound; with no \
         slack {past_held} runs held more, {past_pending} had more not ended"
    );
    // 3,096 runs and 19,136 reads when measured (K2b-7e-6b-5c): a stratum
    // gone thin fails, not passes.
    assert!(
        within >= 3_000 && reads >= 18_000,
        "{within} runs, {reads} reads"
    );
    assert!(
        past_held > 0 && past_pending > 0,
        "no run with no slack holds more: {past_held} and {past_pending}"
    );
}
