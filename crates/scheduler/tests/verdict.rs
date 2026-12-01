//! The verdict (ADR-0047 decision 14, K1e-3c-2): golden runs, each with its
//! classes and verdict written by hand; the fold against the verdict by
//! definition (`vectors/verdict.py`) on every golden and every twin; twins of
//! broken evidence, each journal resealed so that only the fold can refuse it.

// The command log's fixture reads its corpus's directory; the lint gate refuses
// files to the machine, not to its tests (ADR-0047 K1e-3).
#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

mod admission;

use std::io::{Cursor, Write as _};
use std::process::{Command, Stdio};
use std::sync::Arc;

use ascetic_ddd_command_log::record::{Dep, Header, On, Record, Safety, StepId};
use ascetic_ddd_scheduler::journal::{self, Ended, JOURNAL_VERSION, Line, Reader, Writer};
use ascetic_ddd_scheduler::machine::{Input, Judgement, MACHINE_REVISION, Machine, Output};
use ascetic_ddd_scheduler::sim::{Attempt, Conduct, run_waking_late};
use ascetic_ddd_scheduler::verdict::{Class, FOLD_REVISION, Folded, Log, Verdict, Void, fold};
use fixture::*;

const J: u64 = 200;

fn header_j() -> Header {
    let mut h = header();
    h.profile.jitter = J;
    h
}

fn log_of(header: &Header, records: &[Record]) -> Log {
    let text = String::from_utf8(bytes(header.clone(), records)).unwrap();
    let trailer: serde_json::Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    Log {
        sha256: trailer["trailer"]["sha256"].as_str().unwrap().to_owned(),
        records: records.len() as u64,
    }
}

fn journal_header(header: &Header, log: &Log) -> journal::Header {
    journal::Header {
        journal: JOURNAL_VERSION,
        machine: MACHINE_REVISION,
        source: "verdict".to_owned(),
        log: log.sha256.clone(),
        // A test's input, not the machine's: pinned journals do not move
        // with the validator's revision.
        validator: "a test's validator".to_owned(),
        read_ahead: header.read_ahead,
        jitter: header.profile.jitter,
        resend: header.profile.resend,
        catch_up: header.profile.reserve / 2,
        namespace: 1,
        t0: Some(1_763_640_000_000_000),
        gates: Vec::new(),
        judging: None,
        admission: None,
    }
}

fn write(header: &journal::Header, lines: &[Line]) -> Vec<u8> {
    let mut w = Writer::new(Vec::new(), header.clone()).unwrap();
    for l in lines {
        w.line(l).unwrap();
    }
    w.finish().unwrap().0
}

/// The fold of a journal's bytes, read once for each pass.
fn fold_bytes(bytes: &[u8], log: &Log) -> Folded {
    let open = || Reader::new(Cursor::new(bytes.to_vec())).unwrap();
    let header = open().header().clone();
    fold(&header, log, open(), open())
}

fn verdict_name(v: &Verdict) -> &'static str {
    v.name()
}

/// The case the verdict by definition reads.
fn case(name: &str, bytes: &[u8], log: &Log, folded: &Folded) -> serde_json::Value {
    let lines: Vec<serde_json::Value> = std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // The run's stop, by its class's name (decision 18): the definition must
    // name the same.
    let stop = match &folded.verdict {
        Verdict::Void(Void::Fault { class }) if class.stops() => {
            match serde_json::to_value(class).unwrap() {
                serde_json::Value::String(s) => Some(s),
                serde_json::Value::Object(o) => o.keys().next().cloned(),
                other => panic!("a class written as {other}"),
            }
        }
        _ => None,
    };
    // Admission's evidence refused (K2b-7e-2b-3d-3b-3): by its rule's code,
    // which the definition must name the same.
    let why = match &folded.verdict {
        Verdict::Void(Void::Incoherent { line: 0, why }) if why.starts_with("admission_") => {
            Some(*why)
        }
        _ => None,
    };
    serde_json::json!({
        "name": name,
        "log": {"sha256": log.sha256, "records": log.records},
        "journal": lines,
        "verdict": verdict_name(&folded.verdict),
        "classes": folded.classes.iter().map(|c| c.name()).collect::<Vec<_>>(),
        "stop": stop,
        "why": why,
    })
}

/// The verdict by definition over `cases`: what it reached.
fn by_definition(cases: &[serde_json::Value]) -> String {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/verdict.py");
    let mut child = Command::new("python3")
        .args(["-I", script])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3, which the library's gate requires");
    {
        let mut stdin = child.stdin.take().unwrap();
        for c in cases {
            if writeln!(stdin, "{c}").is_err() {
                break;
            }
        }
    }
    let out = child.wait_with_output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        out.status.success(),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    text
}

fn answer(sent_after: u64, answer_after: Option<u64>, judgement: Judgement) -> Attempt {
    Attempt {
        code: None,
        after: None,
        sent_after,
        answer_after,
        judgement,
        conduct: Conduct::default(),
    }
}

fn expected() -> Attempt {
    answer(0, Some(100), Judgement::Expected(vec![]))
}

fn watched(g: u64, at: u64, cause: &StepId, timeout: u64) -> Record {
    observe(
        after(step(id("device", g, "watched", 0), at), cause, On::Sent),
        0,
        timeout,
    )
}

/// A golden run: its log, a script by line and attempt, a lag by line, the
/// lateness of the machine's wakes by the instant each was due.
struct Golden {
    name: &'static str,
    header: Header,
    records: Vec<Record>,
    script: Box<dyn Fn(u64, u32) -> Attempt>,
    lag: Box<dyn Fn(u64) -> u64>,
    wake_lag: Box<dyn Fn(u64) -> u64>,
    classes: Vec<Class>,
    verdict: &'static str,
}

fn goldens() -> Vec<Golden> {
    use Class::*;
    let mut out = Vec::new();
    let mut add =
        |name, header, records, script: Box<dyn Fn(u64, u32) -> Attempt>, classes, verdict| {
            out.push(Golden {
                name,
                header,
                records,
                script,
                lag: Box::new(|_| 0),
                wake_lag: Box::new(|_| 0),
                classes,
                verdict,
            })
        };
    // Every step as expected.
    add(
        "clean",
        header_j(),
        vec![call("read", 1, 0, 0, 0), call("read", 2, 0, 100, 0)],
        Box::new(|_, _| expected()),
        vec![Passed, Passed],
        "pass",
    );
    // A failure, and the steps it skipped, counted once.
    let a = call("update", 1, 0, 0, 0);
    let b = after(call("read", 1, 0, 100, 0), &a.step, On::Expected);
    let c = after(call("read", 2, 0, 200, 0), &b.step, On::Expected);
    add(
        "root_and_skips",
        header_j(),
        vec![a, b, c],
        Box::new(|line, _| {
            if line == 2 {
                answer(0, Some(50), Judgement::Unexpected)
            } else {
                expected()
            }
        }),
        vec![Root, Consequent, Consequent],
        "fail",
    );
    // Doubt three levels deep: sent on an unknown, expected on that, settled
    // on that.
    let a = call("update", 1, 0, 0, 0);
    let b = after(call("read", 1, 0, 100, 0), &a.step, On::Sent);
    let c = after(call("read", 2, 0, 200, 0), &b.step, On::Expected);
    let d = after(call("read", 3, 0, 300, 0), &c.step, On::Settled);
    add(
        "three_levels_of_doubt",
        header_j(),
        vec![a, b, c, d],
        Box::new(|line, _| {
            if line == 2 {
                answer(0, Some(50), Judgement::Unknown)
            } else {
                expected()
            }
        }),
        vec![Root, Inconclusive, Inconclusive, Inconclusive],
        "fail",
    );
    // A dependent awaiting only the send ends long before its dependency,
    // which never answers.
    let a = call("update", 1, 0, 0, 0);
    let b = after(call("read", 1, 0, 100, 0), &a.step, On::Sent);
    add(
        "dependent_ends_first",
        header_j(),
        vec![a, b],
        Box::new(|line, _| {
            if line == 2 {
                answer(0, None, Judgement::Unknown)
            } else {
                expected()
            }
        }),
        vec![Root, Inconclusive],
        "fail",
    );
    // An observation asserts its cause's effect: its cause refused, it is in
    // doubt, though it awaited only the send (decision 6 amended).
    let p = call("update", 1, 0, 0, 0);
    let o = watched(1, 100, &p.step, TIMEOUT);
    add(
        "failed_cause_observed",
        header_j(),
        vec![p, o],
        Box::new(|line, _| {
            if line == 2 {
                answer(0, Some(50), Judgement::Unexpected)
            } else {
                expected()
            }
        }),
        vec![Root, Inconclusive],
        "fail",
    );
    // A producer answered without the value a later reader sends: the
    // producer is the root.
    let p = captures_etag(call("update", 1, 0, 0, 0), 1);
    let mut r = after(call("read", 1, 0, 100, 0), &p.step, On::Expected);
    r.action = read_etag("read", 1, &p.step);
    add(
        "producer_without_its_value",
        header_j(),
        vec![p, r],
        Box::new(|_, _| expected()),
        vec![Root, Consequent],
        "fail",
    );
    // A retry whose bytes never left: the harness ate the deadline.
    let mut h = header_j();
    for o in &mut h.operations {
        o.safety = Safety::Idempotent;
    }
    add(
        "retry_never_sent",
        h,
        vec![call("read", 1, 0, 0, 0)],
        Box::new(|_, attempt| {
            if attempt == 1 {
                answer(0, Some(10), Judgement::Unknown)
            } else {
                answer(2 * TIMEOUT, Some(10), Judgement::Expected(vec![]))
            }
        }),
        vec![Undecided],
        "void:undecided",
    );
    // A certified refusal resent, after the floor, and then expected.
    let mut resent = header_j();
    for o in &mut resent.operations {
        o.safety = Safety::NotTaken;
        o.not_run = vec!["service.unavailable".into()];
    }
    add(
        "refusal_resent",
        resent,
        vec![call("read", 1, 0, 0, 0)],
        Box::new(|_, attempt| {
            if attempt == 1 {
                answer(0, Some(10), Judgement::NotTaken)
            } else {
                expected()
            }
        }),
        vec![Passed],
        "pass",
    );
    // A poll whose last poll never left: the harness ate the deadline, as for
    // a call (ADR-0047 K2a-5b; fold revision 1 counted it a root).
    add(
        "last_poll_never_sent",
        header_j(),
        vec![polling(1, 0, 0, 1_000, 10_000)],
        Box::new(|_, attempt| {
            if attempt == 1 {
                answer(0, Some(10), Judgement::Unexpected)
            } else {
                answer(20_000, Some(10), Judgement::Expected(vec![]))
            }
        }),
        vec![Undecided],
        "void:undecided",
    );
    // A barrier settled and a step sent: one member unknown makes the holder
    // doubtful.
    let x = call("update", 3, 0, 50, 0);
    let mut holder = after(step(id("device", 4, "report", 0), 200), &x.step, On::Sent);
    holder.after.insert(
        0,
        Dep::Each {
            kind: "device".into(),
            scope: subject("device", 1).scope,
            label: "read".into(),
            n: 0,
            on: On::Settled,
            count: None,
        },
    );
    add(
        "barrier_and_step",
        header_j(),
        vec![
            call("read", 1, 0, 0, 0),
            call("read", 2, 0, 10, 0),
            x,
            holder,
        ],
        Box::new(|line, _| {
            if line == 3 {
                answer(0, Some(50), Judgement::Unknown)
            } else {
                expected()
            }
        }),
        vec![Passed, Root, Passed, Inconclusive],
        "fail",
    );
    // An observation's cause sent 1,000 µs past its intended start, the
    // observation unknown (decision 17): late by the stand's send — its
    // connect and write — the system's, a root; late by the harness — its
    // release wake taken late — undecided.
    let c = call("update", 1, 0, 0, 0);
    let o = watched(1, 100, &c.step, 2_000);
    add(
        "late_cause_by_the_stand",
        header_j(),
        vec![c.clone(), o.clone()],
        Box::new(|line, _| {
            if line == 2 {
                answer(1_000, Some(100), Judgement::Expected(vec![]))
            } else {
                answer(0, None, Judgement::Unknown)
            }
        }),
        vec![Passed, Root],
        "fail",
    );
    // A call the stand was slow to take — its write 1,000 µs — then silent:
    // censored, the system's (decision 17), as long as its source's thread
    // did not keep the write waiting (decision 18: `lag`).
    add(
        "censored_written_slowly",
        header_j(),
        vec![call("read", 1, 0, 0, 0)],
        Box::new(|_, _| answer(1_000, None, Judgement::Unknown)),
        vec![Root],
        "fail",
    );
    // An observation read past its cause's window: released at its deadline
    // though intended before it.
    let c = call("update", 1, 0, 0, 0);
    let o = watched(1, 100, &c.step, 1_000);
    out.push(Golden {
        name: "read_past_the_deadline",
        header: header_j(),
        records: vec![c, o],
        script: Box::new(|_, _| expected()),
        lag: Box::new(|line| if line == 3 { 5_000 } else { 0 }),
        wake_lag: Box::new(|_| 0),
        classes: vec![Passed, Undecided],
        verdict: "void:undecided",
    });
    // Planned at 1,000 and read ahead: its release is a wake of its own,
    // taken 1,000 µs late (a step released at its read is dispatched in that
    // step, with no wake to take late).
    let lc = call("update", 1, 0, 1_000, 0);
    let lo = watched(1, 1_100, &lc.step, 2_000);
    out.push(Golden {
        name: "late_cause",
        header: header_j(),
        records: vec![lc, lo],
        script: Box::new(|line, _| {
            if line == 2 {
                answer(0, Some(100), Judgement::Expected(vec![]))
            } else {
                answer(0, None, Judgement::Unknown)
            }
        }),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|w| if w == 1_000 { 1_000 } else { 0 }),
        classes: vec![Passed, Undecided],
        verdict: "void:undecided",
    });
    // Decision 16: a poll sent on time, its next poll (due at 1,000) taken
    // 1 µs past the observation's deadline (2,500): whatever its lateness,
    // the harness ate the step's last poll.
    out.push(Golden {
        name: "poll_taken_late",
        header: header_j(),
        records: vec![polling(1, 0, 0, 1_000, 2_500)],
        script: Box::new(|_, _| answer(0, Some(10), Judgement::Unexpected)),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|w| if w == 1_000 { 1_501 } else { 0 }),
        classes: vec![Undecided],
        verdict: "void:undecided",
    });
    // Decision 17: a poll's next due at 2,499, its deadline 2,500, taken 1 µs
    // late — at its deadline: the harness ate it; untaken, the poll's
    // unsatisfied end at its deadline is the system's.
    for (name, every, lag, class, verdict) in [
        (
            "poll_wake_at_its_deadline",
            2_499,
            1,
            Undecided,
            "void:undecided",
        ),
        ("poll_unsatisfied_at_its_deadline", 1_000, 0, Root, "fail"),
    ] {
        out.push(Golden {
            name,
            header: header_j(),
            records: vec![polling(1, 0, 0, every, 2_500)],
            script: Box::new(|_, _| answer(0, Some(10), Judgement::Unexpected)),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(move |w| if w == 2_499 { lag } else { 0 }),
            classes: vec![class],
            verdict,
        });
    }
    // Decision 17: a call planned at 1,000, read ahead, its deadline 1,300:
    // its release wake taken 500 µs late, at or past its deadline, it ends
    // never sent — the harness's.
    let mut short = header_j();
    short.operations.iter_mut().for_each(|o| o.timeout = 300);
    out.push(Golden {
        name: "first_dispatch_taken_past_its_deadline",
        header: short,
        records: vec![call("read", 1, 0, 1_000, 0)],
        script: Box::new(|_, _| expected()),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|w| if w == 1_000 { 500 } else { 0 }),
        classes: vec![Undecided],
        verdict: "void:undecided",
    });
    // Decision 17: dispatched late by the machine and censored at the
    // deadline — past J the harness's, at J the system's; an answer the
    // system gave (a 500) its own however late the harness sent it.
    let mut window = header_j();
    window.operations.iter_mut().for_each(|o| o.timeout = 2_000);
    for (name, op, lag, answered, class, verdict) in [
        (
            "dispatched_late_then_censored",
            "read",
            J + 1,
            None,
            Undecided,
            "void:undecided",
        ),
        (
            "dispatched_within_j_then_censored",
            "read",
            J,
            None,
            Root,
            "fail",
        ),
        (
            "answered_unknown_dispatched_late",
            "update",
            J + 1,
            Some(100),
            Root,
            "fail",
        ),
    ] {
        out.push(Golden {
            name,
            header: window.clone(),
            records: vec![call(op, 1, 0, 1_000, 0)],
            script: Box::new(move |_, _| answer(0, answered, Judgement::Unknown)),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(move |w| if w == 1_000 { lag } else { 0 }),
            classes: vec![class],
            verdict,
        });
    }
    // Decision 17: the harness's lateness summed over attempts — a refusal's
    // first attempt and its resend each dispatched J/2 + 1 late, the resend
    // censored: J + 2, undecided; the first alone late, within J, a root.
    let mut certified = header_j();
    for o in &mut certified.operations {
        o.safety = Safety::NotTaken;
        o.not_run = vec!["service.unavailable".into()];
        o.timeout = 3_000;
    }
    let late = J / 2 + 1;
    for (name, both, class, verdict) in [
        (
            "harness_late_over_attempts",
            true,
            Undecided,
            "void:undecided",
        ),
        ("harness_late_on_one_attempt", false, Root, "fail"),
    ] {
        // Attempt 1 at 1,000 + late, refused 10 µs later; its resend due at
        // that answer plus the floor.
        let resend_due = 1_000 + late + 10 + RESEND;
        out.push(Golden {
            name,
            header: certified.clone(),
            records: vec![call("update", 1, 0, 1_000, 0)],
            script: Box::new(|_, attempt| {
                if attempt == 1 {
                    answer(0, Some(10), Judgement::NotTaken)
                } else {
                    answer(0, None, Judgement::Unknown)
                }
            }),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(move |w| {
                if w == 1_000 || (both && w == resend_due) {
                    late
                } else {
                    0
                }
            }),
            classes: vec![class],
            verdict,
        });
    }
    // Decision 17: an observation read 500 µs past its intended start, its
    // window shortened by the reader: its last poll censored, undecided; its
    // last poll answered "not yet", the effect absent — a root.
    for (name, answered, class, verdict) in [
        (
            "observation_read_late_then_censored",
            None,
            Undecided,
            "void:undecided",
        ),
        ("observation_read_late_not_yet", Some(10), Root, "fail"),
    ] {
        out.push(Golden {
            name,
            header: header_j(),
            records: vec![polling(1, 0, 1_000, 400, 1_000)],
            script: Box::new(move |_, _| answer(0, answered, Judgement::Unexpected)),
            lag: Box::new(|line| if line == 2 { 1_500 } else { 0 }),
            wake_lag: Box::new(|_| 0),
            classes: vec![class],
            verdict,
        });
    }
    // Decision 17: a poll read past its deadline — released after it, never
    // sent, its wake its release: coherent, the reader's (`read_late`).
    out.push(Golden {
        name: "poll_released_past_its_deadline",
        header: header_j(),
        records: vec![polling(1, 0, 1_000, 400, 500)],
        script: Box::new(|_, _| answer(0, Some(10), Judgement::Unexpected)),
        lag: Box::new(|line| if line == 2 { 2_000 } else { 0 }),
        wake_lag: Box::new(|_| 0),
        classes: vec![Undecided],
        verdict: "void:undecided",
    });
    // Decision 17, version 5: censored on time — a call, and a poll's second
    // poll — the bases of the found answers' twins.
    out.push(Golden {
        name: "censored_on_time",
        header: window.clone(),
        records: vec![call("read", 1, 0, 1_000, 0)],
        script: Box::new(|_, _| answer(0, None, Judgement::Unknown)),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|_| 0),
        classes: vec![Root],
        verdict: "fail",
    });
    out.push(Golden {
        name: "poll_censored",
        header: header_j(),
        records: vec![polling(1, 0, 0, 1_000, 2_500)],
        script: Box::new(|_, attempt| {
            let after = (attempt == 1).then_some(10);
            answer(0, after, Judgement::Unexpected)
        }),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|_| 0),
        classes: vec![Root],
        verdict: "fail",
    });
    // Decision 16: a certified refusal at 10, its resend due at 110, J + 1
    // before the deadline (311): taken 2 µs late it would leave within J of
    // it, so it never leaves and the step ends unexpected — the harness's
    // lateness, not the step's. With the deadline at 310 the machine never
    // schedules the resend: the refusal is the step's own.
    for (name, deadline, lag, class, verdict) in [
        ("resend_taken_late", 311, 2, Undecided, "void:undecided"),
        ("resend_too_late_to_schedule", 310, 0, Root, "fail"),
    ] {
        let mut late = header_j();
        for o in &mut late.operations {
            o.safety = Safety::NotTaken;
            o.not_run = vec!["service.unavailable".into()];
            o.timeout = deadline;
        }
        out.push(Golden {
            name,
            header: late,
            records: vec![call("read", 1, 0, 0, 0)],
            script: Box::new(|_, _| answer(0, Some(10), Judgement::NotTaken)),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(move |w| if w == 10 + RESEND { lag } else { 0 }),
            classes: vec![class],
            verdict,
        });
    }
    // Fold 11 (ADR-0047 decision 17's amendment): a poll's last probe
    // displaced past J — its answer past the grid's last point before the
    // deadline (every 1,000, deadline 2,500) — ended by its wake there,
    // undecided; at J, a root. Its due at 2,000.
    let waited = |answer_after: Option<u64>, after: Option<u64>| Attempt {
        code: None,
        after,
        sent_after: 0,
        answer_after,
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    for (name, lag, class, verdict) in [
        (
            "poll_last_probe_displaced",
            J + 1,
            Undecided,
            "void:undecided",
        ),
        ("poll_last_probe_displaced_by_j", J, Root, "fail"),
    ] {
        out.push(Golden {
            name,
            header: header_j(),
            records: vec![polling(1, 0, 0, 1_000, 2_500)],
            script: Box::new(move |_, _| waited(Some(10), None)),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(move |w| if w == 2_000 { lag } else { 0 }),
            classes: vec![class],
            verdict,
        });
    }
    // Fold 11: an earlier probe displaced past J, the last punctual on the
    // grid — its "not yet" conclusive (a condition, once held, holds): a
    // root; two probes each 0.6 J late, a root too — the displacement is the
    // last attempt's, a grid point resetting it, never a sum.
    for (name, lags) in [
        ("poll_early_probe_displaced", vec![(1_000, J + 1)]),
        (
            "poll_probes_each_within_j",
            vec![(1_000, 120), (2_000, 120)],
        ),
    ] {
        out.push(Golden {
            name,
            header: header_j(),
            records: vec![polling(1, 0, 0, 1_000, 2_500)],
            script: Box::new(move |_, _| waited(Some(10), None)),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(move |w| {
                lags.iter()
                    .find(|(due, _)| *due == w)
                    .map_or(0, |(_, l)| *l)
            }),
            classes: vec![Root],
            verdict: "fail",
        });
    }
    // Fold 11: dues a Retry-After derives carry the displacement — 120 µs at
    // each of two (1,110 and 2,340), 240 in all —, the last answer with no
    // wait: undecided.
    out.push(Golden {
        name: "poll_displacement_carried_by_its_waits",
        header: header_j(),
        records: vec![polling(1, 0, 0, 1_000, 2_600)],
        script: Box::new(move |_, attempt| waited(Some(10), (attempt < 3).then_some(1_100))),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|w| if w == 1_110 || w == 2_340 { 120 } else { 0 }),
        classes: vec![Undecided],
        verdict: "void:undecided",
    });
    // Fold 11: an observation read late — its reader's lateness its first
    // probe's displacement —, the probe's answer past the grid's last point
    // before the deadline (every 300, the window 1,000 from its plan's 1,000):
    // J + 1 undecided, J a root.
    for (name, late, class, verdict) in [
        (
            "poll_read_late_past_the_last_point",
            J + 1,
            Undecided,
            "void:undecided",
        ),
        ("poll_read_late_by_j", J, Root, "fail"),
    ] {
        out.push(Golden {
            name,
            header: header_j(),
            records: vec![polling(1, 0, 1_000, 300, 1_000)],
            script: Box::new(move |_, _| waited(Some(750), None)),
            lag: Box::new(move |line| if line == 2 { W + late } else { 0 }),
            wake_lag: Box::new(|_| 0),
            classes: vec![class],
            verdict,
        });
    }
    // Fold 11: the last probe displaced J + 1 (due 2,000, its answer at
    // 2,211), the system's own wait reaching the deadline (2,500) from where
    // an on-time probe's answer would have come (2,010) — no next probe on
    // either harness: a root; a wait reaching it only from the displaced
    // arrival, undecided; at the boundary, from 2,010 + 490, a root, a
    // microsecond less undecided.
    for (name, wait, class, verdict) in [
        ("poll_wait_past_its_deadline", 1 << 40, Root, "fail"),
        (
            "poll_wait_past_it_only_when_displaced",
            300,
            Undecided,
            "void:undecided",
        ),
        ("poll_wait_to_its_deadline_on_time", 490, Root, "fail"),
        (
            "poll_wait_short_of_it_on_time",
            489,
            Undecided,
            "void:undecided",
        ),
    ] {
        out.push(Golden {
            name,
            header: header_j(),
            records: vec![polling(1, 0, 0, 1_000, 2_500)],
            script: Box::new(move |_, attempt| waited(Some(10), (attempt == 3).then_some(wait))),
            lag: Box::new(|_| 0),
            wake_lag: Box::new(|w| if w == 2_000 { J + 1 } else { 0 }),
            classes: vec![class],
            verdict,
        });
    }
    // Fold 11: the last probe punctual on the grid and censored, an earlier
    // one displaced past J: the system's — the on-time harness sends the same
    // probe —, a root.
    out.push(Golden {
        name: "poll_censored_on_time_after_a_displaced_probe",
        header: header_j(),
        records: vec![polling(1, 0, 0, 1_000, 2_500)],
        script: Box::new(move |_, attempt| waited((attempt < 3).then_some(10), None)),
        lag: Box::new(|_| 0),
        wake_lag: Box::new(|w| if w == 1_000 { J + 1 } else { 0 }),
        classes: vec![Root],
        verdict: "fail",
    });
    out
}

/// A handler that never reports: the backstop ends the step, a fault.
fn backstop() -> (Header, Vec<Record>, Vec<Line>) {
    let h = header_j();
    let r = call("read", 1, 0, 0, 0);
    let mut m = Machine::new(Arc::new(h.clone()), W).unwrap();
    let mut lines = Vec::new();
    let mut step = |m: &mut Machine, at: u64, input: Input| {
        let out = m.step(at, input.clone()).unwrap();
        lines.extend(journal::events(at, &input, &out));
        out
    };
    let out = step(
        &mut m,
        0,
        Input::Line {
            line: 2,
            record: Arc::new(r.clone()),
        },
    );
    let deadline = out
        .iter()
        .find_map(|o| match o {
            Output::Dispatch { deadline, .. } => Some(*deadline),
            _ => None,
        })
        .unwrap();
    step(
        &mut m,
        0,
        Input::Sent {
            line: 2,
            attempt: 1,
            decorated: 0,
            handed: 0,
            connected: 0,
            lag: 0,
        },
    );
    step(
        &mut m,
        deadline.saturating_add(ascetic_ddd_scheduler::machine::GRACE),
        Input::Wake,
    );
    (h, vec![r], lines)
}

/// A golden's journal, with the hand's classes and verdict.
struct Journal {
    name: String,
    bytes: Vec<u8>,
    log: Log,
    classes: Vec<Class>,
    verdict: &'static str,
}

/// Every golden's journal.
fn golden_journals() -> Vec<Journal> {
    let mut out = Vec::new();
    for g in goldens() {
        let script = &g.script;
        let ran = run_waking_late(
            g.header.clone(),
            &g.records,
            W,
            &*g.lag,
            &*g.wake_lag,
            &|line, attempt, _| script(line, attempt),
        )
        .unwrap();
        let log = log_of(&g.header, &g.records);
        let bytes = write(&journal_header(&g.header, &log), &ran.journal);
        out.push(Journal {
            name: g.name.to_owned(),
            bytes,
            log,
            classes: g.classes,
            verdict: g.verdict,
        });
    }
    let (h, records, lines) = backstop();
    let log = log_of(&h, &records);
    out.push(Journal {
        name: "backstop".to_owned(),
        bytes: write(&journal_header(&h, &log), &lines),
        log,
        classes: vec![Class::Undecided],
        verdict: "void:fault",
    });
    out
}

const GOLDEN_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/golden/runs");

/// Each golden run folds to the classes and verdict the hand wrote, and the
/// verdict by definition agrees; the journals are the files kept.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the golden runs are files (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn every_golden_run_folds_as_the_hand_wrote() {
    let mut cases = Vec::new();
    for Journal {
        name,
        bytes,
        log,
        classes,
        verdict,
    } in golden_journals()
    {
        let folded = fold_bytes(&bytes, &log);
        assert_eq!(folded.fold, FOLD_REVISION);
        assert_eq!(
            (verdict_name(&folded.verdict), &folded.classes),
            (verdict, &classes),
            "{name}: {:?}",
            folded.verdict
        );
        let kept = std::fs::read(format!("{GOLDEN_DIR}/{name}.jsonl"))
            .unwrap_or_else(|e| panic!("{name}: {e}: regenerate with the ignored `regenerate`"));
        assert_eq!(
            kept, bytes,
            "{name}: regenerate with the ignored `regenerate`"
        );
        cases.push(case(&name, &bytes, &log, &folded));
    }
    let reached = by_definition(&cases);
    eprintln!("{reached}");
    for counter in [
        "conditional_doubtful",
        "conditional_transitive",
        "conditional_amended",
        "conditional_and_expected",
        "conditional_ended_before_its_dependency",
        "undecided_censor",
        "undecided_read",
        "undecided_cause",
        "undecided_backstop",
        "undecided_wake",
        // Fold 11: a poll's last probe displaced past J.
        "undecided_poll",
        "producer_root",
        "consequent",
        "root",
        "passed",
        "pass",
        "fail",
        "void:undecided",
        "void:fault",
    ] {
        assert!(
            reached.contains(&format!("'{counter}'")),
            "{counter}: {reached}"
        );
    }
}

/// A journal edited and resealed, so that its reader accepts it: only the fold
/// can see that it disagrees with itself, or journals another log.
#[test]
fn broken_evidence_is_void() {
    let goldens = golden_journals();
    let by_name = |n: &str| goldens.iter().find(|g| g.name == n).unwrap();
    let lines_of = |bytes: &[u8]| -> (journal::Header, Vec<Line>) {
        let r = Reader::new(Cursor::new(bytes.to_vec())).unwrap();
        let h = r.header().clone();
        (h, r.collect::<Result<_, _>>().unwrap())
    };
    let position = |lines: &[Line], f: &dyn Fn(&Line) -> bool| lines.iter().position(f).unwrap();
    let is_end = |l: &Line| matches!(l, Line::End(_));
    type Edit = Box<dyn Fn(&mut journal::Header, &mut Vec<Line>, &mut Log)>;
    let resend = |l: &mut Vec<Line>, f: &dyn Fn(&mut journal::Dispatch)| {
        for x in l.iter_mut() {
            if let Line::Dispatch(d) = x
                && d.attempt == 2
            {
                f(d);
            }
        }
    };
    let edits: Vec<(&str, &str, Edit, &str)> = vec![
        // Decision 15: a resend its predecessor's answer did not license.
        (
            "a resend before its floor",
            "retry_never_sent",
            Box::new(move |_, l, _| resend(l, &|d| d.at = 50)),
            "void:incoherent",
        ),
        (
            "a resend too near its deadline",
            "retry_never_sent",
            Box::new(move |_, l, _| resend(l, &|d| d.at = d.deadline - J)),
            "void:incoherent",
        ),
        (
            "a refusal resent of a call never resent",
            "refusal_resent",
            Box::new(|_, l, _| {
                for x in l.iter_mut() {
                    if let Line::Read(r) = x {
                        r.safety = ascetic_ddd_command_log::record::Safety::Never;
                    }
                }
            }),
            "void:incoherent",
        ),
        (
            "a poll before the wait its answer asked for",
            "last_poll_never_sent",
            Box::new(|_, l, _| {
                for x in l.iter_mut() {
                    if let Line::Answer(a) = x
                        && a.attempt == 1
                    {
                        a.after = Some(5_000);
                    }
                }
            }),
            "void:incoherent",
        ),
        (
            "a resend of a call never resent",
            "retry_never_sent",
            Box::new(|_, l, _| {
                for x in l.iter_mut() {
                    if let Line::Read(r) = x {
                        r.safety = ascetic_ddd_command_log::record::Safety::Never;
                    }
                }
            }),
            "void:incoherent",
        ),
        (
            "an end dropped",
            "clean",
            Box::new(move |_, l, _| {
                let i = position(l, &is_end);
                l.remove(i);
            }),
            "void:incoherent",
        ),
        (
            "an end duplicated",
            "clean",
            Box::new(move |_, l, _| {
                let i = position(l, &is_end);
                let e = l[i].clone();
                l.insert(i + 1, e);
            }),
            "void:incoherent",
        ),
        (
            "two ends' lines swapped",
            "clean",
            Box::new(|_, l, _| {
                let ends: Vec<usize> = (0..l.len())
                    .filter(|i| matches!(l[*i], Line::End(_)))
                    .collect();
                let (Line::End(a), Line::End(b)) = (l[ends[0]].clone(), l[ends[1]].clone()) else {
                    unreachable!()
                };
                let mut a2 = a.clone();
                a2.line = b.line;
                let mut b2 = b.clone();
                b2.line = a.line;
                l[ends[0]] = Line::End(a2);
                l[ends[1]] = Line::End(b2);
            }),
            "void:incoherent",
        ),
        (
            "a read dropped",
            "clean",
            Box::new(|_, l, _| {
                let i = l.iter().rposition(|x| matches!(x, Line::Read(_))).unwrap();
                l.remove(i);
            }),
            "void:incoherent",
        ),
        (
            "a dispatch dropped",
            "clean",
            Box::new(|_, l, _| {
                let i = l
                    .iter()
                    .position(|x| matches!(x, Line::Dispatch(_)))
                    .unwrap();
                l.remove(i);
            }),
            "void:incoherent",
        ),
        (
            "an end's read moved",
            "clean",
            Box::new(move |_, l, _| {
                let i = position(l, &is_end);
                if let Line::End(e) = &mut l[i] {
                    e.read += 1;
                }
            }),
            "void:incoherent",
        ),
        (
            "a skipped step said expected",
            "root_and_skips",
            Box::new(|_, l, _| {
                for x in l.iter_mut() {
                    if let Line::End(e) = x
                        && e.line == 3
                    {
                        e.end = journal::End::Expected;
                    }
                }
            }),
            "void:incoherent",
        ),
        (
            "a barrier's members miscounted",
            "barrier_and_step",
            Box::new(|_, l, _| {
                for x in l.iter_mut() {
                    if let Line::Read(r) = x {
                        for d in &mut r.after {
                            if let journal::Dep::Each { members, .. } = d {
                                *members -= 1;
                            }
                        }
                    }
                }
            }),
            "void:incoherent",
        ),
        (
            "a backstop's fault dropped",
            "backstop",
            Box::new(|_, l, _| l.retain(|x| !matches!(x, Line::Fault(_)))),
            "void:incoherent",
        ),
        (
            "a fault without its backstop",
            "clean",
            Box::new(|_, l, _| {
                l.push(Line::Fault(journal::Fault {
                    at: 1_000_000,
                    class: journal::FaultClass::Backstop { line: 2 },
                }))
            }),
            "void:incoherent",
        ),
        (
            "another log",
            "clean",
            Box::new(|h, _, _| h.log = "0".repeat(64)),
            "void:another_log",
        ),
        (
            "a log of more steps",
            "clean",
            Box::new(|_, _, log| log.records += 1),
            "void:another_log",
        ),
        // Decision 17: the hand-off is the harness's — a dispatch J late,
        // its task first run a microsecond later, censored: J + 1, undecided.
        (
            "a hand-off J + 1 late, censored",
            "dispatched_within_j_then_censored",
            Box::new(|_, l, _| {
                for x in l.iter_mut() {
                    match x {
                        Line::Sent(t) => {
                            t.handed += 1;
                            t.connected += 1;
                            t.at += 1;
                        }
                        Line::End(e) => e.sent = e.sent.map(|s| s + 1),
                        _ => {}
                    }
                }
            }),
            "void:undecided",
        ),
    ];
    let mut cases = Vec::new();
    for (name, from, edit, expected) in edits {
        let g = by_name(from);
        let (mut h, mut lines) = lines_of(&g.bytes);
        let mut log = g.log.clone();
        edit(&mut h, &mut lines, &mut log);
        let bytes = write(&h, &lines);
        let folded = fold_bytes(&bytes, &log);
        assert_eq!(
            verdict_name(&folded.verdict),
            expected,
            "{name}: {:?}",
            folded.verdict
        );
        cases.push(case(name, &bytes, &log, &folded));
    }
    // Decision 17's coherence, a twin a rule: each edit breaks that rule
    // alone, and the fold names it.
    let at_attempt = |l: &mut Vec<Line>, attempt: u32, f: &dyn Fn(&mut Line)| {
        for x in l.iter_mut() {
            let hit = match x {
                Line::Dispatch(d) => d.attempt == attempt,
                Line::Sent(t) => t.attempt == attempt,
                Line::Answer(a) => a.attempt == attempt && a.ignored.is_none(),
                _ => false,
            };
            if hit {
                f(x);
            }
        }
    };
    let on_end = |l: &mut Vec<Line>, f: &dyn Fn(&mut Ended)| {
        for x in l.iter_mut() {
            if let Line::End(e) = x {
                f(e);
            }
        }
    };
    let rules: Vec<(&str, &str, Edit, &str)> = vec![
        (
            "a poll's resend dispatched before its wake",
            "poll_unsatisfied_at_its_deadline",
            Box::new(move |_, l, _| {
                at_attempt(l, 2, &|x| {
                    if let Line::Dispatch(d) = x {
                        d.due = d.at + 1;
                    }
                })
            }),
            "a dispatch before its wake",
        ),
        (
            "a first attempt's wake before its release",
            "dispatched_late_then_censored",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Dispatch(d) = x {
                        d.due -= 1;
                    }
                })
            }),
            "a first attempt's wake not its release",
        ),
        (
            "a resend's wake off its answer's wait",
            "harness_late_over_attempts",
            Box::new(move |_, l, _| {
                at_attempt(l, 2, &|x| {
                    if let Line::Dispatch(d) = x {
                        d.due += 1;
                    }
                })
            }),
            "a resend against its wake",
        ),
        (
            "a poll's resend due before its answer",
            "poll_unsatisfied_at_its_deadline",
            Box::new(move |_, l, _| {
                at_attempt(l, 2, &|x| {
                    if let Line::Dispatch(d) = x {
                        d.due = 9;
                    }
                })
            }),
            "a resend against its wake",
        ),
        (
            "a send handed after it connected",
            "dispatched_late_then_censored",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Sent(t) = x {
                        t.handed = t.connected + 1;
                        t.at = t.handed;
                    }
                })
            }),
            "a send against its path",
        ),
        (
            "a send connected after it left",
            "dispatched_late_then_censored",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Sent(t) = x {
                        t.connected = t.at + 1;
                    }
                })
            }),
            "a send against its path",
        ),
        (
            "a send handed before its dispatch",
            "dispatched_late_then_censored",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Sent(t) = x {
                        t.handed -= 1;
                        t.connected -= 1;
                    }
                })
            }),
            "a send handed before its dispatch",
        ),
        (
            "a censor with a status",
            "dispatched_late_then_censored",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Answer(a) = x {
                        a.status = Some(500);
                    }
                })
            }),
            "a censor with an answer's content",
        ),
        (
            "a censor off its deadline",
            "dispatched_late_then_censored",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Answer(a) = x {
                        a.at -= 1;
                        a.arrived -= 1;
                    }
                })
            }),
            "a censor off its deadline",
        ),
        // Fold 9 (K2b-7e-6b-3): an answer's arrival read.
        (
            "an answer judged before it arrived",
            "clean",
            Box::new(move |_, l, _| {
                at_attempt(l, 1, &|x| {
                    if let Line::Answer(a) = x {
                        a.arrived = a.at + 1;
                    }
                })
            }),
            "an answer judged before it arrived",
        ),
        (
            "an answer taken before its bytes left",
            "clean",
            Box::new(move |_, l, _| {
                // A step whose bytes left past 0: its answer arrived before.
                let (line, sent) = l
                    .iter()
                    .find_map(|x| match x {
                        Line::Sent(t) if t.attempt == 1 && t.at > 0 => Some((t.line, t.at)),
                        _ => None,
                    })
                    .unwrap();
                for x in l.iter_mut() {
                    if let Line::Answer(a) = x
                        && a.line == line
                        && a.attempt == 1
                        && a.ignored.is_none()
                    {
                        a.arrived = sent - 1;
                    }
                }
            }),
            "an answer taken past its deadline, or before its bytes left",
        ),
        (
            "an answer taken past its deadline",
            "clean",
            Box::new(move |_, l, _| {
                let arrived = l
                    .iter()
                    .find_map(|x| match x {
                        Line::Answer(a) if a.attempt == 1 && a.ignored.is_none() => Some(a.arrived),
                        _ => None,
                    })
                    .unwrap();
                at_attempt(l, 1, &|x| {
                    if let Line::Dispatch(d) = x {
                        d.deadline = arrived - 1;
                    }
                })
            }),
            "an answer taken past its deadline, or before its bytes left",
        ),
        (
            "a skip off its cause's end and its read",
            "root_and_skips",
            Box::new(move |_, l, _| {
                on_end(l, &|e| {
                    if e.line == 3 {
                        e.at -= 1;
                    }
                })
            }),
            "a skip off its cause's end and its read",
        ),
        (
            "a wake on an expected end",
            "clean",
            Box::new(move |_, l, _| on_end(l, &|e| e.wake = Some(0))),
            "a wake on an end an input or a skip made",
        ),
        (
            "a wake after the end it made",
            "poll_wake_at_its_deadline",
            Box::new(move |_, l, _| on_end(l, &|e| e.wake = Some(e.ended + 1))),
            "a wake after its end",
        ),
        (
            "a first dispatch's wake off its release",
            "first_dispatch_taken_past_its_deadline",
            Box::new(move |_, l, _| on_end(l, &|e| e.wake = e.wake.map(|w| w + 1))),
            "a first dispatch's wake against its release",
        ),
        (
            "a first dispatch ended before its deadline",
            "first_dispatch_taken_past_its_deadline",
            Box::new(move |_, l, _| on_end(l, &|e| e.ended = 1_299)),
            "a first dispatch's wake against its release",
        ),
        // Fold 10 (decision 23's amendment 10): an end dated when the
        // machine took it, not by what decided it.
        (
            "a first dispatch's wake end at its taking",
            "first_dispatch_taken_past_its_deadline",
            Box::new(move |_, l, _| on_end(l, &|e| e.ended = 1_500)),
            "a first dispatch's wake against its release",
        ),
        (
            "a poll's wake end at its taking",
            "poll_taken_late",
            Box::new(move |_, l, _| on_end(l, &|e| e.ended = 2_501)),
            "a poll's wake against its deadline",
        ),
        (
            "a fallback's end at its taking",
            "resend_taken_late",
            Box::new(move |_, l, _| on_end(l, &|e| e.ended += 2)),
            "a fallback's wake against its licence",
        ),
        (
            "a missing capture's skip off its release",
            "producer_without_its_value",
            Box::new(move |_, l, _| {
                on_end(l, &|e| {
                    if e.line == 3 {
                        e.ended -= 1;
                    }
                })
            }),
            "a missing capture's skip off its release",
        ),
        (
            "a poll's wake past its deadline",
            "poll_taken_late",
            Box::new(move |_, l, _| {
                on_end(l, &|e| {
                    e.wake = Some(2_501);
                    e.ended = 2_501;
                })
            }),
            "a poll's wake against its deadline",
        ),
        (
            "a poll's wake at its deadline, its end past it",
            "poll_taken_late",
            Box::new(move |_, l, _| {
                on_end(l, &|e| {
                    e.wake = Some(2_500);
                    e.ended = 2_501;
                })
            }),
            "a poll's wake against its deadline",
        ),
        (
            "a poll's wake before its deadline, its end before it",
            "poll_wake_at_its_deadline",
            Box::new(move |_, l, _| on_end(l, &|e| e.ended = 2_499)),
            "a poll's wake against its deadline",
        ),
        (
            "a fallback's wake off its licence",
            "resend_taken_late",
            Box::new(move |_, l, _| {
                on_end(l, &|e| {
                    e.wake = e.wake.map(|w| w + 1);
                    e.ended += 1;
                })
            }),
            "a fallback's wake against its licence",
        ),
        (
            "a fallback's wake within J of its deadline",
            "resend_taken_late",
            Box::new(|h, _, _| h.jitter = 201),
            "a fallback's wake against its licence",
        ),
        (
            "a poll ended unexpected",
            "poll_unsatisfied_at_its_deadline",
            Box::new(move |_, l, _| on_end(l, &|e| e.end = journal::End::Unexpected)),
            "a poll ended unexpected",
        ),
        (
            "an answer taken with no send",
            "clean",
            Box::new(|_, l, _| l.retain(|x| !matches!(x, Line::Sent(s) if s.line == 2))),
            "an answer taken past its deadline, or before its bytes left",
        ),
        (
            "an intended start before its plan",
            "clean",
            Box::new(move |_, l, _| {
                for x in l.iter_mut() {
                    if let Line::Read(r) = x
                        && r.line == 2
                    {
                        r.planned = 1;
                    }
                }
            }),
            "an intended start before its plan",
        ),
    ];
    for (name, from, edit, why) in rules {
        let g = by_name(from);
        let (mut h, mut lines) = lines_of(&g.bytes);
        let mut log = g.log.clone();
        edit(&mut h, &mut lines, &mut log);
        let bytes = write(&h, &lines);
        let folded = fold_bytes(&bytes, &log);
        match &folded.verdict {
            Verdict::Void(Void::Incoherent { why: w, .. }) => assert_eq!(*w, why, "{name}"),
            other => panic!("{name}: {other:?}"),
        }
        cases.push(case(name, &bytes, &log, &folded));
    }
    by_definition(&cases);
    // A pass that reads nothing it can decode is void, not short.
    let clean = by_name("clean");
    let log = &clean.log;
    let h = Reader::new(Cursor::new(clean.bytes.clone()))
        .unwrap()
        .header()
        .clone();
    let broken = || {
        vec![Err(journal::JournalError::Truncated)]
            .into_iter()
            .chain(std::iter::empty())
    };
    let folded = fold(&h, log, broken(), broken());
    assert_eq!(verdict_name(&folded.verdict), "void:unreadable");
}

/// Writes `golden/runs/*.jsonl` from the goldens as they are. Run only on
/// purpose.
#[test]
#[ignore = "regenerates golden/runs"]
#[expect(
    clippy::disallowed_methods,
    reason = "the golden runs are files (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn regenerate() {
    std::fs::create_dir_all(GOLDEN_DIR).unwrap();
    for g in golden_journals() {
        std::fs::write(format!("{GOLDEN_DIR}/{}.jsonl", g.name), &g.bytes).unwrap();
    }
}

/// Its step's end's place in a journal of one step.
fn end_at(l: &[Line]) -> usize {
    l.iter().position(|x| matches!(x, Line::End(_))).unwrap()
}

/// A late answer's bracket.
fn bracket(absent: u64, deadline: u64) -> Option<journal::Found> {
    Some(journal::Found {
        absent,
        deadline,
        handed: None,
    })
}

/// A late answer, found for its attempt's censor at `at` (version 5).
fn found_answer(
    line: u64,
    attempt: u32,
    at: u64,
    found: Option<journal::Found>,
    ignored: journal::Ignored,
) -> Line {
    Line::Answer(journal::Answer {
        at,
        arrived: at,
        line,
        attempt,
        judged: journal::Judged::Expected,
        captured: vec![],
        ignored: Some(ignored),
        status: Some(200),
        code: None,
        after: None,
        censored: false,
        found,
        unsent: None,
    })
}

/// Decision 17, version 5: a late answer's bracket. Censored at its deadline
/// 3,000, a call's late answer found blind for J + 1 is the receive side's —
/// undecided; for J, absent from the deadline on, or with no bracket, the
/// system's; a poll's found before its end, as the hold of a late answer
/// makes it, the same. And a twin a coherence rule.
#[test]
fn a_late_answer_found_is_the_receive_side_s() {
    use journal::Ignored;
    let goldens = golden_journals();
    let by_name = |n: &str| goldens.iter().find(|g| g.name == n).unwrap();
    let lines_of = |bytes: &[u8]| -> (journal::Header, Vec<Line>) {
        let r = Reader::new(Cursor::new(bytes.to_vec())).unwrap();
        let h = r.header().clone();
        (h, r.collect::<Result<_, _>>().unwrap())
    };
    // (name, base, edit, the verdict, the reason if incoherent)
    type Edit = Box<dyn Fn(&mut Vec<Line>)>;
    let after_end = |answer: Line| -> Edit {
        Box::new(move |l| {
            let i = end_at(l);
            l.insert(i + 1, answer.clone());
        })
    };

    let cases: Vec<(&str, &str, Edit, &str, Option<&str>)> = vec![
        (
            "blind J + 1",
            "censored_on_time",
            after_end(found_answer(
                2,
                1,
                2_999 + J + 1,
                bracket(2_999, 3_000),
                Ignored::Ended,
            )),
            "void:undecided",
            None,
        ),
        (
            "blind J",
            "censored_on_time",
            after_end(found_answer(
                2,
                1,
                2_999 + J,
                bracket(2_999, 3_000),
                Ignored::Ended,
            )),
            "fail",
            None,
        ),
        (
            "absent at the deadline",
            "censored_on_time",
            after_end(found_answer(
                2,
                1,
                3_500,
                bracket(3_000, 3_000),
                Ignored::Ended,
            )),
            "fail",
            None,
        ),
        (
            "a late answer without its bracket",
            "censored_on_time",
            after_end(found_answer(2, 1, 3_500, None, Ignored::Ended)),
            "fail",
            None,
        ),
        (
            "a poll's found before its end",
            "poll_censored",
            Box::new(|l| {
                let i = end_at(l);
                l.insert(
                    i,
                    found_answer(2, 2, 2_500 + J + 10, bracket(2_400, 2_500), Ignored::Late),
                );
            }),
            "void:undecided",
            None,
        ),
        // Coherence.
        (
            "a found answer taken",
            "censored_on_time",
            Box::new(|l| {
                let i = end_at(l);
                let mut a = found_answer(2, 1, 3_500, bracket(2_999, 3_000), Ignored::Ended);
                if let Line::Answer(x) = &mut a {
                    x.ignored = None;
                }
                l.insert(i + 1, a);
            }),
            "void:incoherent",
            Some("a found answer taken"),
        ),
        (
            "a found answer within its bracket",
            "censored_on_time",
            after_end(found_answer(
                2,
                1,
                2_999,
                bracket(2_999, 3_000),
                Ignored::Ended,
            )),
            "void:incoherent",
            Some("a found answer within its bracket"),
        ),
        (
            "a found answer without its censor",
            "clean",
            after_end(found_answer(2, 1, 3_500, bracket(10, 20), Ignored::Ended)),
            "void:incoherent",
            Some("a found answer without its censor"),
        ),
        (
            "a found answer off its deadline",
            "censored_on_time",
            after_end(found_answer(
                2,
                1,
                3_500,
                bracket(2_999, 2_999),
                Ignored::Ended,
            )),
            "void:incoherent",
            Some("a found answer against its censor"),
        ),
        (
            "a found answer absent before its dispatch",
            "censored_on_time",
            after_end(found_answer(
                2,
                1,
                3_500,
                bracket(999, 3_000),
                Ignored::Ended,
            )),
            "void:incoherent",
            Some("a found answer against its censor"),
        ),
        (
            "a found answer of another attempt",
            "censored_on_time",
            after_end(found_answer(
                2,
                2,
                3_500,
                bracket(2_999, 3_000),
                Ignored::Ended,
            )),
            "void:incoherent",
            Some("a found answer against its censor"),
        ),
        (
            "two found answers for one censor",
            "censored_on_time",
            Box::new(|l| {
                let i = end_at(l);
                l.insert(
                    i + 1,
                    found_answer(2, 1, 3_500, bracket(2_999, 3_000), Ignored::Ended),
                );
                l.insert(
                    i + 2,
                    found_answer(2, 1, 3_600, bracket(2_999, 3_000), Ignored::Ended),
                );
            }),
            "void:incoherent",
            Some("a found answer without its censor"),
        ),
        (
            "two found answers before a poll's end",
            "poll_censored",
            Box::new(|l| {
                let i = end_at(l);
                l.insert(
                    i,
                    found_answer(2, 2, 2_600, bracket(2_400, 2_500), Ignored::Late),
                );
                l.insert(
                    i + 1,
                    found_answer(2, 2, 2_700, bracket(2_400, 2_500), Ignored::Late),
                );
            }),
            "void:incoherent",
            Some("a found answer against its censor"),
        ),
        (
            "a poll's found before its censor",
            "poll_censored",
            Box::new(|l| {
                // Right after attempt 2's dispatch: its taken answer not yet
                // the censor.
                let i = l
                    .iter()
                    .position(|x| matches!(x, Line::Dispatch(d) if d.attempt == 2))
                    .unwrap();
                l.insert(
                    i + 1,
                    found_answer(2, 2, 2_600, bracket(2_400, 2_500), Ignored::Late),
                );
            }),
            "void:incoherent",
            Some("a found answer against its censor"),
        ),
    ];
    let mut defined = Vec::new();
    for (name, from, edit, verdict, why) in cases {
        let g = by_name(from);
        let (h, mut lines) = lines_of(&g.bytes);
        edit(&mut lines);
        let bytes = write(&h, &lines);
        let folded = fold_bytes(&bytes, &g.log);
        assert_eq!(
            verdict_name(&folded.verdict),
            verdict,
            "{name}: {:?}",
            folded.verdict
        );
        if let Some(why) = why {
            match &folded.verdict {
                Verdict::Void(Void::Incoherent { why: w, .. }) => assert_eq!(*w, why, "{name}"),
                other => panic!("{name}: {other:?}"),
            }
        }
        defined.push(case(name, &bytes, &g.log, &folded));
    }
    by_definition(&defined);
}

/// Decision 17's guarantees over a model of the shell's looks, the true
/// arrival the oracle. The source's runtime blocked over `[b0, b1)`; the
/// attempt runs at its pre-look (`D − J/2`), at its answer's arrival `k`, and
/// at its look (`D + 1`), each put off past the block; a look before `k`
/// finds the answer absent, any run at or past `k` reads it. P2: an answer
/// in the host by its deadline read more than J late is never a root. P1:
/// both looks late by less than J/2, a late answer is never undecided for
/// it. P3: an answer never found came after the look.
#[test]
fn the_receive_side_s_guarantees_hold_over_the_looks() {
    use journal::{Found, Ignored};
    let goldens = golden_journals();
    let base = goldens
        .iter()
        .find(|g| g.name == "censored_on_time")
        .unwrap();
    let r = Reader::new(Cursor::new(base.bytes.clone())).unwrap();
    let h = r.header().clone();
    let lines: Vec<Line> = r.collect::<Result<_, _>>().unwrap();
    let end = lines
        .iter()
        .position(|x| matches!(x, Line::End(_)))
        .unwrap();
    let (d, connected) = (3_000u64, 1_000u64);
    let (pre, look) = (d - J / 2, d + 1);
    let mut defined = Vec::new();
    let (mut p1, mut p2, mut p3) = (0, 0, 0);
    let root = ascetic_ddd_faker::Key::root(ascetic_ddd_faker::Seed(17)).child("looks");
    for n in 0..20_000u64 {
        let draw =
            |label: &str, lo: u64, hi: u64| lo + root.at(n).child(label).unit().raw() % (hi - lo);
        let k = draw("k", 2_500, 3_600);
        let b0 = draw("b0", 2_400, 3_600);
        let b1 = b0 + draw("len", 1, 1_200);
        let run = |t: u64| if t >= b0 && t < b1 { b1 } else { t };
        let (p, rk, u) = (run(pre), run(k), run(look));
        // The looks and the answer's own wake, in the order the task runs.
        let mut runs = [(p, true), (rk, false), (u, true)];
        runs.sort();
        let mut absent = connected;
        let mut read = None;
        for (t, is_look) in runs {
            if t >= k {
                read = Some(t);
                break;
            }
            if is_look {
                absent = absent.max(t);
            }
            if t >= u {
                break;
            }
        }
        // The look at `D + 1` gives up on what it did not find.
        let read = match read {
            Some(t) if t <= d => continue, // in time: answered, no censor
            other => other,
        };
        let mut edited = lines.clone();
        if let Some(t) = read {
            edited.insert(
                end + 1,
                found_answer(
                    2,
                    1,
                    t,
                    Some(Found {
                        absent,
                        deadline: d,
                        handed: None,
                    }),
                    Ignored::Ended,
                ),
            );
        }
        let bytes = write(&h, &edited);
        let folded = fold_bytes(&bytes, &base.log);
        let class = folded.classes[0];
        if k <= d && read.is_some_and(|t| t - k > J) {
            assert_ne!(
                class,
                Class::Root,
                "P2: k {k}, block [{b0}, {b1}), read {read:?}, absent {absent}"
            );
            p2 += 1;
        }
        if k > d && p - pre < J / 2 && u - look < J / 2 {
            assert_eq!(
                class,
                Class::Root,
                "P1: k {k}, block [{b0}, {b1}), read {read:?}, absent {absent}"
            );
            p1 += 1;
        }
        if read.is_none() {
            assert!(k > u, "P3: k {k}, the look at {u}");
            p3 += 1;
        }
        if n % 50 == 0 {
            defined.push(case(&format!("looks {n}"), &bytes, &base.log, &folded));
        }
    }
    assert!(
        p1 > 500 && p2 > 500 && p3 > 500,
        "P1 {p1}, P2 {p2}, P3 {p3}"
    );
    by_definition(&defined);
}

/// A journal's header and lines, as its reader gives them.
fn read_lines(bytes: &[u8]) -> (journal::Header, Vec<Line>) {
    let r = Reader::new(Cursor::new(bytes.to_vec())).unwrap();
    let h = r.header().clone();
    (h, r.collect::<Result<_, _>>().unwrap())
}

/// The latest instant among `lines`' machine lines: a sample's instant
/// is no stop's bound (version 11), so that a stop built at it can still
/// fall before a sample.
fn latest(lines: &[Line]) -> u64 {
    lines
        .iter()
        .map(|l| match l {
            Line::Read(x) => x.at,
            Line::Released(x) => x.at,
            Line::Dispatch(x) => x.at,
            Line::Sent(x) => x.at,
            Line::Answer(x) => x.at,
            Line::End(x) => x.at,
            Line::Fault(x) => x.at,
            Line::Header(_) | Line::Sample(_) | Line::Trailer(_) => 0,
        })
        .max()
        .unwrap_or(0)
}

fn stop_at(at: u64, class: journal::FaultClass) -> Line {
    Line::Fault(journal::Fault { at, class })
}

/// Decision 18: the source thread's lag on a send path is the harness's — a
/// censored call's, and an observation's cause's — past J undecided, at J
/// the system's; and it lies inside its path.
#[test]
fn a_send_s_lag_is_the_harness_s() {
    use Class::*;
    let goldens = golden_journals();
    let by_name = |n: &str| goldens.iter().find(|g| g.name == n).unwrap();
    // The send of `line`, its hand-off and lag set.
    let lagged = |from: &str, line: u64, handed: u64, lag: u64| {
        let g = by_name(from);
        let (h, mut lines) = read_lines(&g.bytes);
        for x in lines.iter_mut() {
            if let Line::Sent(t) = x
                && t.line == line
            {
                t.handed = handed;
                t.connected = t.connected.max(handed);
                t.lag = lag;
            }
        }
        (write(&h, &lines), g.log.clone())
    };
    let mut cases = Vec::new();
    let classed = [
        // A censored call: its lag alone, then with a hand-off.
        ("censored_written_slowly", 2, 0, J, vec![Root], "fail"),
        (
            "censored_written_slowly",
            2,
            0,
            J + 1,
            vec![Undecided],
            "void:undecided",
        ),
        (
            "censored_written_slowly",
            2,
            100,
            J - 100,
            vec![Root],
            "fail",
        ),
        (
            "censored_written_slowly",
            2,
            100,
            J - 99,
            vec![Undecided],
            "void:undecided",
        ),
        // An observation whose cause's send its thread held.
        (
            "late_cause_by_the_stand",
            2,
            0,
            J,
            vec![Passed, Root],
            "fail",
        ),
        (
            "late_cause_by_the_stand",
            2,
            0,
            J + 1,
            vec![Passed, Undecided],
            "void:undecided",
        ),
    ];
    for (from, line, handed, lag, classes, verdict) in classed {
        let (bytes, log) = lagged(from, line, handed, lag);
        let folded = fold_bytes(&bytes, &log);
        assert_eq!(
            (verdict_name(&folded.verdict), &folded.classes),
            (verdict, &classes),
            "{from}: hand-off {handed}, lag {lag}"
        );
        cases.push(case(
            &format!("{from} {handed} {lag}"),
            &bytes,
            &log,
            &folded,
        ));
    }
    // Its lag past its path: the send left 1,000 µs after it was handed.
    let (bytes, log) = lagged("censored_written_slowly", 2, 0, 1_001);
    let folded = fold_bytes(&bytes, &log);
    match &folded.verdict {
        Verdict::Void(Void::Incoherent { why, .. }) => {
            assert_eq!(*why, "a send's lag past its path")
        }
        other => panic!("{other:?}"),
    }
    cases.push(case("a lag past its path", &bytes, &log, &folded));
    let reached = by_definition(&cases);
    assert!(reached.contains("'undecided_censor'") && reached.contains("'undecided_cause'"));
}

/// Decision 18: a run's stop is its journal's last line — void, no classes,
/// whatever its steps had shown; a gate's refusal the journal's only line,
/// under a header with no T0; and each rule's breach incoherent.
#[test]
fn a_run_s_stop_is_its_journal_s_last_line() {
    use journal::FaultClass as F;
    let goldens = golden_journals();
    let by_name = |n: &str| goldens.iter().find(|g| g.name == n).unwrap();
    let clean = by_name("clean");
    let (h, lines) = read_lines(&clean.bytes);
    let first_end = lines
        .iter()
        .position(|l| matches!(l, Line::End(_)))
        .unwrap();
    let mut cases = Vec::new();
    let mut check = |name: &str, h: &journal::Header, lines: &[Line], log: &Log, want: &str| {
        let bytes = write(h, lines);
        let folded = fold_bytes(&bytes, log);
        match &folded.verdict {
            Verdict::Void(Void::Incoherent { why, .. }) => assert_eq!(*why, want, "{name}"),
            Verdict::Void(Void::Fault { class }) => {
                assert!(class.stops(), "{name}");
                assert_eq!("stopped", want, "{name}");
                assert!(folded.classes.is_empty(), "{name}");
            }
            other => panic!("{name}: {other:?}"),
        }
        cases.push(case(name, &bytes, log, &folded));
    };
    let at = latest(&lines);
    // Stopped mid-run, and after every step ended: void, not pass.
    let mut mid = lines[..=first_end].to_vec();
    mid.push(stop_at(latest(&mid), F::Stalled));
    check("stopped mid-run", &h, &mid, &clean.log, "stopped");
    let mut all = lines.clone();
    all.push(stop_at(at, F::Poisoned));
    check(
        "stopped once every step ended",
        &h,
        &all,
        &clean.log,
        "stopped",
    );
    // A stop after a backstop's fault, naming the struck step.
    let backstop = by_name("backstop");
    let (bh, mut bl) = read_lines(&backstop.bytes);
    bl.push(stop_at(
        latest(&bl),
        F::Dropped {
            line: 2,
            attempt: 1,
        },
    ));
    check(
        "a stop after a backstop",
        &bh,
        &bl,
        &backstop.log,
        "stopped",
    );
    // A gate's refusal: the header with no T0, the fault at 0, alone.
    let unstarted = journal::Header {
        t0: None,
        ..h.clone()
    };
    let gate = stop_at(
        0,
        F::Gate {
            name: journal::Code::Named("stand.namespace_unseen".to_owned()),
        },
    );
    check(
        "a gate refused",
        &unstarted,
        std::slice::from_ref(&gate),
        &clean.log,
        "stopped",
    );
    // The rules' breaches.
    let mut after = mid.clone();
    after.push(lines[first_end + 1].clone());
    check(
        "a line after the run's stop",
        &h,
        &after,
        &clean.log,
        "a line after the run's stop",
    );
    let mut late_gate = lines.clone();
    late_gate.push(stop_at(
        at,
        F::Gate {
            name: journal::Code::Other,
        },
    ));
    check(
        "a gate's refusal after a run's lines",
        &unstarted,
        &late_gate,
        &clean.log,
        "a gate's refusal not the journal's only line",
    );
    // At 0 after lines at 0: only its place breaks the rule.
    let mut at_zero: Vec<Line> = lines
        .iter()
        .take_while(|l| latest(std::slice::from_ref(l)) == 0)
        .cloned()
        .collect();
    assert!(!at_zero.is_empty());
    at_zero.push(stop_at(
        0,
        F::Gate {
            name: journal::Code::Other,
        },
    ));
    check(
        "a gate's refusal after lines at 0",
        &unstarted,
        &at_zero,
        &clean.log,
        "a gate's refusal not the journal's only line",
    );
    check(
        "a gate's refusal under a T0",
        &h,
        &[gate],
        &clean.log,
        "a gate's refusal not the journal's only line",
    );
    check(
        "a gate's refusal past 0",
        &unstarted,
        &[stop_at(
            1,
            F::Gate {
                name: journal::Code::Other,
            },
        )],
        &clean.log,
        "a gate's refusal not the journal's only line",
    );
    check(
        "no T0 and no gate's refusal",
        &unstarted,
        &lines,
        &clean.log,
        "no T0, and no gate's refusal",
    );
    let mut before = lines.clone();
    before.push(stop_at(at - 1, F::Stalled));
    check(
        "a stop before the line above it",
        &h,
        &before,
        &clean.log,
        "a stop before the line above it",
    );
    let mut unread = mid.clone();
    unread.pop();
    unread.push(stop_at(
        latest(&unread),
        F::Held {
            line: 9,
            attempt: 1,
            since: 0,
        },
    ));
    check(
        "a stop naming a line not read",
        &h,
        &unread,
        &clean.log,
        "a stop naming a line not read",
    );
    // Line 3 read and dispatched once, not ended, in the first end's prefix.
    let live = lines[..first_end]
        .iter()
        .rposition(|l| matches!(l, Line::Dispatch(d) if d.line == 3))
        .map(|i| lines[..=i].to_vec())
        .unwrap_or_else(|| lines[..first_end].to_vec());
    let mut out = live.clone();
    out.push(stop_at(
        latest(&out),
        F::Dropped {
            line: 3,
            attempt: 2,
        },
    ));
    check(
        "a stop naming an attempt not out",
        &h,
        &out,
        &clean.log,
        "a stop naming an attempt not out",
    );
    let mut owed = bl.clone();
    owed.pop();
    let fault = owed
        .iter()
        .rposition(|l| matches!(l, Line::Fault(_)))
        .unwrap();
    owed[fault] = stop_at(latest(&owed), F::Stalled);
    check(
        "a backstop's end, a stop for its fault",
        &bh,
        &owed,
        &backstop.log,
        "a backstop's end without its fault",
    );
    let reached = by_definition(&cases);
    for stop in ["stop_stalled", "stop_poisoned", "stop_dropped", "stop_gate"] {
        assert!(reached.contains(&format!("'{stop}'")), "{stop}: {reached}");
    }
}

/// Decision 18: every golden run cut after any of its lines — but between a
/// backstop's end and its fault — and stopped there is void, classed not at
/// all, never incoherent; the definition names the same stop.
#[test]
fn every_run_cut_and_stopped_is_void() {
    use journal::FaultClass as F;
    let mut cases = Vec::new();
    for g in golden_journals() {
        let (h, lines) = read_lines(&g.bytes);
        for cut in 0..=lines.len() {
            let prefix = &lines[..cut];
            if matches!(prefix.last(), Some(Line::End(e)) if e.fault) {
                continue;
            }
            let at = latest(prefix);
            // A step read and dispatched in the prefix, for a class that names
            // one.
            let named = prefix.iter().rev().find_map(|l| match l {
                Line::Dispatch(d) => Some((d.line, d.attempt)),
                _ => None,
            });
            let mut classes = vec![F::Stalled, F::Log(journal::LogFault::Diverged)];
            if let Some((line, attempt)) = named {
                classes.push(F::Held {
                    line,
                    attempt,
                    since: at,
                });
            }
            for class in classes {
                let mut cut_lines = prefix.to_vec();
                cut_lines.push(stop_at(at, class.clone()));
                let bytes = write(&h, &cut_lines);
                let folded = fold_bytes(&bytes, &g.log);
                assert_eq!(
                    folded.verdict,
                    Verdict::Void(Void::Fault {
                        class: class.clone()
                    }),
                    "{} cut at {cut}",
                    g.name
                );
                assert!(folded.classes.is_empty());
                cases.push(case(
                    &format!("{} cut at {cut}", g.name),
                    &bytes,
                    &g.log,
                    &folded,
                ));
            }
        }
    }
    let reached = by_definition(&cases);
    for stop in ["stop_stalled", "stop_log", "stop_held"] {
        assert!(reached.contains(&format!("'{stop}'")), "{stop}: {reached}");
    }
}

/// A never-sent censor's golden journal: a call whose bytes never left, its
/// closing report as `sim` draws it — ready, refused once, on time.
fn never_sent() -> (journal::Header, Vec<Line>, Log) {
    let h = header_j();
    let records = vec![call("read", 1, 0, 0, 0)];
    let ran = run_waking_late(h.clone(), &records, W, &|_| 0, &|_| 0, &|_, _, _| {
        answer(TIMEOUT, None, Judgement::Unknown)
    })
    .unwrap();
    let log = log_of(&h, &records);
    (journal_header(&h, &log), ran.journal, log)
}

/// Fold 11 (ADR-0047 decision 17's amendment): a poll's displacement is its
/// last attempt's, with that attempt's hand-off and its thread's lag — a
/// probe punctual on the grid after one displaced past J, never sent and
/// closed by a ready, refused, on-time report, is a root, its report handed
/// J + 1 late undecided; a last probe displaced J by its wake, a root, its
/// send handed a microsecond later undecided.
#[test]
fn a_poll_s_displacement_is_its_last_attempt_s() {
    use Class::*;
    let h = header_j();
    let records = vec![polling(1, 0, 0, 1_000, 2_500)];
    let ran = run_waking_late(
        h.clone(),
        &records,
        W,
        &|_| 0,
        &|w| if w == 1_000 { J + 1 } else { 0 },
        &|_, attempt, _| {
            if attempt < 3 {
                answer(0, Some(10), Judgement::Unexpected)
            } else {
                answer(TIMEOUT, None, Judgement::Unknown)
            }
        },
    )
    .unwrap();
    let log = log_of(&h, &records);
    let header = journal_header(&h, &log);
    let last = ran
        .journal
        .iter()
        .rev()
        .find_map(|l| match l {
            Line::Dispatch(d) => Some((d.attempt, d.due, d.at)),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        last,
        (3, 2_000, 2_000),
        "the last probe punctual on the grid"
    );
    let mut cases = Vec::new();
    let mut check = |name: &str, lines: &[Line], verdict: &str, class: Class| {
        let bytes = write(&header, lines);
        let folded = fold_bytes(&bytes, &log);
        assert_eq!(
            (verdict_name(&folded.verdict), folded.classes.as_slice()),
            (verdict, [class].as_slice()),
            "{name}"
        );
        cases.push(case(name, &bytes, &log, &folded));
    };
    let report = ran
        .journal
        .iter()
        .find_map(|l| match l {
            Line::Answer(a) => a.unsent.clone(),
            _ => None,
        })
        .expect("sim's closing report");
    assert!(report.handed.is_some() && report.refused >= 1, "{report:?}");
    check(
        "a punctual probe never sent, reported on time",
        &ran.journal,
        "fail",
        Root,
    );
    let mut late = ran.journal.clone();
    reported(&mut late, &|a| {
        a.unsent.as_mut().unwrap().handed = Some(2_000 + J + 1)
    });
    check(
        "its report handed J + 1 late",
        &late,
        "void:undecided",
        Undecided,
    );
    // The last probe displaced J by its wake (due 2,000, sent 2,200).
    let goldens = golden_journals();
    let at_j = goldens
        .iter()
        .find(|g| g.name == "poll_last_probe_displaced_by_j")
        .unwrap();
    let r = Reader::new(Cursor::new(at_j.bytes.clone())).unwrap();
    let (gh, lines): (journal::Header, Vec<Line>) =
        (r.header().clone(), r.collect::<Result<_, _>>().unwrap());
    let bytes = write(&gh, &lines);
    let folded = fold_bytes(&bytes, &at_j.log);
    assert_eq!(folded.classes, vec![Root]);
    let mut handed = lines.clone();
    for l in &mut handed {
        if let Line::Sent(s) = l
            && s.attempt == 3
        {
            s.handed += 1;
            s.connected = s.handed;
            s.at = s.handed;
        }
    }
    let bytes = write(&gh, &handed);
    let folded = fold_bytes(&bytes, &at_j.log);
    assert_eq!(
        (verdict_name(&folded.verdict), folded.classes.as_slice()),
        ("void:undecided", [Undecided].as_slice()),
        "its send handed a microsecond later"
    );
    cases.push(case(
        "its send handed a microsecond later",
        &bytes,
        &at_j.log,
        &folded,
    ));
    by_definition(&cases);
}

/// The report of `lines`, edited.
fn reported(lines: &mut [Line], edit: &dyn Fn(&mut journal::Answer)) {
    for l in lines.iter_mut() {
        if let Line::Answer(a) = l
            && a.unsent.is_some()
        {
            edit(a);
        }
    }
}

/// Decision 19: a never-sent censor's end is its closing report's to decide
/// — a Root iff the attempt was ready, the peer refused it by its own act,
/// and the harness's lateness with the report's hand-off and lag is at most
/// J; undecided otherwise, or for an early reply found late; and the report's
/// own rules, each broken alone, incoherent.
#[test]
fn a_never_sent_censor_is_its_report_s_to_decide() {
    use Class::*;
    let (h, lines, log) = never_sent();
    let report = lines
        .iter()
        .find_map(|l| match l {
            Line::Answer(a) => a.unsent.clone().map(|u| (a.at, u)),
            _ => None,
        })
        .expect("sim's closing report");
    let dispatched = lines
        .iter()
        .find_map(|l| match l {
            Line::Dispatch(d) => Some(d.at),
            _ => None,
        })
        .unwrap();
    assert!(
        report.1.handed.is_some() && report.1.refused >= 1,
        "{report:?}"
    );
    let mut cases = Vec::new();
    let mut check =
        |name: &str, edit: &dyn Fn(&mut Vec<Line>), want: Result<(&str, Class), &str>| {
            let mut l = lines.clone();
            edit(&mut l);
            let bytes = write(&h, &l);
            let folded = fold_bytes(&bytes, &log);
            match (want, &folded.verdict) {
                (Ok((verdict, class)), _) => assert_eq!(
                    (verdict_name(&folded.verdict), folded.classes.as_slice()),
                    (verdict, [class].as_slice()),
                    "{name}"
                ),
                (Err(why), Verdict::Void(Void::Incoherent { why: w, .. })) => {
                    assert_eq!(*w, why, "{name}")
                }
                (Err(why), other) => panic!("{name}: wanted {why}, folded {other:?}"),
            }
            cases.push(case(name, &bytes, &log, &folded));
        };
    let edited = |e: &'static dyn Fn(&mut journal::Answer)| move |l: &mut Vec<Line>| reported(l, e);
    check("ready, refused, on time", &|_| {}, Ok(("fail", Root)));
    check(
        "never ready",
        &edited(&|a| a.unsent.as_mut().unwrap().handed = None),
        Ok(("void:undecided", Undecided)),
    );
    check(
        "never refused",
        &edited(&|a| {
            let u = a.unsent.as_mut().unwrap();
            u.refused = 0;
            u.refused_by = None;
        }),
        Ok(("void:undecided", Undecided)),
    );
    check(
        "its lag at J",
        &edited(&|a| a.unsent.as_mut().unwrap().lag = J),
        Ok(("fail", Root)),
    );
    check(
        "its lag past J",
        &edited(&|a| a.unsent.as_mut().unwrap().lag = J + 1),
        Ok(("void:undecided", Undecided)),
    );
    check(
        "a hand-off and its lag at J",
        &move |l: &mut Vec<Line>| {
            reported(l, &move |a| {
                let u = a.unsent.as_mut().unwrap();
                u.handed = Some(dispatched + 100);
                u.lag = J - 100;
            })
        },
        Ok(("fail", Root)),
    );
    check(
        "a hand-off and its lag past J",
        &move |l: &mut Vec<Line>| {
            reported(l, &move |a| {
                let u = a.unsent.as_mut().unwrap();
                u.handed = Some(dispatched + 100);
                u.lag = J - 99;
            })
        },
        Ok(("void:undecided", Undecided)),
    );
    check(
        "an early reply found late",
        &edited(&|a| {
            a.found = Some(journal::Found {
                absent: a.at - 1,
                deadline: a.at - 1,
                handed: None,
            });
            a.unsent = None;
        }),
        Ok(("void:undecided", Undecided)),
    );
    check(
        "an early reply found in its look's microsecond",
        &edited(&|a| {
            a.found = Some(journal::Found {
                absent: a.at,
                deadline: a.at - 1,
                handed: None,
            });
            a.unsent = None;
        }),
        Ok(("void:undecided", Undecided)),
    );
    check(
        "no report",
        &|l: &mut Vec<Line>| l.retain(|x| !matches!(x, Line::Answer(a) if a.unsent.is_some())),
        Err("a never-sent censor without its closing report"),
    );
    check(
        "two reports",
        &|l: &mut Vec<Line>| {
            let r = l
                .iter()
                .find(|x| matches!(x, Line::Answer(a) if a.unsent.is_some()))
                .cloned()
                .unwrap();
            l.push(r);
        },
        Err("a closing report without its never-sent censor"),
    );
    check(
        "a report at its deadline",
        &edited(&|a| {
            a.at -= 1;
            a.arrived -= 1;
        }),
        Err("a closing report against its censor"),
    );
    check(
        "a refusal's kind with none counted",
        &edited(&|a| a.unsent.as_mut().unwrap().refused = 0),
        Err("a closing report against its path"),
    );
    check(
        "connected, never ready",
        &edited(&|a| {
            let u = a.unsent.as_mut().unwrap();
            u.connected = u.handed;
            u.handed = None;
        }),
        Err("a closing report against its path"),
    );
    check(
        "a lag past its path",
        &edited(&|a| a.unsent.as_mut().unwrap().lag = a.at + 1),
        Err("a closing report against its path"),
    );
    check(
        "a report with an answer's content",
        &edited(&|a| a.status = Some(200)),
        Err("a closing report with an answer's content"),
    );
    let reached = by_definition(&cases);
    for counter in [
        "unsent_root",
        "unsent_unready",
        "unsent_unrefused",
        "unsent_late",
        "unsent_found",
    ] {
        assert!(
            reached.contains(&format!("'{counter}'")),
            "{counter}: {reached}"
        );
    }
    // A report of a sent censor has none to close.
    let sent = golden_journals()
        .into_iter()
        .find(|g| g.name == "censored_written_slowly")
        .unwrap();
    let (sh, mut sl) = read_lines(&sent.bytes);
    let mut r = lines
        .iter()
        .find(|x| matches!(x, Line::Answer(a) if a.unsent.is_some()))
        .cloned()
        .unwrap();
    if let Line::Answer(a) = &mut r {
        a.at = latest(&sl) + 1;
        a.arrived = a.at;
    }
    sl.push(r);
    let folded = fold_bytes(&write(&sh, &sl), &sent.log);
    assert!(
        matches!(&folded.verdict, Verdict::Void(Void::Incoherent { why, .. }) if *why == "a closing report without its never-sent censor"),
        "{:?}",
        folded.verdict
    );
}

/// An admission journaled and folded: its case's name, the journal's bytes,
/// its log, the fold, whether it is consistent.
struct Admitted {
    name: String,
    bytes: Vec<u8>,
    log: Log,
    folded: Folded,
    consistent: bool,
    /// Made by a writer — load-run's admission —, not by a fixture: pinned by
    /// its shape from journal 12 (K2b-7e-6b-2c-2).
    writer: bool,
}

/// Every consistent base and every tamper of the recheck's census, each
/// journaled as a header alone and folded (K2b-7e-2b-3d-3b-3).
fn admissions() -> Vec<Admitted> {
    let log = fixed_log();
    let journaled = |k: u32, a: journal::Admission| {
        let mut h = journal_header(&header_j(), &log);
        h.catch_up = k;
        h.admission = Some(a);
        write(&h, &[])
    };
    let mut out = Vec::new();
    for (name, b) in admission::bases() {
        let (k, a) = admission::consistent(&b);
        let bytes = journaled(k, a);
        out.push(Admitted {
            name: format!("admission: {name}"),
            folded: fold_bytes(&bytes, &log),
            bytes,
            log: log.clone(),
            consistent: true,
            writer: false,
        });
    }
    // The headers load-run's admission journals, pinned there (K2b-7e-2b-3d-3b-4b).
    for (name, bytes) in [
        (
            "no-reader-host-carrier",
            &include_bytes!("../../load-run/golden/admitted/no-reader-host-carrier.jsonl")[..],
        ),
        (
            "nine-sources",
            &include_bytes!("../../load-run/golden/admitted/nine-sources.jsonl")[..],
        ),
        (
            "one-rest-source",
            &include_bytes!("../../load-run/golden/admitted/one-rest-source.jsonl")[..],
        ),
        (
            "replayed-reader",
            &include_bytes!("../../load-run/golden/admitted/replayed-reader.jsonl")[..],
        ),
    ] {
        let header = Reader::new(Cursor::new(bytes.to_vec()))
            .unwrap()
            .header()
            .clone();
        let log = Log {
            sha256: header.log,
            records: 0,
        };
        out.push(Admitted {
            name: format!("admitted by load-run: {name}"),
            folded: fold_bytes(bytes, &log),
            bytes: bytes.to_vec(),
            log,
            consistent: true,
            writer: true,
        });
    }
    for (name, b, tamper, _) in admission::census() {
        let (mut k, mut a) = admission::consistent(&b);
        tamper(&mut k, &mut a);
        let bytes = journaled(k, a);
        out.push(Admitted {
            name: format!("admission: {name}"),
            folded: fold_bytes(&bytes, &log),
            bytes,
            log: log.clone(),
            consistent: false,
            writer: false,
        });
    }
    out
}

/// K2b-7e-2b-3d-3b-3b of ADR-0047 (decision 22): admission's evidence by
/// both folds — consistent, read on; each tamper of the census void by its
/// rule's code, the definition naming the same, every code reached by the
/// definition too.
#[test]
fn admission_s_evidence_folds_as_the_definition_does() {
    let census = admission::census();
    let mut cases = Vec::new();
    let mut tampers = census.iter();
    for a in admissions() {
        if a.consistent {
            assert_eq!(a.folded.verdict, Verdict::Pass, "{}", a.name);
        } else {
            let (_, _, _, why) = tampers.next().unwrap();
            assert_eq!(
                a.folded.verdict,
                Verdict::Void(Void::Incoherent { line: 0, why }),
                "{}",
                a.name
            );
        }
        cases.push(case(&a.name, &a.bytes, &a.log, &a.folded));
    }
    let reached = by_definition(&cases);
    for why in ascetic_ddd_scheduler::recheck::WHYS_10 {
        assert!(reached.contains(&format!("'{why}'")), "{why}: {reached}");
    }
}

/// The journal version from which a pin carries its input's class: a
/// writer's header by its shape, every line by its value less its machine
/// (ADR-0047 K2b-7e-6b-2c-2).
const SHAPED: u64 = 12;

/// The SHA-256 of `bytes`, in hex.
fn sha(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A journal's first line: its header as its writer wrote it.
fn first_line(bytes: &[u8]) -> &[u8] {
    bytes.split(|b| *b == b'\n').next().unwrap()
}

/// A journal's header, as its reader takes it.
fn header_of(bytes: &[u8]) -> journal::Header {
    Reader::new(Cursor::new(bytes.to_vec()))
        .unwrap()
        .header()
        .clone()
}

/// The digest of `header` as the journal's writer writes it.
fn written(header: &journal::Header) -> String {
    sha(first_line(&write(header, &[])))
}

/// A writer's header less its prices (ADR-0047 K2b-7e-6b-2c-2): every model
/// field 0 — `event`'s none and some alike —, each term's cost, rest and
/// bytes, the fit's budget, pool, need and slack. Destructured whole: a field
/// added to any of them is classified before it compiles. What stays is what
/// the folds read as structure — the parts, their sources, phases, counts,
/// holders, staters and bases, the unheld parts, the sources' rows, the memory
/// stated and its limit, what was assumed, the catch-up, the machine.
fn shape(header: &journal::Header) -> journal::Header {
    let mut header = header.clone();
    if let Some(admission) = &mut header.admission {
        let journal::Admission {
            sources: _,
            descriptors: _,
            assumed: _,
            memory,
        } = admission;
        let journal::MemoryFit {
            stated: _,
            origin: _,
            limit: _,
            model,
            terms,
            unheld: _,
            budget,
            pool,
            need,
            slack,
        } = memory;
        let journal::Model {
            ended_cell,
            live_cell,
            barrier,
            record,
            decoder,
            attempt,
            runtime,
            event,
            term,
            row,
            part,
        } = model;
        for price in [
            ended_cell, live_cell, barrier, record, decoder, attempt, runtime, term, row, part,
            budget, pool, need, slack,
        ] {
            *price = 0;
        }
        *event = Some(0);
        for t in terms {
            let journal::MemoryTerm {
                part: _,
                source: _,
                phase: _,
                count: _,
                cost,
                rest,
                bytes,
                held: _,
                stated: _,
                basis: _,
            } = t;
            (*cost, *rest, *bytes) = (0, 0, 0);
        }
    }
    header
}

/// An admission's pinned line at journal `version` (K2b-7e-2b-3d-3b-4a): a
/// consistent one's keyed by the journal's version alone — its rules frozen
/// with it —, a tampered one's by the version and the fold's revision, each by
/// its header's machine revision too (K2b-7e-6b-1a); the verdict and the code,
/// and the input it judged by its digest. From journal 12 (K2b-7e-6b-2c-2) a
/// fixture's input is its header, a writer's its shape — a price is the
/// writer's statement, no rule's —, and each line carries `bare`, its value's
/// digest with the machine at 0, which agrees across machines.
fn pin_at(a: &Admitted, version: u32) -> String {
    let header = first_line(&a.bytes);
    let why = match &a.folded.verdict {
        Verdict::Void(Void::Incoherent { line: 0, why }) => Some(*why),
        _ => None,
    };
    let mut line = serde_json::json!({
        "journal": version,
        "fold": (!a.consistent).then_some(FOLD_REVISION),
        "case": a.name,
        "verdict": verdict_name(&a.folded.verdict),
        "why": why,
    });
    // The header's machine revision, a pin's key beside its journal
    // (K2b-7e-6b-1a): a machine's bump moves every header's digest, so it
    // moves the key too — written only past 5, the lines pinned before it
    // machine 5's.
    let machine = machine_of(header);
    if machine != LEGACY_MACHINE {
        line["machine"] = machine.into();
    }
    if u64::from(version) < SHAPED {
        line["header"] = sha(header).into();
    } else {
        let typed = header_of(&a.bytes);
        let value = if a.writer {
            let value = shape(&typed);
            line["shape"] = written(&value).into();
            value
        } else {
            line["header"] = sha(header).into();
            typed
        };
        line["bare"] = written(&journal::Header {
            machine: 0,
            ..value
        })
        .into();
    }
    line.to_string()
}

/// An admission's pinned line at the journal's version.
fn pin(a: &Admitted) -> String {
    pin_at(a, JOURNAL_VERSION)
}

/// The machine revision the pins written before it named none of: theirs.
const LEGACY_MACHINE: u64 = 5;

/// The machine revision a journal's header names.
fn machine_of(header: &[u8]) -> u64 {
    serde_json::from_slice::<serde_json::Value>(header)
        .ok()
        .and_then(|v| v["header"]["machine"].as_u64())
        .unwrap_or(LEGACY_MACHINE)
}

const ADMISSIONS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/golden/admissions.jsonl");

/// A pinned line's key: its version, its revision where it has one, its case.
fn key(line: &str) -> (String, String, String, String) {
    let v: serde_json::Value = serde_json::from_str(line).unwrap();
    (
        v["journal"].to_string(),
        v["fold"].to_string(),
        v["machine"].as_u64().unwrap_or(LEGACY_MACHINE).to_string(),
        v["case"].to_string(),
    )
}

/// Every case's verdict and why the same across the machine revisions that
/// pinned it (K2b-7e-6b-1a): a machine's bump re-pins its cases under new
/// keys, and no rule may move with it unseen. From journal 12 its value less
/// its machine, `bare`, the same too (K2b-7e-6b-2c-2): a consistent case's
/// verdict and why are a pass and none whatever moved, so the result alone
/// sees no input move beside a machine's bump.
fn agree(file: &str) -> Result<(), String> {
    type Case = (String, String, String);
    type Seen = ((String, String), Option<String>);
    let mut seen: std::collections::BTreeMap<Case, Seen> = std::collections::BTreeMap::new();
    for line in file.lines() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        let case = (
            v["journal"].to_string(),
            v["fold"].to_string(),
            v["case"].to_string(),
        );
        let result = (v["verdict"].to_string(), v["why"].to_string());
        let bare = v.get("bare").map(ToString::to_string);
        match seen.get_mut(&case) {
            None => {
                seen.insert(case, (result, bare));
            }
            Some((r, _)) if *r != result => {
                return Err(format!(
                    "{case:?}: {r:?} under one machine, {result:?} under another"
                ));
            }
            Some((_, Some(b))) if bare.as_ref().is_some_and(|x| x != b) => {
                return Err(format!(
                    "{case:?}: its value less its machine {b} under one machine, {bare:?} under another"
                ));
            }
            Some((_, b)) => {
                if b.is_none() {
                    *b = bare;
                }
            }
        }
    }
    Ok(())
}

/// A pinned line's form at its version (K2b-7e-6b-2c-2): up to journal 11
/// its header's digest alone; from 12 its value's — a fixture's header or a
/// writer's shape, exactly one — and `bare`. A line of no form would leave
/// `agree` nothing to hold.
fn form(v: &serde_json::Value) -> Result<(), String> {
    let has = |k: &str| v.get(k).is_some();
    let shaped = v["journal"].as_u64().is_some_and(|j| j >= SHAPED);
    let formed = if shaped {
        has("bare") && has("header") != has("shape")
    } else {
        has("header") && !has("shape") && !has("bare")
    };
    if formed {
        Ok(())
    } else {
        Err(format!("a line not of its version's form: {v}"))
    }
}

/// Whether `file` pins each of `lines`, one line a key, each of its version's
/// form, a line compared as a value — its keys' order no part of it —, and,
/// under the keys `lines` are made under, nothing else (K2b-7e-6b-2c-2): a
/// line there no longer made is a case retired or renamed, which moves the
/// key. Why not.
fn pinned(file: &str, lines: &[String]) -> Result<(), String> {
    let value =
        |l: &str| serde_json::from_str::<serde_json::Value>(l).map_err(|e| format!("{e}: {l}"));
    let mut keys = std::collections::BTreeSet::new();
    let mut held = Vec::new();
    for line in file.lines() {
        let v = value(line)?;
        form(&v)?;
        if !keys.insert(key(line)) {
            return Err(format!("a key pinned twice: {line}"));
        }
        held.push((line, v));
    }
    let made = lines
        .iter()
        .map(|l| value(l))
        .collect::<Result<Vec<_>, _>>()?;
    if let Some((line, _)) = lines
        .iter()
        .zip(&made)
        .find(|(_, v)| !held.iter().any(|(_, h)| h == *v))
    {
        return Err(format!(
            "not pinned: {line}; a result moved under its key moves the key (JOURNAL_VERSION, \
             FOLD_REVISION, MACHINE_REVISION), then append with the ignored `regenerate_admissions`"
        ));
    }
    let current: std::collections::BTreeSet<_> = lines
        .iter()
        .map(|l| {
            let (journal, fold, machine, _) = key(l);
            (journal, fold, machine)
        })
        .collect();
    match held.iter().find(|(l, v)| {
        let (journal, fold, machine, _) = key(l);
        current.contains(&(journal, fold, machine)) && !made.contains(v)
    }) {
        Some((line, _)) => Err(format!(
            "pinned under a key the admissions are made under, and not made: {line}; a case \
             retired or renamed moves the key"
        )),
        None => Ok(()),
    }
}

/// K2b-7e-2b-3d-3b-4a: every admission's result is pinned, one line a key,
/// the file appended to and never edited (CI's `append-only` holds the
/// latter): a rule's change that moves a result cannot be re-pinned under
/// the same key — a consistent one's moves the journal's version, a
/// tampered one's the fold's revision. A key pinned twice is refused, so a
/// moved result appended under its old key is too.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the pins are a file (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn admissions_are_pinned_one_line_a_key() {
    let lines: Vec<String> = admissions().iter().map(pin).collect();
    let file = std::fs::read_to_string(ADMISSIONS).unwrap();
    assert_eq!(pinned(&file, &lines), Ok(()));
    // K2b-7e-6b-2c-2: under the keys the admissions are made under the file
    // holds what is made and nothing else — a line of a case no longer made is
    // refused, one under another key is not —, a line compared as a value.
    let mut retired: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    retired["case"] = "admission: a case no longer made".into();
    assert!(pinned(&format!("{file}{retired}\n"), &lines).is_err());
    // Retired to a version before 12: its form the header alone, no `bare`.
    retired["journal"] = 9.into();
    retired.as_object_mut().unwrap().remove("bare");
    assert_eq!(pinned(&format!("{file}{retired}\n"), &lines), Ok(()));
    let reordered = {
        let v: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        let fields: Vec<String> = v
            .as_object()
            .unwrap()
            .iter()
            .rev()
            .map(|(k, x)| format!("{}:{x}", serde_json::Value::String(k.clone())))
            .collect();
        format!("{{{}}}", fields.join(","))
    };
    assert_ne!(reordered, lines[0]);
    assert_eq!(
        pinned(&format!("{reordered}\n"), std::slice::from_ref(&lines[0])),
        Ok(())
    );
    // The rule itself: a moved result re-pinned beside its old line under the
    // same key, and one not pinned, each refused.
    let first = &lines[0];
    let moved = first.replace(r#""verdict":"pass""#, r#""verdict":"fail""#);
    assert_ne!(&moved, first);
    let twice = format!("{first}\n{moved}\n");
    assert!(pinned(&twice, std::slice::from_ref(&moved)).is_err());
    assert!(pinned(&format!("{first}\n"), std::slice::from_ref(&moved)).is_err());
    assert_eq!(
        pinned(&format!("{first}\n"), std::slice::from_ref(first)),
        Ok(())
    );
    // K2b-7e-6b-1a: a machine's bump is another key, its case's result the
    // same under it; a result moved with the machine is refused.
    assert_eq!(agree(&file), Ok(()));
    let mut bumped: serde_json::Value = serde_json::from_str(first).unwrap();
    let machine = bumped["machine"].as_u64().unwrap_or(LEGACY_MACHINE);
    bumped["machine"] = (machine + 1).into();
    bumped["header"] = "0".repeat(64).into();
    let bumped = bumped.to_string();
    assert_ne!(key(&bumped), key(first));
    assert_eq!(pinned(&format!("{first}\n{bumped}\n"), &[]), Ok(()));
    assert_eq!(agree(&format!("{first}\n{bumped}\n")), Ok(()));
    let mut changed: serde_json::Value = serde_json::from_str(&bumped).unwrap();
    changed["verdict"] = "fail".into();
    assert!(agree(&format!("{first}\n{changed}\n")).is_err());
    // The machine a header names, as its pin is keyed: 5 where it names none.
    assert_eq!(machine_of(br#"{"header":{"machine":6}}"#), 6);
    assert_eq!(machine_of(br#"{"header":{}}"#), LEGACY_MACHINE);
}

/// K2b-7e-6b-2c-2: from journal 12 a fixture's line carries its header's
/// digest, a writer's its shape's, each its value less its machine; up to 11
/// the header's alone. A line of another form is refused.
#[test]
fn from_journal_12_a_writer_is_pinned_by_its_shape() {
    let all = admissions();
    assert_eq!(all.iter().filter(|a| a.writer).count(), 4);
    for a in &all {
        let at12: serde_json::Value = serde_json::from_str(&pin_at(a, 12)).unwrap();
        assert_eq!(
            (
                at12.get("shape").is_some(),
                at12.get("header").is_some(),
                at12.get("bare").is_some()
            ),
            (a.writer, !a.writer, true),
            "{}",
            a.name
        );
        assert_eq!(form(&at12), Ok(()));
        let at11: serde_json::Value = serde_json::from_str(&pin_at(a, 11)).unwrap();
        assert_eq!(
            (
                at11.get("header").is_some(),
                at11.get("shape").is_some(),
                at11.get("bare").is_some()
            ),
            (true, false, false),
            "{}",
            a.name
        );
        assert_eq!(form(&at11), Ok(()));
    }
    let writer = all.iter().find(|a| a.writer).unwrap();
    let line: serde_json::Value = serde_json::from_str(&pin_at(writer, 12)).unwrap();
    let mut without_bare = line.clone();
    without_bare.as_object_mut().unwrap().remove("bare");
    let mut both = line.clone();
    both["header"] = line["shape"].clone();
    let mut neither = line.clone();
    neither.as_object_mut().unwrap().remove("shape");
    let mut bare_at_11: serde_json::Value = serde_json::from_str(&pin_at(writer, 11)).unwrap();
    bare_at_11["bare"] = line["bare"].clone();
    for broken in [without_bare, both, neither, bare_at_11] {
        assert!(pinned(&format!("{broken}\n"), &[]).is_err(), "{broken}");
    }
}

/// A thing moved in a header; whether it applied to it.
type Edit = fn(&mut journal::Header) -> bool;

/// What the folds read as structure in a header's evidence, each moved alone
/// (K2b-7e-6b-2c-2).
fn structure() -> Vec<(&'static str, Edit)> {
    fn memory(h: &mut journal::Header) -> &mut journal::MemoryFit {
        &mut h.admission.as_mut().unwrap().memory
    }
    vec![
        ("a term's count", |h| {
            memory(h).terms[0].count += 1;
            true
        }),
        ("two terms swapped", |h| {
            memory(h).terms.swap(0, 1);
            true
        }),
        ("a term's source", |h| {
            let t = &mut memory(h).terms[0];
            t.source = Some(t.source.map_or(0, |s| s + 1));
            true
        }),
        ("a term's phase", |h| {
            let t = &mut memory(h).terms[0];
            t.phase = if t.phase == journal::Phase::Fixed {
                journal::Phase::Run
            } else {
                journal::Phase::Fixed
            };
            true
        }),
        ("a term's holder", |h| {
            let t = &mut memory(h).terms[0];
            t.held = if t.held == journal::Held::Built {
                journal::Held::Once
            } else {
                journal::Held::Built
            };
            true
        }),
        ("a term's stater", |h| {
            let t = &mut memory(h).terms[0];
            t.stated = if t.stated == journal::StatedBy::Library {
                journal::StatedBy::Host
            } else {
                journal::StatedBy::Library
            };
            true
        }),
        ("a term's basis", |h| {
            let t = &mut memory(h).terms[0];
            t.basis = if t.basis == journal::Basis::Heap {
                journal::Basis::Outside
            } else {
                journal::Basis::Heap
            };
            true
        }),
        ("an unheld part", |h| {
            memory(h).unheld.push(journal::Part::Reader);
            true
        }),
        ("a source's row", |h| {
            match h.admission.as_mut().unwrap().sources.first_mut() {
                Some(row) => {
                    row.cap += 1;
                    true
                }
                None => false,
            }
        }),
        ("the memory stated", |h| {
            memory(h).stated += 1;
            true
        }),
        ("the limit", |h| {
            let limit = &mut memory(h).limit;
            limit.origin = if limit.origin == journal::LimitOrigin::Read {
                journal::LimitOrigin::Assumed
            } else {
                journal::LimitOrigin::Read
            };
            true
        }),
        ("what was assumed", |h| {
            let assumed = &mut h.admission.as_mut().unwrap().assumed;
            assumed.plan = !assumed.plan;
            true
        }),
        ("the catch-up", |h| {
            h.catch_up += 1;
            true
        }),
        ("the machine", |h| {
            h.machine += 1;
            true
        }),
    ]
}

/// K2b-7e-6b-2c-2: a writer's shape is its header less its prices — every
/// price of each of load-run's four headers moved, its shape is the same and
/// its digest is not; any one thing the folds read as structure moved, the
/// shape moves, each applying to some header.
#[test]
fn a_shape_is_its_header_less_its_prices() {
    let writers: Vec<journal::Header> = admissions()
        .iter()
        .filter(|a| a.writer)
        .map(|a| header_of(&a.bytes))
        .collect();
    let mut applied = std::collections::BTreeSet::new();
    for h in &writers {
        let base = written(&shape(h));
        let mut priced = h.clone();
        {
            let m = &mut priced.admission.as_mut().unwrap().memory;
            let model = &mut m.model;
            for price in [
                &mut model.ended_cell,
                &mut model.live_cell,
                &mut model.barrier,
                &mut model.record,
                &mut model.decoder,
                &mut model.attempt,
                &mut model.runtime,
                &mut model.term,
                &mut model.row,
                &mut model.part,
            ] {
                *price += 1;
            }
            model.event = match model.event {
                Some(_) => None,
                None => Some(16),
            };
            for t in &mut m.terms {
                (t.cost, t.rest, t.bytes) = (t.cost + 1, t.rest + 1, t.bytes + 1);
            }
            (m.budget, m.pool, m.need, m.slack) =
                (m.budget + 1, m.pool + 1, m.need + 1, m.slack + 1);
        }
        assert_eq!(written(&shape(&priced)), base);
        assert_ne!(written(&priced), written(h));
        for (what, edit) in structure() {
            let mut moved = h.clone();
            if edit(&mut moved) {
                assert_ne!(written(&shape(&moved)), base, "{what}");
                applied.insert(what);
            }
        }
    }
    for (what, _) in structure() {
        assert!(
            applied.contains(what),
            "{what}: applied to no writer's header"
        );
    }
}

/// K2b-7e-6b-2c-2: `bare` is a line's value less its machine — one header
/// under two machines, one `bare` and two digests, the lines agreeing; one
/// thing more moved with the machine, another `bare`, the lines refused. For
/// a fixture's header and a writer's.
#[test]
fn bare_is_the_value_less_its_machine() {
    let all = admissions();
    for a in [
        all.iter().find(|a| !a.writer).unwrap(),
        all.iter().find(|a| a.writer).unwrap(),
    ] {
        let at = |edit: &dyn Fn(&mut journal::Header)| -> serde_json::Value {
            let mut h = header_of(&a.bytes);
            edit(&mut h);
            let moved = Admitted {
                name: a.name.clone(),
                bytes: write(&h, &[]),
                log: a.log.clone(),
                folded: a.folded.clone(),
                consistent: a.consistent,
                writer: a.writer,
            };
            serde_json::from_str(&pin_at(&moved, 12)).unwrap()
        };
        let six = at(&|h| h.machine = 6);
        let seven = at(&|h| h.machine = 7);
        let more = at(&|h| {
            h.machine = 7;
            h.catch_up += 1;
        });
        let value = if a.writer { "shape" } else { "header" };
        assert_eq!(six["bare"], seven["bare"], "{}", a.name);
        assert_ne!(six[value], seven[value], "{}", a.name);
        assert_ne!(six["bare"], more["bare"], "{}", a.name);
        assert_eq!(agree(&format!("{six}\n{seven}\n")), Ok(()));
        assert!(agree(&format!("{six}\n{more}\n")).is_err());
    }
}

/// The memory a re-priced fixture states: above any need its draws reach.
const STATED: u64 = 1 << 50;

/// The largest a price is drawn: past every price the library builds — a
/// decoder's 2.6 MB, a judging bound's 6.9 MB (K2b-7e-6b-2c-2).
const DRAWN: u64 = 1 << 28;

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A number of `seed`'s draw, its own for `k`, in [1, 2^28).
fn drawn(seed: u64, k: u64) -> u64 {
    splitmix(seed ^ splitmix(k)) % (DRAWN - 1) + 1
}

/// The model of `seed`'s draw: every field a number of its own.
fn drawn_model(seed: u64) -> journal::Model {
    let at = |k| drawn(seed, k);
    let ended = at(1);
    journal::Model {
        ended_cell: ended,
        live_cell: ended + at(2),
        barrier: at(3),
        record: at(4),
        decoder: at(5),
        attempt: at(6),
        runtime: at(7),
        event: Some(at(8)),
        term: at(9),
        row: at(10),
        part: at(11),
    }
}

/// The prices of `seed`'s draw: every cost and rest the fixture does not tie
/// to the model, a number of its own.
fn drawn_price(seed: u64) -> impl Fn(journal::Part, Option<u32>, u64, u64) -> (u64, u64) {
    move |part, source, _, _| {
        let k = 1_000 + 4 * (64 * part as u64 + source.map_or(63, u64::from));
        (drawn(seed, k), drawn(seed, k + 1))
    }
}

/// A header alone of evidence `a` at catch-up `k`, and its log.
/// Fold 9 (K2b-7e-6b-3): a resend's licence and wake are read from its
/// answer's arrival — a refusal judged 50 µs after it arrived licenses the
/// same resend, the run folding as the hand wrote, by the fold and the
/// definition alike.
#[test]
fn a_resend_is_licensed_from_its_answer_s_arrival() {
    let goldens = golden_journals();
    let g = goldens.iter().find(|g| g.name == "refusal_resent").unwrap();
    let r = Reader::new(Cursor::new(g.bytes.clone())).unwrap();
    let h = r.header().clone();
    let mut lines: Vec<Line> = r.collect::<Result<_, _>>().unwrap();
    let mut judged_later = false;
    for x in &mut lines {
        if let Line::Answer(a) = x
            && a.attempt == 1
            && a.ignored.is_none()
            && !a.censored
        {
            a.at += 50;
            judged_later = true;
        }
    }
    assert!(judged_later);
    let bytes = write(&h, &lines);
    let folded = fold_bytes(&bytes, &g.log);
    assert_eq!(
        (verdict_name(&folded.verdict), &folded.classes),
        (g.verdict, &g.classes),
        "{:?}",
        folded.verdict
    );
    by_definition(&[case("refusal judged later", &bytes, &g.log, &folded)]);
}

/// The identity a fixture-made admission's header carries from journal 12,
/// fixed as load-run's pinned headers' is (ADR-0047 K2b-7e-6b-3, Evolution
/// E6): the command log's own header no longer moves every fixture's pin.
fn fixed_log() -> Log {
    Log {
        sha256: "ab".repeat(32),
        records: 0,
    }
}

fn admission_journal(k: u32, a: journal::Admission) -> (Vec<u8>, Log) {
    let log = fixed_log();
    let mut h = journal_header(&header_j(), &log);
    h.catch_up = k;
    h.admission = Some(a);
    (write(&h, &[]), log)
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

    /// K2b-7e-6b-2c-2, the shape's symmetry: consistent evidence re-priced —
    /// every price drawn to 2^28 — passes the fold, as it passed at the
    /// fixture's prices; the evidence carries the drawn model, the draw not
    /// discarded.
    #[test]
    fn consistent_evidence_re_priced_passes(seed in proptest::prelude::any::<u64>(), which in 0usize..64) {
        let bases = admission::bases();
        let (name, b) = &bases[which % bases.len()];
        let (model, price) = (drawn_model(seed), drawn_price(seed));
        let (k, a) = admission::repriced(b, JOURNAL_VERSION, model, &price, STATED);
        proptest::prop_assert_eq!(a.memory.model, model);
        let (bytes, log) = admission_journal(k, a);
        proptest::prop_assert_eq!(fold_bytes(&bytes, &log).verdict, Verdict::Pass, "{}", name);
    }
}

/// The same symmetry by definition: re-priced consistent evidence passes
/// `verdict.py` as it passes the fold (K2b-7e-6b-2c-2).
#[test]
fn the_definition_passes_evidence_re_priced() {
    let cases: Vec<serde_json::Value> = admission::bases()
        .iter()
        .zip(1u64..)
        .map(|((name, b), seed)| {
            let (model, price) = (drawn_model(seed), drawn_price(seed));
            let (k, a) = admission::repriced(b, JOURNAL_VERSION, model, &price, STATED);
            let (bytes, log) = admission_journal(k, a);
            let folded = fold_bytes(&bytes, &log);
            assert_eq!(folded.verdict, Verdict::Pass, "{name}");
            case(&format!("re-priced: {name}"), &bytes, &log, &folded)
        })
        .collect();
    by_definition(&cases);
}

/// The JSON paths where `a` and `b` differ.
fn paths(
    a: &serde_json::Value,
    b: &serde_json::Value,
    at: &str,
) -> std::collections::BTreeSet<String> {
    use serde_json::Value;
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => x
            .keys()
            .chain(y.keys())
            .flat_map(|k| {
                paths(
                    x.get(k).unwrap_or(&Value::Null),
                    y.get(k).unwrap_or(&Value::Null),
                    &format!("{at}.{k}"),
                )
            })
            .collect(),
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => x
            .iter()
            .zip(y)
            .enumerate()
            .flat_map(|(i, (p, q))| paths(p, q, &format!("{at}.{i}")))
            .collect(),
        _ if a == b => std::collections::BTreeSet::new(),
        _ => std::collections::BTreeSet::from([at.to_owned()]),
    }
}

/// K2b-7e-6b-2c-2: the mask and the draws that execute its symmetry are one
/// set — two draws apart in every number they draw, the headers differ
/// exactly where the shape masks, and their shapes are one. A price added to
/// the evidence and masked but never drawn, or drawn and never masked, is
/// red here.
#[test]
fn the_shape_masks_exactly_what_the_draws_move() {
    let b = admission::base();
    let header = |seed| {
        let (model, price) = (drawn_model(seed), drawn_price(seed));
        let (k, a) = admission::repriced(&b, JOURNAL_VERSION, model, &price, STATED);
        header_of(&admission_journal(k, a).0)
    };
    let (one, two) = (header(1), header(2));
    let json = |h: &journal::Header| serde_json::to_value(h).unwrap();
    let drawn = paths(&json(&one), &json(&two), "");
    let masked = paths(&json(&two), &json(&shape(&two)), "");
    assert!(!drawn.is_empty());
    assert_eq!(drawn, masked);
    assert_eq!(written(&shape(&one)), written(&shape(&two)));
}

/// Appends the admissions' lines not pinned yet, refusing to change one
/// pinned under its key. Run only on purpose.
#[test]
#[ignore = "appends to golden/admissions.jsonl"]
#[expect(
    clippy::disallowed_methods,
    reason = "the pins are a file (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn regenerate_admissions() {
    let mut file = std::fs::read_to_string(ADMISSIONS).unwrap_or_default();
    for a in admissions() {
        let line = pin(&a);
        match file.lines().find(|l| key(l) == key(&line)) {
            Some(l) => assert_eq!(
                serde_json::from_str::<serde_json::Value>(l).unwrap(),
                serde_json::from_str::<serde_json::Value>(&line).unwrap(),
                "a pinned line changed under its key"
            ),
            None => {
                file.push_str(&line);
                file.push('\n');
            }
        }
    }
    std::fs::write(ADMISSIONS, file).unwrap();
}

/// A sample at `at`, every group unread (version 11).
fn sample_at(at: u64) -> Line {
    use journal::{Allocator, AllocatorState, Live, Reading, Sample, SampleWhy, Unread};
    Line::Sample(Box::new(Sample {
        why: SampleWhy::Due,
        at,
        due: at,
        skipped: 0,
        process: Reading::Unread(Unread::Absent),
        cgroup: Reading::Unread(Unread::Absent),
        host: Reading::Unread(Unread::Absent),
        live: Live {
            turn: at,
            wakes: None,
            pending: 0,
            past_deadline: 0,
            alive: 0,
            cells: 0,
            judging_since: None,
            sockets: None,
            full: 0,
            waited: 0,
        },
        allocator: Allocator {
            state: AllocatorState::Unstated,
            name: None,
            in_use: None,
            free: None,
            mapped: None,
            chunks: None,
            took: 0,
        },
    }))
}

/// K2b-7e-2b-3e-1 of ADR-0047 (decision 22): a sample changes no fold — one
/// inserted before, between and after every line of every golden run, of a
/// run stopped mid-run and once every step ended, of a backstop's, of a
/// gate's refusal, at instant 0, one past the line before it and at u64's
/// top, the journal resealed: each fold's verdict and classes the run's
/// without it, the definition's the same.
#[test]
fn a_sample_changes_no_fold() {
    use journal::FaultClass as F;
    let goldens = golden_journals();
    let mut bases: Vec<(String, journal::Header, Vec<Line>, Log)> = goldens
        .iter()
        .map(|g| {
            let (h, lines) = read_lines(&g.bytes);
            (g.name.clone(), h, lines, g.log.clone())
        })
        .collect();
    let clean = goldens.iter().find(|g| g.name == "clean").unwrap();
    let (h, lines) = read_lines(&clean.bytes);
    let first_end = lines
        .iter()
        .position(|l| matches!(l, Line::End(_)))
        .unwrap();
    let mut mid = lines[..=first_end].to_vec();
    mid.push(stop_at(latest(&mid), F::Stalled));
    bases.push(("stopped mid-run".into(), h.clone(), mid, clean.log.clone()));
    let mut all = lines.clone();
    all.push(stop_at(latest(&lines), F::Poisoned));
    bases.push((
        "stopped once every step ended".into(),
        h.clone(),
        all,
        clean.log.clone(),
    ));
    let unstarted = journal::Header {
        t0: None,
        ..h.clone()
    };
    let gate = stop_at(
        0,
        F::Gate {
            name: journal::Code::Named("stand.namespace_unseen".to_owned()),
        },
    );
    bases.push((
        "a gate refused".into(),
        unstarted,
        vec![gate],
        clean.log.clone(),
    ));
    let mut cases = Vec::new();
    let mut checked = 0;
    for (name, h, lines, log) in &bases {
        let plain = fold_bytes(&write(h, lines), log);
        for p in 0..=lines.len() {
            let before = latest(&lines[..p]);
            for at in [0, before.saturating_add(1), u64::MAX] {
                let mut with = lines.clone();
                with.insert(p, sample_at(at));
                let bytes = write(h, &with);
                let folded = fold_bytes(&bytes, log);
                assert_eq!(
                    (&folded.verdict, &folded.classes),
                    (&plain.verdict, &plain.classes),
                    "{name}: a sample at {at} before line {p}"
                );
                cases.push(case(
                    &format!("{name}, a sample at {at} before {p}"),
                    &bytes,
                    log,
                    &folded,
                ));
                checked += 1;
            }
        }
    }
    assert!(checked > 300, "{checked}");
    let reached = by_definition(&cases);
    assert!(reached.contains("verdicts agree"), "{reached}");
}
