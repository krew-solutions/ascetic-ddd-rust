//! K1a of ADR-0047: the machine in virtual time — the release rule, binding at
//! read, the strengths, barriers by prefix, captures in their producers' cells,
//! retries by safety, the backstop.

// The command log's fixture reads its corpus's directory; the lint gate refuses
// files to the machine, not to its tests (ADR-0047 K1e-3).
#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::sync::Arc;

use ascetic_ddd_command_log::record::{Dep, Header, On, Record, Safety};
use ascetic_ddd_command_log::validate::NoHost;
use ascetic_ddd_scheduler::machine::{
    Captured, Critical, End, Entry, GRACE, Input, Judgement, Machine, Output, Seen, Skip,
};
use ascetic_ddd_scheduler::order::Ordered;
use ascetic_ddd_scheduler::sim::{Attempt, Conduct, run};
use fixture::*;

/// A group's update, writing its ETag.
fn writer(g: u64, n: u32, at: u64) -> Record {
    acting(
        step(id("group", g, "update", n), at),
        rest(
            "update",
            vec![ascetic_ddd_command_log::record::Value::Literal(
                g.to_string(),
            )],
        ),
    )
}

/// A group's read, sending the ETag `from` captured.
fn reader(
    g: u64,
    n: u32,
    at: u64,
    from: &ascetic_ddd_command_log::record::StepId,
    on: On,
) -> Record {
    after(
        acting(
            step(id("group", g, "read", n), at),
            read_etag("read", g, from),
        ),
        from,
        on,
    )
}

/// What a step's expected answer captures: every slot it declares.
fn captures(r: &Record) -> Vec<Captured> {
    r.capture
        .iter()
        .map(|c| Captured {
            subject: c.subject.clone(),
            slot: c.slot.clone(),
            value: b"v".to_vec(),
        })
        .collect()
}

fn expected_after(latency: u64) -> impl Fn(u64, u32, &Record) -> Attempt {
    move |_, _, r| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(latency),
        judgement: Judgement::Expected(captures(r)),
        conduct: Conduct::default(),
    }
}

fn entry(entries: &[Entry], line: u64) -> &Entry {
    entries.iter().find(|e| e.line == line).unwrap()
}

/// Under zero latencies a clean log releases every step at its plan: `feasible`
/// leaves the release rule nothing to add (ADR-0047 decision 3). A reader of a
/// writer that captured nothing is skipped for it, as decision 5 says.
#[test]
fn a_clean_log_at_zero_latency_runs_on_its_plan() {
    let mut clean = 0;
    for (name, records) in fixture::corpus::logs() {
        let report = run_with(fixture::corpus::corpus_header(), &records, &NoHost, 1_000);
        if !report.violations.is_empty() {
            continue;
        }
        clean += 1;
        let ran = run(
            fixture::corpus::corpus_header(),
            &records,
            W,
            &expected_after(0),
        )
        .unwrap();
        assert_eq!(ran.entries.len(), records.len(), "{name}");
        for (e, r) in ran.entries.iter().zip(&records) {
            match &e.end {
                End::Expected => assert_eq!(e.intended, r.at, "{name} line {}", e.line),
                End::Skipped(Skip::MissingCapture(_)) => {}
                other => panic!("{name} line {}: {other:?}", e.line),
            }
        }
    }
    assert!(clean > 50, "{clean} clean logs");
}

/// A latency drawn from a key of (line, attempt), up to 2 ms.
fn scripted(line: u64, attempt: u32, r: &Record) -> Attempt {
    let k = ascetic_ddd_faker::Key::root(ascetic_ddd_faker::Seed(47))
        .at(line)
        .at(u64::from(attempt));
    Attempt {
        code: None,
        after: None,
        sent_after: k.child("sent").unit().raw() % 200,
        answer_after: Some(k.child("answer").unit().raw() % 2_000),
        judgement: Judgement::Expected(captures(r)),
        conduct: Conduct::default(),
    }
}

/// Decision 2's executor: bindings, critical dependencies, intended instants
/// and ends are the same however far ahead the machine reads.
#[test]
fn bindings_and_releases_do_not_depend_on_the_read_ahead() {
    for (name, records) in fixture::corpus::logs() {
        let report = run_with(fixture::corpus::corpus_header(), &records, &NoHost, 1_000);
        if !report.violations.is_empty() {
            continue;
        }
        let at = |l: u64| {
            run(fixture::corpus::corpus_header(), &records, l, &scripted)
                .unwrap()
                .entries
                .into_iter()
                .map(|e| (e.line, e.end, e.intended, e.bound, e.critical))
                .collect::<Vec<_>>()
        };
        let all = at(u64::MAX / 4);
        assert_eq!(at(0), all, "{name} at L = 0");
        assert_eq!(at(W / 2), all, "{name} at L = W/2");
        // A step goes out at its release, and never before it is read.
        let ran = run(fixture::corpus::corpus_header(), &records, 0, &scripted).unwrap();
        for e in &ran.entries {
            assert!(
                e.released >= e.read && e.released >= e.intended,
                "{name} {e:?}"
            );
            if let Some(d) = e.dispatched {
                assert_eq!(d, e.released, "{name} line {}", e.line);
            }
        }
    }
}

fn header_with(safety: Safety) -> Header {
    let mut h = header();
    for o in &mut h.operations {
        o.safety = safety;
    }
    h
}

/// The strengths (decision 6): `Sent` at the dependency's first send, `Settled`
/// at its end, `Expected` at an expected end, and a step never sent meets
/// `Sent` and `Settled` at its end.
#[test]
fn a_dependency_is_met_by_its_strength() {
    let (a, b, c) = (
        call("read", 1, 0, 0, 0),
        id("device", 2, "seen", 0),
        id("device", 3, "seen", 0),
    );
    let after_a = |on: On| vec![a.clone(), after(step(b.clone(), 10), &a.step, on)];
    // a sends at 50 and answers at 150.
    let slow = |line: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: if line == 2 { 50 } else { 0 },
        answer_after: Some(if line == 2 { 100 } else { 0 }),
        judgement: Judgement::Expected(vec![]),
        conduct: Conduct::default(),
    };
    let sent = run(header(), &after_a(On::Sent), W, &slow).unwrap();
    assert_eq!(entry(&sent.entries, 3).intended, 50);
    assert_eq!(entry(&sent.entries, 3).critical, Some(Critical::Step(2)));
    let settled = run(header(), &after_a(On::Settled), W, &slow).unwrap();
    assert_eq!(entry(&settled.entries, 3).intended, 150);
    // An unexpected end does not meet `Expected`: the dependent is skipped.
    let refused = |_: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(100),
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    let skipped = run(header(), &after_a(On::Expected), W, &refused).unwrap();
    assert_eq!(
        entry(&skipped.entries, 3).end,
        End::Skipped(Skip::Dependency(2))
    );
    // A skipped step meets `Sent` at its skip: its dependent is sent.
    let chain = [
        a.clone(),
        after(step(b.clone(), 10), &a.step, On::Expected),
        after(step(c.clone(), 20), &b, On::Sent),
    ];
    let ran = run(header(), &chain, W, &refused).unwrap();
    assert_eq!(
        entry(&ran.entries, 3).end,
        End::Skipped(Skip::Dependency(2))
    );
    assert_eq!(entry(&ran.entries, 4).intended, 100);
    assert!(entry(&ran.entries, 4).dispatched.is_some());
}

/// A barrier waits for the members read before it, by prefix (decision 8): a
/// member read after it that finishes first does not release it.
#[test]
fn a_barrier_waits_for_its_members_by_prefix() {
    let member = |n: u64, at: u64| step(id("device", n, "managed", 0), at);
    let holder = Record {
        after: vec![Dep::Each {
            kind: "device".into(),
            scope: vec![7],
            label: "managed".into(),
            n: 0,
            on: On::Settled,
            count: None,
        }],
        ..step(id("group", 1, "report", 0), 20)
    };
    let records = [member(1, 0), member(2, 10), holder, member(3, 30)];
    // The first member answers at 500, the others at once.
    let script = |line: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(if line == 2 { 500 } else { 0 }),
        judgement: Judgement::Expected(vec![]),
        conduct: Conduct::default(),
    };
    let ran = run(header(), &records, W, &script).unwrap();
    let h = entry(&ran.entries, 4);
    assert_eq!(h.intended, 500);
    assert_eq!(h.critical, Some(Critical::Member(2)));
}

/// A captured value lives in its producer's cell (decision 5): a reader whose
/// producer's answer did not give it is skipped for it.
#[test]
fn a_reader_takes_its_value_from_its_producer() {
    let w = captures_etag(writer(1, 0, 0), 1);
    let r = reader(1, 0, 20, &w.step, On::Expected);
    let ran = run(header(), &[w.clone(), r.clone()], W, &expected_after(5)).unwrap();
    assert_eq!(entry(&ran.entries, 3).end, End::Expected);
    let silent = |_: u64, _: u32, _: &Record| Attempt::expected(5);
    let ran = run(header(), &[w, r], W, &silent).unwrap();
    assert_eq!(
        entry(&ran.entries, 3).end,
        End::Skipped(Skip::MissingCapture(2))
    );
}

/// A stale read on purpose takes its own producer's value, not the slot's
/// latest: the value lives in the producer's cell (decision 5).
#[test]
fn a_stale_read_takes_its_producer_s_value() {
    let w0 = captures_etag(writer(1, 0, 0), 1);
    let w1 = after(captures_etag(writer(1, 1, 10), 1), &w0.step, On::Settled);
    let stale = deviating(reader(1, 0, 20, &w0.step, On::Expected), "stale");
    let report = run_with(
        header(),
        &[w0.clone(), w1.clone(), stale.clone()],
        &NoHost,
        1_000,
    );
    assert!(report.violations.is_empty(), "{:?}", report.violations);
    let by_line = |line: u64, _: u32, r: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(1),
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
    };
    let ran = run(header(), &[w0, w1, stale], W, &by_line).unwrap();
    let (_, _, _, captured) = ran.dispatches.iter().find(|d| d.1 == 4).unwrap();
    assert_eq!(
        captured.iter().map(|c| c.value.clone()).collect::<Vec<_>>(),
        vec![b"2".to_vec()]
    );
}

/// Retries by safety (decision 11): a certified refusal is resent unless the
/// operation is never resent; an unknown outcome only when it is idempotent.
#[test]
fn an_attempt_is_resent_by_its_safety() {
    let records = [call("read", 1, 0, 0, 0)];
    let first = |j: Judgement| {
        move |_: u64, attempt: u32, _: &Record| Attempt {
            code: None,
            after: None,
            sent_after: 0,
            answer_after: Some(10),
            judgement: if attempt == 1 {
                j.clone()
            } else {
                Judgement::Expected(vec![])
            },
            conduct: Conduct::default(),
        }
    };
    let ends = |safety: Safety, j: Judgement| {
        let ran = run(header_with(safety), &records, W, &first(j)).unwrap();
        let e = entry(&ran.entries, 2).clone();
        (e.end, e.attempts)
    };
    assert_eq!(
        ends(Safety::Never, Judgement::NotTaken),
        (End::Unexpected, 1)
    );
    assert_eq!(
        ends(Safety::NotTaken, Judgement::NotTaken),
        (End::Expected, 2)
    );
    assert_eq!(
        ends(Safety::NotTaken, Judgement::Unknown),
        (End::Unknown, 1)
    );
    assert_eq!(
        ends(Safety::Idempotent, Judgement::Unknown),
        (End::Expected, 2)
    );
}

/// A bus step has one attempt: an unknown outcome reported before its deadline
/// is its end, never resent — the producer retries inside the channel's
/// timeout, the harness never (ADR-0047 decision 25).
#[test]
fn a_bus_step_is_never_resent() {
    let records = [message(step(id("device", 1, "fact", 0), 0), "lifecycle", 1)];
    let script = |_: u64, attempt: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(10),
        judgement: if attempt == 1 {
            Judgement::Unknown
        } else {
            Judgement::Expected(vec![])
        },
        conduct: Conduct::default(),
    };
    let ran = run(header(), &records, W, &script).unwrap();
    let e = entry(&ran.entries, 2);
    assert_eq!((e.end.clone(), e.attempts), (End::Unknown, 1));
    assert_eq!(ran.dispatches.len(), 1);
}

/// Decision 15: a resend waits for the later of its answer's `Retry-After`
/// and the profile's floor, and none leaves J or less before its deadline: the
/// step ends as it stands instead; a poll's unknown answer takes its grid's next
/// point, no sooner than its `Retry-After`.
#[test]
fn a_resend_waits_and_never_crowds_its_deadline() {
    let records = [call("read", 1, 0, 0, 0)];
    let refused = |j: Judgement, after: Option<u64>| {
        move |_: u64, attempt: u32, _: &Record| Attempt {
            code: None,
            after: if attempt == 1 { after } else { None },
            sent_after: 0,
            // The resend answered at once, within the tightest deadline.
            answer_after: Some(if attempt == 1 { 10 } else { 1 }),
            judgement: if attempt == 1 {
                j.clone()
            } else {
                Judgement::Expected(vec![])
            },
            conduct: Conduct::default(),
        }
    };
    let second = |safety: Safety, timeout: u64, jitter: u64, j: Judgement, after: Option<u64>| {
        let mut h = header_with(safety);
        h.operations.iter_mut().for_each(|o| o.timeout = timeout);
        h.profile.jitter = jitter;
        let ran = run(h, &records, W, &refused(j, after)).unwrap();
        let e = entry(&ran.entries, 2).clone();
        let at = ran
            .dispatches
            .iter()
            .find(|d| d.1 == 2 && d.2 == 2)
            .map(|d| d.0);
        (e.end, at)
    };
    let (t, floor) = (10_000_000, RESEND);
    // Answered at 10: resent at 10 plus the floor, or plus a longer Retry-After.
    for j in [Judgement::NotTaken, Judgement::Unknown] {
        assert_eq!(
            second(Safety::Idempotent, t, 0, j.clone(), None),
            (End::Expected, Some(10 + floor))
        );
        assert_eq!(
            second(Safety::Idempotent, t, 0, j.clone(), Some(floor / 2)),
            (End::Expected, Some(10 + floor))
        );
        assert_eq!(
            second(Safety::Idempotent, t, 0, j, Some(3 * floor)),
            (End::Expected, Some(10 + 3 * floor))
        );
    }
    // Not before the deadline by more than J: never resent, ended as it stood.
    let deadline = 10 + floor + 5;
    assert_eq!(
        second(Safety::NotTaken, deadline, 4, Judgement::NotTaken, None),
        (End::Expected, Some(10 + floor))
    );
    assert_eq!(
        second(Safety::NotTaken, deadline, 5, Judgement::NotTaken, None),
        (End::Unexpected, None)
    );
    assert_eq!(
        second(Safety::Idempotent, deadline, 5, Judgement::Unknown, None),
        (End::Unknown, None)
    );
    assert_eq!(
        second(
            Safety::Idempotent,
            t,
            0,
            Judgement::Unknown,
            Some(u64::MAX / 4)
        ),
        (End::Unknown, None)
    );
    // A poll's unknown, not yet: the grid's next point; its Retry-After, if
    // later.
    let polled = |after: Option<u64>| {
        let poll = polling(1, 0, 0, 1_000, 100_000);
        let ran = run(header(), &[poll], W, &refused(Judgement::Unknown, after)).unwrap();
        let e = entry(&ran.entries, 2).clone();
        let at = ran
            .dispatches
            .iter()
            .find(|d| d.1 == 2 && d.2 == 2)
            .map(|d| d.0);
        (e.end, at)
    };
    assert_eq!(polled(None), (End::Expected, Some(1_000)));
    assert_eq!(polled(Some(2_500)), (End::Expected, Some(2_510)));
}

/// A handler that never reports ends its step unknown at the backstop, the
/// harness's fault (decision 4).
#[test]
fn a_silent_handler_is_the_harness_s_fault() {
    let r = Arc::new(call("read", 1, 0, 0, 0));
    let mut m = Machine::new(Arc::new(header()), W).unwrap();
    let out = m.step(0, Input::Line { line: 2, record: r }).unwrap();
    let deadline = out
        .iter()
        .find_map(|o| match o {
            Output::Dispatch { deadline, .. } => Some(*deadline),
            _ => None,
        })
        .unwrap();
    // Not before the grace has passed.
    let early = m
        .step(deadline.saturating_add(GRACE) - 1, Input::Wake)
        .unwrap();
    assert!(!early.iter().any(|o| matches!(o, Output::Ended(_))));
    let out = m.step(deadline.saturating_add(GRACE), Input::Wake).unwrap();
    let ended = out
        .iter()
        .find_map(|o| match o {
            Output::Ended(e) => Some(e.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!((ended.end, ended.fault), (End::Unknown, true));
}

/// Inputs of one instant are taken in (line, kind) order whatever order they
/// arrived in (decision 4).
#[test]
fn inputs_of_one_instant_are_taken_in_one_order() {
    let inputs = |order: &[usize]| {
        let all = [
            Input::Ended {
                line: 3,
                attempt: 1,
                judgement: Judgement::Unknown,
                seen: Seen::default(),
                arrived: 10,
            },
            // K2b-7e-6b-2: an arrival between its attempt's Sent and its
            // end, whatever order they came in.
            Input::Arrived {
                line: 3,
                attempt: 1,
            },
            Input::Sent {
                line: 3,
                attempt: 1,
                decorated: 0,
                handed: 0,
                connected: 0,
                lag: 0,
            },
            Input::Wake,
            Input::Sent {
                line: 2,
                attempt: 1,
                decorated: 0,
                handed: 0,
                connected: 0,
                lag: 0,
            },
        ];
        let mut q = Ordered::new();
        for &i in order {
            q.push(10, all[i].clone());
        }
        q.push(5, Input::Wake);
        let mut popped = Vec::new();
        while let Some(x) = q.pop(10) {
            popped.push(x);
        }
        popped
    };
    let canonical = inputs(&[0, 1, 2, 3, 4]);
    // The inputs themselves, not their ranks: a rank swapped keeps the
    // ranks' order.
    let line_3: Vec<&str> = canonical
        .iter()
        .filter(|(_, i)| i.line() == 3)
        .map(|(_, i)| match i {
            Input::Sent { .. } => "sent",
            Input::Arrived { .. } => "arrived",
            Input::Ended { .. } => "ended",
            _ => "other",
        })
        .collect();
    assert_eq!(line_3, vec!["sent", "arrived", "ended"]);
    for order in [[4, 3, 2, 1, 0], [1, 4, 3, 0, 2], [2, 0, 4, 3, 1]] {
        assert_eq!(inputs(&order), canonical);
    }
    assert_eq!(canonical.first().map(|x| x.0), Some(5));
}

/// A line read after its intended instant is released when it is read, and
/// the gap is the reader's (decision 3: `released = max(intended, read)`).
#[test]
fn a_line_read_late_is_released_when_read() {
    let r = Arc::new(call("read", 1, 0, 10, 0));
    let mut m = Machine::new(Arc::new(header()), W).unwrap();
    m.step(0, Input::Wake).unwrap();
    let out = m.step(100, Input::Line { line: 2, record: r }).unwrap();
    assert!(out.iter().any(|o| matches!(
        o,
        Output::Dispatch {
            line: 2,
            attempt: 1,
            ..
        }
    )));
    m.step(
        105,
        Input::Arrived {
            line: 2,
            attempt: 1,
        },
    )
    .unwrap();
    let out = m
        .step(
            105,
            Input::Ended {
                line: 2,
                attempt: 1,
                judgement: Judgement::Expected(vec![]),
                seen: Seen::default(),
                arrived: 105,
            },
        )
        .unwrap();
    let e = out
        .iter()
        .find_map(|o| match o {
            Output::Ended(e) => Some(e.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        (e.intended, e.read, e.released, e.dispatched),
        (10, 100, 100, Some(100))
    );
}

/// Of dependencies already failed when a line is read, the skip names the one
/// that ended first.
#[test]
fn a_skip_names_the_dependency_that_failed_first() {
    let (a, b) = (call("read", 1, 0, 0, 0), call("read", 2, 0, 10, 0));
    let c = after(
        after(
            step(id("device", 3, "seen", 0), 1_000),
            &a.step,
            On::Expected,
        ),
        &b.step,
        On::Expected,
    );
    let refused = |line: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(if line == 2 { 500 } else { 100 }),
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    let ran = run(header(), &[a, b, c], 0, &refused).unwrap();
    assert_eq!(
        entry(&ran.entries, 4).end,
        End::Skipped(Skip::Dependency(3))
    );
}

/// An observation's polls keep to their grid, `every` apart, never twice at
/// one instant, though each answer comes at once (decision 11).
#[test]
fn polls_keep_to_their_grid() {
    let r = polling(1, 0, 0, 100, 450);
    let not_yet = |_: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(0),
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    let ran = run(header(), &[r], W, &not_yet).unwrap();
    let at: Vec<u64> = ran.dispatches.iter().map(|d| d.0).collect();
    assert_eq!(at, vec![0, 100, 200, 300, 400]);
    assert_eq!(entry(&ran.entries, 2).end, End::Unknown);
}

/// Decision 21: an observation read late polls on its plan's grid, the
/// validator's `at + k·every`, its points before the release passed over —
/// not on a grid of its own from its release; and released on a point, it is
/// not polled twice there.
#[test]
fn an_observation_read_late_polls_on_its_plan_s_grid() {
    use ascetic_ddd_scheduler::sim::run_reading;
    let not_yet = |_: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(0),
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    let polls = |read: u64| {
        let r = polling(1, 0, 0, 100, 1_000);
        let ran = run_reading(header(), &[r], 0, &|_| read, &not_yet).unwrap();
        ran.dispatches.iter().map(|d| d.0).collect::<Vec<u64>>()
    };
    // Read at 250: released then, the plan's grid from 300 — not 350, 450.
    assert_eq!(polls(250), vec![250, 300, 400, 500, 600, 700, 800, 900]);
    // Read on a point, 600: polled there once, then 700.
    assert_eq!(polls(600), vec![600, 700, 800, 900]);
}

/// Decision 21: two observations read late together keep their own plan's
/// phases — anchored at the release they would share one grid for life.
#[test]
fn observations_read_late_together_keep_their_own_grids() {
    use ascetic_ddd_scheduler::sim::run_reading;
    let not_yet = |_: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(0),
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    let records = [polling(1, 0, 0, 100, 1_000), polling(2, 0, 50, 100, 1_000)];
    // Both read at 620: a line is read at `at − L + lag`.
    let ran = run_reading(
        header(),
        &records,
        0,
        &|line| if line == 2 { 620 } else { 570 },
        &not_yet,
    )
    .unwrap();
    let of = |line: u64| -> Vec<u64> {
        ran.dispatches
            .iter()
            .filter(|d| d.1 == line)
            .map(|d| d.0)
            .collect()
    };
    assert_eq!(of(2), vec![620, 700, 800, 900]);
    assert_eq!(of(3), vec![620, 650, 750, 850, 950]);
}

/// A holder awaiting its barrier as expected is skipped when a member read
/// before it ended otherwise — at that end, and not before the holder was read
/// (decision 6, `vectors/schedule.py`) — whatever the members before that one
/// are still doing: m1 refused at 10, m0 answering only at 50, the holder read
/// at 20 is skipped at 20, its journal's instants no earlier than its read.
#[test]
fn a_holder_is_skipped_by_a_member_failed_past_the_prefix() {
    let member = |n: u64, at: u64| step(id("device", n, "m", 0), at);
    let holder = Record {
        after: vec![Dep::Each {
            kind: "device".into(),
            scope: vec![7],
            label: "m".into(),
            n: 0,
            on: On::Expected,
            count: None,
        }],
        ..step(id("group", 1, "report", 0), 20)
    };
    let records = [member(1, 0), member(2, 5), holder];
    let script = |line: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(if line == 2 { 50 } else { 5 }),
        judgement: if line == 3 {
            Judgement::Unexpected
        } else {
            Judgement::Expected(vec![])
        },
        conduct: Conduct::default(),
    };
    let ran = run(header(), &records, 0, &script).unwrap();
    let h = entry(&ran.entries, 4);
    assert_eq!(h.end, End::Skipped(Skip::Member(3)));
    assert!(h.ended >= h.read && h.released >= h.read, "{h:?}");
    assert_eq!(h.ended, 20);
}

/// Decision 16: a wake is re-checked at the instant it is taken. A resend due
/// J + 1 before its deadline leaves when taken on time; taken 1 or 2 µs late
/// it would leave within J of it, so the step ends as it stood — at the due
/// its plan had it leave, not when it was taken (decision 23's amendment 10).
/// A poll's next taken past the observation's deadline ends it unknown at the
/// deadline.
#[test]
fn a_late_wake_ends_its_step_as_it_stands() {
    use ascetic_ddd_scheduler::sim::run_waking_late;
    let records = [call("read", 1, 0, 0, 0)];
    let refused = |_: u64, attempt: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(if attempt == 1 { 10 } else { 1 }),
        judgement: if attempt == 1 {
            Judgement::NotTaken
        } else {
            Judgement::Expected(vec![])
        },
        conduct: Conduct::default(),
    };
    let j = 5;
    // Answered at 10, the resend due at 110: the deadline J + 1 past it.
    let deadline = 10 + RESEND + j + 1;
    let ended = |lag: u64| {
        let mut h = header_with(Safety::NotTaken);
        h.operations.iter_mut().for_each(|o| o.timeout = deadline);
        h.profile.jitter = j;
        let late = move |w: u64| if w == 10 + RESEND { lag } else { 0 };
        let ran = run_waking_late(h, &records, W, &|_| 0, &late, &refused).unwrap();
        let e = entry(&ran.entries, 2).clone();
        (e.end, e.attempts, e.ended)
    };
    assert_eq!(ended(0), (End::Expected, 2, 10 + RESEND + 1));
    assert_eq!(ended(1), (End::Unexpected, 1, 10 + RESEND));
    assert_eq!(ended(2), (End::Unexpected, 1, 10 + RESEND));
    // A poll on a grid of 1,000 to 2,500, its next taken at 2,600.
    let not_yet = |_: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(10),
        judgement: Judgement::Unexpected,
        conduct: Conduct::default(),
    };
    let poll = polling(1, 0, 0, 1_000, 2_500);
    let late = |w: u64| if w == 1_000 { 1_600 } else { 0 };
    let ran = run_waking_late(header(), &[poll], W, &|_| 0, &late, &not_yet).unwrap();
    let e = entry(&ran.entries, 2).clone();
    assert_eq!((e.end, e.attempts, e.ended), (End::Unknown, 1, 2_500));
}

/// Decision 23's amendment 10 (K2b-7e-6b-4): an end the machine decides when
/// it takes a judgement past the step's due is dated by what decided it —
/// each of the four rules that took the instant they ran at, its answer
/// judged long after it arrived:
/// - a dependent released at 10, its window closing at 1,010, dispatched at
///   its cause's judgement, 5,010: unknown at 1,010, never sent, its wake
///   its release;
/// - a poll answered not yet at 10 and judged at 3,010, its next point 1,000
///   before its deadline 2,500: unknown at 2,500;
/// - a refusal at 10 licensing a resend due at 110, judged at 210 within J of
///   the deadline: unexpected at 110, the due;
/// - a writer's bare answer at 10 judged at 500, its reader released at 30:
///   skipped for the missing value at 30, its release, not 500.
#[test]
fn an_end_is_dated_by_what_decided_it() {
    use ascetic_ddd_scheduler::sim::run_judging;
    let late = |judged: u64| {
        move |line: u64, attempt: u32| if (line, attempt) == (2, 1) { judged } else { 0 }
    };
    let answered = |after: u64, judgement: Judgement| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(after),
        judgement,
        conduct: Conduct::default(),
    };
    // A first dispatch past its deadline.
    let cause = call("read", 1, 0, 0, 0);
    let dependent = after(call("read", 2, 0, 0, 0), &cause.step, On::Expected);
    let mut h = header();
    h.operations.iter_mut().for_each(|o| o.timeout = 1_000);
    let ran = run_judging(
        h,
        &[cause, dependent],
        W,
        &|_| 0,
        &late(5_000),
        &|_, _, _| answered(10, Judgement::Expected(vec![])),
    )
    .unwrap();
    let e = entry(&ran.entries, 3).clone();
    assert_eq!(
        (e.end, e.released, e.dispatched, e.ended, e.wake),
        (End::Unknown, 10, None, 1_010, Some(10))
    );
    // A poll's point before its deadline, judged past it.
    let poll = polling(1, 0, 0, 1_000, 2_500);
    let ran = run_judging(header(), &[poll], W, &|_| 0, &late(3_000), &|_, _, _| {
        answered(10, Judgement::Unexpected)
    })
    .unwrap();
    let e = entry(&ran.entries, 2).clone();
    assert_eq!(
        (e.end, e.attempts, e.ended, e.wake),
        (End::Unknown, 1, 2_500, Some(1_000))
    );
    // A resend's fallback.
    let j = 5;
    let mut h = header_with(Safety::NotTaken);
    h.operations
        .iter_mut()
        .for_each(|o| o.timeout = 10 + RESEND + j + 1);
    h.profile.jitter = j;
    let ran = run_judging(
        h,
        &[call("read", 1, 0, 0, 0)],
        W,
        &|_| 0,
        &late(200),
        &|_, _, _| answered(10, Judgement::NotTaken),
    )
    .unwrap();
    let e = entry(&ran.entries, 2).clone();
    assert_eq!(
        (e.end, e.attempts, e.ended, e.wake),
        (End::Unexpected, 1, 10 + RESEND, Some(10 + RESEND))
    );
    // A missing capture.
    let w = captures_etag(writer(1, 0, 0), 1);
    let r = reader(1, 0, 30, &w.step, On::Expected);
    let ran = run_judging(header(), &[w, r], W, &|_| 0, &late(490), &|_, _, _| {
        answered(10, Judgement::Expected(vec![]))
    })
    .unwrap();
    let e = entry(&ran.entries, 3).clone();
    assert_eq!(
        (e.end, e.released, e.ended),
        (End::Skipped(Skip::MissingCapture(2)), 30, 30)
    );
}

/// K2b-7e-6b-0 (decision 23's step 3b, its review's B2): a skip's cause as
/// the machine names it today, pinned before the answer becomes two inputs.
/// A barrier's holder read after two members failed is skipped for the first
/// failure processed, whichever member's ordinal is lower; a dependent of a
/// barrier and of a step that the barrier's failing member fails first is
/// skipped for the step — `notify`'s step waiters before its barrier.
#[test]
fn a_skip_s_cause_is_the_first_failure_the_machine_processed() {
    let member = |n: u64, at: u64| step(id("device", n, "m", 0), at);
    let each = || Dep::Each {
        kind: "device".into(),
        scope: vec![7],
        label: "m".into(),
        n: 0,
        on: On::Expected,
        count: None,
    };
    let holder = Record {
        after: vec![each()],
        ..step(id("group", 1, "report", 0), 400)
    };
    // Member lines 2 and 3 fail at 200 and 300, in both orders; the holder
    // read after both (no read-ahead: its barrier's first failure) and
    // before them (a read-ahead past its instant: waiting, skipped as the
    // first fails).
    for (first, second, named, ahead) in [
        (200, 300, 2, 0),
        (300, 200, 3, 0),
        (200, 300, 2, W),
        (300, 200, 3, W),
    ] {
        let records = [member(1, 0), member(2, 0), holder.clone()];
        let script = move |line: u64, _: u32, _: &Record| Attempt {
            code: None,
            after: None,
            sent_after: 0,
            answer_after: Some(if line == 2 { first } else { second }),
            judgement: if line == 4 {
                Judgement::Expected(vec![])
            } else {
                Judgement::Unexpected
            },
            conduct: Conduct::default(),
        };
        let ran = run(header(), &records, ahead, &script).unwrap();
        let h = entry(&ran.entries, 4);
        assert_eq!(
            h.end,
            End::Skipped(Skip::Member(named)),
            "{first} {second} {ahead}"
        );
        assert_eq!(h.ended, h.read.max(first.min(second)), "{h:?}");
    }
    // Z (line 2), a member; X (line 3) after Z expected; D (line 4) after the
    // barrier and X: all read before Z ends Unexpected at 100.
    let z = member(1, 0);
    let x = after(step(id("device", 2, "x", 0), 0), &z.step, On::Expected);
    let d = Record {
        after: vec![
            each(),
            Dep::Step {
                step: x.step.clone(),
                on: On::Expected,
            },
        ],
        ..step(id("group", 1, "d", 0), 0)
    };
    let records = [z, x, d];
    let script = |line: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(100),
        judgement: if line == 2 {
            Judgement::Unexpected
        } else {
            Judgement::Expected(vec![])
        },
        conduct: Conduct::default(),
    };
    let ran = run(header(), &records, W, &script).unwrap();
    let dd = entry(&ran.entries, 4);
    assert_eq!(dd.end, End::Skipped(Skip::Dependency(3)), "{dd:?}");
    assert_eq!(dd.ended, 100);
    assert_eq!(
        entry(&ran.entries, 3).end,
        End::Skipped(Skip::Dependency(2))
    );
}

/// K2b-7e-6b-1b: a skip is never before its own read. An observation's next
/// poll capped at its deadline and taken late ends it unknown at the
/// deadline; a dependent read since — by a step, or a barrier's holder — is
/// skipped at its read, as the definition has it, not at its cause's end.
#[test]
fn a_skip_is_never_before_its_own_read() {
    use ascetic_ddd_scheduler::sim::run_waking_late;
    let not_yet = |line: u64, _: u32, _: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(10),
        judgement: if line == 2 {
            Judgement::Unexpected
        } else {
            Judgement::Expected(vec![])
        },
        conduct: Conduct::default(),
    };
    // Polled at 1,000 and 2,000, its next capped at its deadline 2,500 and
    // taken at 2,900.
    let late = |w: u64| if w == 2_500 { 400 } else { 0 };
    // The dependent planned within its cause's window, read at 2,700 by a
    // reader lagging 2,600 µs.
    let lag = |line: u64| if line == 3 { 2_600 } else { 0 };
    let poll = polling(1, 0, 0, 1_000, 2_500);
    let dependent = after(step(id("group", 1, "d", 0), 100), &poll.step, On::Expected);
    let ran = run_waking_late(
        header(),
        &[poll.clone(), dependent],
        0,
        &lag,
        &late,
        &not_yet,
    )
    .unwrap();
    let o = entry(&ran.entries, 2).clone();
    assert_eq!((o.end.clone(), o.ended), (End::Unknown, 2_500), "{o:?}");
    let d = entry(&ran.entries, 3).clone();
    assert_eq!(d.end, End::Skipped(Skip::Dependency(2)));
    assert_eq!((d.read, d.ended), (2_700, 2_700), "{d:?}");
    // The same, the observation a barrier's member and the dependent its
    // holder.
    let member = Record {
        step: id("device", 1, "m", 0),
        ..poll
    };
    let holder = Record {
        after: vec![Dep::Each {
            kind: "device".into(),
            scope: vec![7],
            label: "m".into(),
            n: 0,
            on: On::Expected,
            count: None,
        }],
        ..step(id("group", 1, "report", 0), 100)
    };
    let ran = run_waking_late(header(), &[member, holder], 0, &lag, &late, &not_yet).unwrap();
    let h = entry(&ran.entries, 3).clone();
    assert_eq!(h.end, End::Skipped(Skip::Member(2)));
    assert_eq!((h.read, h.ended), (2_700, 2_700), "{h:?}");
}

/// K2b-7e-6b-2 (decision 23's step 3b as amended): an answer as two inputs —
/// its arrival A, its judgement T — each of its readers at its instant, the
/// machine fed by hand, each edge straddled by A and T.
mod two_inputs {
    use super::*;
    use ascetic_ddd_scheduler::machine::Ignored;

    fn machine(h: Header) -> Machine {
        let mut m = Machine::new(Arc::new(h), W).unwrap();
        m.step(0, Input::Wake).unwrap();
        m
    }

    fn deadline(out: &[Output], attempt: u32) -> u64 {
        out.iter()
            .find_map(|o| match o {
                Output::Dispatch {
                    attempt: a,
                    deadline,
                    ..
                } if *a == attempt => Some(*deadline),
                _ => None,
            })
            .expect("dispatched")
    }

    fn due(out: &[Output], attempt: u32) -> Option<u64> {
        out.iter().find_map(|o| match o {
            Output::Dispatch {
                attempt: a, due, ..
            } if *a == attempt => Some(*due),
            _ => None,
        })
    }

    fn ended(out: &[Output], line: u64) -> Option<Entry> {
        out.iter().find_map(|o| match o {
            Output::Ended(e) if e.line == line => Some((**e).clone()),
            _ => None,
        })
    }

    fn arrived(line: u64, attempt: u32) -> Input {
        Input::Arrived { line, attempt }
    }

    fn judged(
        line: u64,
        attempt: u32,
        judgement: Judgement,
        after: Option<u64>,
        arrived: u64,
    ) -> Input {
        Input::Ended {
            line,
            attempt,
            judgement,
            seen: Seen {
                after,
                ..Seen::default()
            },
            arrived,
        }
    }

    fn line(r: Record, line: u64) -> Input {
        Input::Line {
            line,
            record: Arc::new(r),
        }
    }

    /// In time by its arrival though judged past its deadline and its grace:
    /// taken, ended at its arrival, no backstop's fault meanwhile.
    #[test]
    fn an_answer_in_time_ends_at_its_arrival_whenever_judged() {
        let mut m = machine(header());
        let out = m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        let d = deadline(&out, 1);
        let a = d - 10;
        m.step(a, arrived(2, 1)).unwrap();
        let out = m.step(d + GRACE + 5, Input::Wake).unwrap();
        assert!(ended(&out, 2).is_none(), "the backstop fired: {out:?}");
        let out = m
            .step(
                d + GRACE + 10,
                judged(2, 1, Judgement::Expected(vec![]), None, a),
            )
            .unwrap();
        let e = ended(&out, 2).expect("ended");
        assert_eq!((e.end, e.ended, e.fault), (End::Expected, a, false));
    }

    /// An arrival takes its backstop out of the wakes: the machine asks at
    /// once for the next wake it has, another step's, not for the backstop
    /// that would wake it for nothing.
    #[test]
    fn an_arrival_asks_for_the_next_wake_not_its_backstop() {
        let mut m = machine(header());
        let out = m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        let first = deadline(&out, 1) + GRACE;
        assert!(out.contains(&Output::WakeAt(first)), "{out:?}");
        let out = m.step(10, line(call("read", 2, 0, 0, 0), 3)).unwrap();
        let second = deadline(&out, 1) + GRACE;
        assert!(second > first);
        let out = m.step(20, arrived(2, 1)).unwrap();
        assert!(out.contains(&Output::WakeAt(second)), "{out:?}");
    }

    /// An answer past its deadline sends no arrival: ignored as late; one in
    /// time judged with no arrival is the harness's fault.
    #[test]
    fn a_late_answer_is_ignored_and_one_with_no_arrival_refused() {
        let mut m = machine(header());
        let out = m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        let d = deadline(&out, 1);
        let out = m
            .step(
                d + 5,
                judged(2, 1, Judgement::Expected(vec![]), None, d + 5),
            )
            .unwrap();
        assert!(out.iter().any(|o| matches!(
            o,
            Output::Ignored {
                line: 2,
                attempt: 1,
                why: Ignored::Late
            }
        )));
        let mut m = machine(header());
        m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        assert!(
            m.step(5, judged(2, 1, Judgement::Expected(vec![]), None, 5))
                .is_err()
        );
    }

    /// An answer arriving after its judgement is the harness's fault.
    #[test]
    fn an_arrival_after_its_judgement_is_refused() {
        let mut m = machine(header());
        m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        m.step(10, arrived(2, 1)).unwrap();
        assert!(
            m.step(20, judged(2, 1, Judgement::Expected(vec![]), None, 21))
                .is_err()
        );
    }

    /// A second end of an attempt already judged, its resend pending, is the
    /// harness's fault too: one answer an attempt.
    #[test]
    fn a_second_end_of_a_judged_attempt_is_refused() {
        let mut m = machine(header_with(Safety::Idempotent));
        m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        m.step(10, arrived(2, 1)).unwrap();
        let out = m
            .step(20, judged(2, 1, Judgement::Unknown, None, 10))
            .unwrap();
        assert!(ended(&out, 2).is_none(), "resent, not ended: {out:?}");
        assert!(
            m.step(30, judged(2, 1, Judgement::Expected(vec![]), None, 30))
                .is_err()
        );
    }

    /// A dependent of a cause judged after its arrival: ready and released at
    /// the arrival — the release rule unchanged —, dispatched at the
    /// judgement with its due the release, its lateness the harness's
    /// (decision 23 as amended, change 1).
    #[test]
    fn a_dependent_is_released_at_its_cause_s_arrival_and_dispatched_at_its_judgement() {
        let c = call("read", 1, 0, 0, 0);
        let x = after(call("read", 2, 0, 0, 0), &c.step, On::Expected);
        let mut m = machine(header());
        m.step(0, line(c, 2)).unwrap();
        let out = m.step(0, line(x, 3)).unwrap();
        assert!(
            !out.iter()
                .any(|o| matches!(o, Output::Dispatch { line: 3, .. }))
        );
        m.step(100, arrived(2, 1)).unwrap();
        let out = m
            .step(300, judged(2, 1, Judgement::Expected(vec![]), None, 100))
            .unwrap();
        assert!(
            out.iter().any(|o| matches!(
                o,
                Output::Dispatch {
                    line: 3,
                    attempt: 1,
                    due: 100,
                    ..
                }
            )),
            "{out:?}"
        );
        m.step(400, arrived(3, 1)).unwrap();
        let out = m
            .step(400, judged(3, 1, Judgement::Expected(vec![]), None, 400))
            .unwrap();
        let e = ended(&out, 3).expect("the dependent ended");
        assert_eq!(
            (e.intended, e.released, e.dispatched, e.ended),
            (100, 100, Some(300), 400)
        );
    }

    /// A poll's grid from its arrival: not yet at 150, judged at 330 — the
    /// point at 200 is due, dispatched at 330 with its due.
    #[test]
    fn a_poll_s_grid_is_read_from_its_arrival() {
        let mut m = machine(header());
        let out = m.step(0, line(polling(1, 0, 0, 100, 1_000), 2)).unwrap();
        assert_eq!(due(&out, 1), Some(0));
        m.step(150, arrived(2, 1)).unwrap();
        let out = m
            .step(330, judged(2, 1, Judgement::Unexpected, None, 150))
            .unwrap();
        assert_eq!(due(&out, 2), Some(200), "{out:?}");
    }

    /// A poll's Retry-After from its arrival: not yet at 850 asking 100,
    /// judged at 920 — its next at 950, before its deadline at 1,000; from
    /// the judgement it would be capped at the deadline and end unknown.
    #[test]
    fn a_poll_s_retry_after_is_from_its_arrival() {
        let mut m = machine(header());
        m.step(0, line(polling(1, 0, 0, 100, 1_000), 2)).unwrap();
        m.step(850, arrived(2, 1)).unwrap();
        let out = m
            .step(920, judged(2, 1, Judgement::Unexpected, Some(100), 850))
            .unwrap();
        assert_eq!(due(&out, 2), None);
        let out = m.step(950, Input::Wake).unwrap();
        assert_eq!(due(&out, 2), Some(950), "{out:?}");
    }

    /// A resend's licence from its arrival: unknown 50 µs inside the licence
    /// by its arrival, judged 10 µs past it — resent at its due.
    #[test]
    fn a_resend_s_licence_is_from_its_arrival() {
        let mut m = machine(header_with(Safety::Idempotent));
        let out = m.step(0, line(call("read", 1, 0, 0, 0), 2)).unwrap();
        let d = deadline(&out, 1);
        let a = d - RESEND - 50;
        let t = a + 60;
        m.step(a, arrived(2, 1)).unwrap();
        let out = m
            .step(t, judged(2, 1, Judgement::Unknown, None, a))
            .unwrap();
        assert!(ended(&out, 2).is_none(), "refused its licence: {out:?}");
        let out = m.step(a + RESEND, Input::Wake).unwrap();
        assert_eq!(due(&out, 2), Some(a + RESEND), "{out:?}");
    }

    /// A line read between a cause's arrival and its judgement is skipped at
    /// its read, the cause ended at its arrival.
    #[test]
    fn a_line_read_while_its_cause_is_judged_is_skipped_at_its_read() {
        let c = call("read", 1, 0, 0, 0);
        let x = after(call("read", 2, 0, 0, 0), &c.step, On::Expected);
        let mut m = machine(header());
        m.step(0, line(c, 2)).unwrap();
        m.step(100, arrived(2, 1)).unwrap();
        m.step(150, line(x, 3)).unwrap();
        let out = m
            .step(300, judged(2, 1, Judgement::Unexpected, None, 100))
            .unwrap();
        let cause = ended(&out, 2).expect("the cause ended");
        assert_eq!((cause.end, cause.ended), (End::Unexpected, 100));
        let e = ended(&out, 3).expect("its dependent skipped");
        assert_eq!(e.end, End::Skipped(Skip::Dependency(2)));
        assert_eq!((e.read, e.ended), (150, 150));
    }

    /// A barrier's holder named by the first failure processed, though the
    /// other member's answer arrived earlier and was judged later.
    #[test]
    fn a_holder_is_skipped_for_the_first_failure_processed() {
        let member = |n: u64| step(id("device", n, "m", 0), 0);
        let each = Dep::Each {
            kind: "device".into(),
            scope: vec![7],
            label: "m".into(),
            n: 0,
            on: On::Expected,
            count: None,
        };
        let holder = Record {
            after: vec![each],
            ..step(id("group", 1, "report", 0), 0)
        };
        let mut m = machine(header());
        m.step(0, line(member(1), 2)).unwrap();
        m.step(0, line(member(2), 3)).unwrap();
        m.step(0, line(holder, 4)).unwrap();
        m.step(100, arrived(2, 1)).unwrap();
        m.step(200, arrived(3, 1)).unwrap();
        let out = m
            .step(200, judged(3, 1, Judgement::Unexpected, None, 200))
            .unwrap();
        let h = ended(&out, 4).expect("the holder skipped");
        assert_eq!(h.end, End::Skipped(Skip::Member(3)));
        assert_eq!(h.ended, 200);
        let out = m
            .step(300, judged(2, 1, Judgement::Unexpected, None, 100))
            .unwrap();
        assert_eq!(ended(&out, 2).map(|e| e.ended), Some(100));
    }
}
