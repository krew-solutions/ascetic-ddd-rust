//! K1e-2 of ADR-0047, executor K1-8's stalls: the plan's own bound is what the
//! machine holds when every action ends at its deadline — tight, not only an
//! upper bound — and what it holds under any uniform stall below it; a stand
//! that never answers ends every step unknown within it; a reader late past a
//! step's plan breaks the assumption it rests on; `fits` refuses at and past
//! each boundary; an end taken late holds what the bound counts within the
//! read-ahead's slack, and past it what a wider horizon would (decision 23's
//! amendment 11).

// The command log's fixture reads its corpus's directory; the lint gate refuses
// files to the machine, not to its tests (ADR-0047 K1e-3).
#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use ascetic_ddd_command_log::record::{Dep, Header, On, Record};
use ascetic_ddd_command_log::shape::Shape;
use ascetic_ddd_command_log::validate::{Kept, NoHost, Peaks};
use ascetic_ddd_scheduler::fits::needed;
use ascetic_ddd_scheduler::machine::{End, Judgement};
use ascetic_ddd_scheduler::sim::{Attempt, Conduct, Run, run, run_judging};
use fixture::*;

/// T: every host call's timeout.
const T: u64 = 10_000;
/// The read-ahead L and the window W.
const L: u64 = 2_000;
const WINDOW: u64 = 4_000;

fn plan_header(timeout: u64) -> Header {
    let mut h = Header {
        window: WINDOW,
        read_ahead: L,
        ..header()
    };
    for c in &mut h.calls {
        c.timeout = timeout;
    }
    h
}

/// Chains of depth six over ten subjects, a step 3,107 µs after the one it
/// awaits — below T, so that worst lateness accumulates down a chain — awaited
/// settled and expected in turn; the subjects 1,301 µs apart, every instant
/// distinct (an end at a read's instant would be taken before it).
fn chains() -> Vec<Record> {
    let mut records = Vec::new();
    for i in 0..10u64 {
        for j in 0..6u32 {
            let at = i * 1_301 + u64::from(j) * 3_107;
            let mut r = step(id("device", i, "chain", j), at);
            if j > 0 {
                let on = if j % 2 == 0 {
                    On::Expected
                } else {
                    On::Settled
                };
                r = after(r, &id("device", i, "chain", j - 1), on);
            }
            records.push(r);
        }
    }
    records.sort_by(|a, b| (a.at, &a.step).cmp(&(b.at, &b.step)));
    records
}

/// Every attempt sent at once and answered expected `s` after — or never.
fn stalled(s: Option<u64>) -> impl Fn(u64, u32, &Record) -> Attempt {
    move |_, _, _| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: s,
        judgement: Judgement::Expected(vec![]),
        conduct: Conduct::default(),
    }
}

fn peaks(timeout: u64, records: &[Record]) -> Peaks {
    let report = run_with(plan_header(timeout), records, &NoHost, 1_000);
    assert!(report.violations.is_empty(), "{:?}", report.violations);
    report.peaks
}

/// The plan's own peaks with its header's read-ahead `horizon`.
fn peaks_at(horizon: u64, records: &[Record]) -> Peaks {
    let report = run_with(
        Header {
            read_ahead: horizon,
            ..plan_header(T)
        },
        records,
        &NoHost,
        1_000,
    );
    assert!(report.violations.is_empty(), "{:?}", report.violations);
    report.peaks
}

/// Every attempt answered at its deadline, each answer judged `judging`
/// after it arrives, the lines read `read_ahead` ahead.
fn judged(read_ahead: u64, judging: &dyn Fn(u64, u32) -> u64, records: &[Record]) -> Run {
    run_judging(
        plan_header(T),
        records,
        read_ahead,
        &|_| 0,
        judging,
        &stalled(Some(T)),
    )
    .unwrap()
}

fn ran(s: Option<u64>, records: &[Record]) -> Run {
    run(plan_header(T), records, L, &stalled(s)).unwrap()
}

/// A stall of s below T holds what the bound derives with s for every
/// timeout, and no more than the plan's own; at T, the plan's own exactly.
#[test]
fn a_uniform_stall_holds_what_the_bound_derives() {
    let records = chains();
    let own = peaks(T, &records);
    for s in [T / 2, T - 1, T] {
        let derived = peaks(s, &records);
        let run = ran(Some(s), &records);
        assert!(
            run.entries
                .iter()
                .all(|e| e.end == End::Expected && !e.fault),
            "s = {s}"
        );
        assert_eq!(
            (run.held as u64, run.pending as u64),
            (derived.held, derived.pending),
            "s = {s}: held and pending against the bound with timeouts of s"
        );
        assert!(
            run.held as u64 <= own.held && run.pending as u64 <= own.pending,
            "s = {s}"
        );
        let last = run.entries.iter().map(|e| e.ended).max().unwrap();
        assert_eq!(last, derived.horizon, "s = {s}: the last end");
    }
    // The chains are what the bound is for: a count by rate alone, the steps
    // planned within one timeout, is less.
    let rate_alone = records
        .iter()
        .map(|r| {
            records
                .iter()
                .filter(|o| o.at <= r.at && o.at + T + L >= r.at)
                .count()
        })
        .max()
        .unwrap() as u64;
    eprintln!("the plan's bound: {own:?}; by rate alone {rate_alone}");
    assert!(
        own.held > rate_alone,
        "{} held, {rate_alone} by rate alone",
        own.held
    );
}

/// A stand that never answers: every step unknown at its deadline, each
/// settled dependent going on, the expected ones skipped; the machine holds no
/// more than the bound, and the last end is no later than its horizon.
#[test]
fn a_stand_that_never_answers_ends_within_the_bound() {
    let settled: Vec<Record> = (0..4u32)
        .map(|j| {
            let r = step(id("device", 0, "chain", j), u64::from(j) * 3_107);
            if j > 0 {
                after(r, &id("device", 0, "chain", j - 1), On::Settled)
            } else {
                r
            }
        })
        .collect();
    let own = peaks(T, &settled);
    let run = ran(None, &settled);
    assert!(
        run.entries
            .iter()
            .all(|e| e.end == End::Unknown && !e.fault)
    );
    assert!(run.held as u64 <= own.held);
    assert_eq!(
        run.entries.iter().map(|e| e.ended).max().unwrap(),
        own.horizon
    );
}

/// The bound assumes every line read by its plan (A2): a reader late past a
/// step's instant releases it later than the bound's worst.
#[test]
fn a_reader_late_past_the_plan_breaks_the_bound() {
    let records = vec![
        step(id("device", 0, "chain", 0), 0),
        step(id("device", 1, "chain", 0), 1_000),
    ];
    let report = run_bounded(plan_header(T), &records, &NoHost, 1_000);
    let end = report.1[0][2];
    let late = ascetic_ddd_scheduler::sim::run_reading(
        plan_header(T),
        &records,
        L,
        &|line| if line == 2 { 7_000 } else { 0 },
        &stalled(None),
    )
    .unwrap();
    assert!(
        late.entries[0].ended > end,
        "{} against {end}",
        late.entries[0].ended
    );
}

/// What a machine of these peaks needs rises with each count it holds, and a
/// read-ahead past the header's is the machine's refusal: admission's fit
/// (`load-run`'s `memory::fit`) prices the rest (K2b-7e-2b-3c-2).
#[test]
fn needed_rises_with_each_count_and_a_read_ahead_is_refused() {
    let peaks = Peaks {
        held: 1_000,
        pending: 200,
        barriers: 30,
        ..Peaks::default()
    };
    let h = plan_header(T);
    let need = needed(&peaks);
    assert!(
        ascetic_ddd_scheduler::machine::Machine::new(std::sync::Arc::new(h.clone()), L).is_ok()
    );
    assert!(matches!(
        ascetic_ddd_scheduler::machine::Machine::new(std::sync::Arc::new(h), L + 1),
        Err(ascetic_ddd_command_log::LogError::Malformed { .. })
    ));
    // Each part counts: the cells, the keys, and every count of a record's
    // shape and of what the held keep that a price takes (decision 22).
    let shaped = |f: fn(&mut Shape)| {
        let mut s = peaks.pending_shape;
        f(&mut s);
        Peaks {
            pending_shape: s,
            ..peaks.clone()
        }
    };
    let kept = |f: fn(&mut Kept)| {
        let mut k = peaks.kept;
        f(&mut k);
        Peaks {
            kept: k,
            ..peaks.clone()
        }
    };
    for more in [
        Peaks {
            held: 1_001,
            ..peaks.clone()
        },
        Peaks {
            pending: 201,
            ..peaks.clone()
        },
        Peaks {
            barriers: 31,
            ..peaks.clone()
        },
        Peaks {
            barrier_bytes: 1,
            ..peaks.clone()
        },
        shaped(|s| s.records = 1),
        shaped(|s| s.bytes = 1),
        shaped(|s| s.byte_strings = 1),
        shaped(|s| s.deps.elements = 1),
        shaped(|s| s.deps.sequences = 1),
        shaped(|s| s.values.elements = 1),
        shaped(|s| s.fields.elements = 1),
        shaped(|s| s.outcomes.elements = 1),
        shaped(|s| s.predicates.elements = 1),
        shaped(|s| s.captures.elements = 1),
        shaped(|s| s.measures.elements = 1),
        shaped(|s| s.spans.elements = 1),
        shaped(|s| s.subjects.elements = 1),
        shaped(|s| s.holes = 1),
        shaped(|s| s.hole_bytes = 1),
        kept(|k| k.keys = 1),
        kept(|k| k.captures = 1),
        kept(|k| k.capture_bytes = 1),
    ] {
        assert!(needed(&more) > need, "{more:?}");
    }
}

/// A reader lets go of its producer when its release is decided, not when it
/// is dispatched (decision 5's value "taken at release"): a wake taken late
/// holds nothing. P answers at 100 µs; its reader R, planned at 900, is
/// decided at its read at 600; Y, read at 800, moves the window past P, which
/// is freed then — not at 900 — so at most two steps are held at once.
#[test]
fn a_reader_lets_go_of_its_producer_when_its_release_is_decided() {
    let mut h = Header {
        window: 1_000,
        read_ahead: 300,
        ..header()
    };
    for o in &mut h.operations {
        o.timeout = T;
    }
    for c in &mut h.calls {
        c.timeout = T;
    }
    let w = captures_etag(
        acting(
            step(id("group", 1, "update", 0), 0),
            rest(
                "update",
                vec![ascetic_ddd_command_log::record::Value::Literal("1".into())],
            ),
        ),
        1,
    );
    let r = after(
        acting(
            step(id("group", 1, "read", 0), 900),
            read_etag("read", 1, &w.step),
        ),
        &w.step,
        On::Expected,
    );
    let y = step(id("device", 9, "later", 0), 1_100);
    let records = vec![w, r, y];
    let report = run_with(h.clone(), &records, &NoHost, 1_000);
    assert!(report.violations.is_empty(), "{:?}", report.violations);
    let script = |line: u64, _: u32, r: &Record| Attempt {
        code: None,
        after: None,
        sent_after: 0,
        answer_after: Some(if line == 2 { 100 } else { 1_000 }),
        judgement: Judgement::Expected(
            r.capture
                .iter()
                .map(|c| ascetic_ddd_scheduler::machine::Captured {
                    subject: c.subject.clone(),
                    slot: c.slot.clone(),
                    value: b"1".to_vec(),
                })
                .collect(),
        ),
        conduct: Conduct::default(),
    };
    let ran = run(h, &records, 300, &script).unwrap();
    assert!(ran.entries.iter().all(|e| e.end == End::Expected));
    assert_eq!(ran.held, 2, "the producer held past its reader's decision");
}

/// The TLA+ model's bound instance (`verify/tla/MCScheduler.tla`, `Bnd`) as a
/// command log: the validator's bound has the numbers the model pins in
/// `BndTables` — so the model's tables are the validator's, not a copy of a
/// sentence.
#[test]
fn the_model_s_bound_instance_has_the_validator_s_numbers() {
    use ascetic_ddd_command_log::record::{Action, Call, Safety, Value};
    let mut h = Header {
        window: 1,
        read_ahead: 1,
        ..header()
    };
    for o in &mut h.operations {
        o.timeout = 1;
    }
    h.calls = vec![
        Call {
            name: "t3".into(),
            timeout: 3,
            safety: Safety::Never,
        },
        Call {
            name: "t1".into(),
            timeout: 1,
            safety: Safety::Never,
        },
    ];
    let call = |r: Record, op: &str| {
        let mut r = r;
        if let Action::Host(c) = &mut r.action {
            c.op = op.into();
        }
        r
    };
    let w = captures_etag(
        acting(
            step(id("group", 1, "update", 0), 0),
            rest("update", vec![Value::Literal("1".into())]),
        ),
        1,
    );
    let first = call(step(id("device", 0, "a", 0), 0), "t3");
    // The reader also awaits the long first line: its release decided as late
    // as 1's end, it pins 2 until then.
    let reader = after(
        after(
            acting(
                step(id("group", 1, "read", 0), 1),
                read_etag("read", 1, &w.step),
            ),
            &w.step,
            On::Expected,
        ),
        &first.step,
        On::Settled,
    );
    let records = vec![
        first,
        w,
        call(step(id("device", 1, "a", 0), 1), "t1"),
        reader,
        call(step(id("device", 5, "x", 0), 4), "t1"),
        call(step(id("device", 6, "y", 0), 5), "t1"),
    ];
    let (report, bounds) = run_bounded(h, &records, &NoHost, 1_000);
    assert!(report.violations.is_empty(), "{:?}", report.violations);
    // [line, R̂, Ê, held, pending], the header being line 1.
    assert_eq!(
        bounds,
        vec![
            [2, 0, 3, 1, 1],
            [3, 0, 1, 2, 2],
            [4, 1, 2, 3, 3],
            [5, 3, 4, 4, 4],
            [6, 4, 5, 5, 3],
            [7, 5, 6, 3, 3],
        ]
    );
    assert_eq!(
        (
            report.peaks.held,
            report.peaks.pending,
            report.peaks.horizon
        ),
        (5, 4, 6)
    );
}

/// K2b-7e-2b-3d-3a of ADR-0047 (decision 22): the machine's counts make its
/// terms — each count at its cost and its rest the term's bytes, the late
/// steps at their records' `Arc`s with their parts the late records' — on a
/// plan's peaks, with a jitter (the late steps past the pending) and without.
#[test]
fn the_counts_make_the_terms() {
    use ascetic_ddd_command_log::shape::ARC;
    use ascetic_ddd_scheduler::fits::{
        BARRIER, ENDED_CELL, LIVE_CELL, counts, late_records, terms,
    };
    for jitter in [0, 3_000] {
        let mut h = plan_header(T);
        h.profile.jitter = jitter;
        let report = run_with(h, &chains(), &NoHost, 1_000);
        assert!(report.violations.is_empty(), "{:?}", report.violations);
        let p = report.peaks;
        let (c, t) = (counts(&p), terms(&p));
        assert_eq!(
            c.held * ENDED_CELL + c.pending * (LIVE_CELL - ENDED_CELL),
            t.cells
        );
        assert_eq!(c.barriers * BARRIER + c.barrier_bytes, t.barriers);
        assert_eq!(
            (c.bound_to, c.keeping, c.binding),
            (t.bound_to, t.keeping, t.binding)
        );
        assert_eq!(c.late * ARC as u64 + c.late_parts, late_records(&p));
        assert!(c.held > 0 && c.pending > 0 && c.barriers > 0, "{c:?}");
        assert_eq!(
            c.late > c.pending,
            jitter > 0,
            "{c:?} at a jitter of {jitter}"
        );
    }
}

/// Independent steps 317 µs apart: no end moves another's release, so an
/// end taken late is the run's own instants shifted, nothing more.
fn independent() -> Vec<Record> {
    (0..120u64)
        .map(|i| step(id("device", i, "alone", 0), 1 + i * 317))
        .collect()
}

/// Decision 23's amendment 11 (ADR-0047 K2b-7e-6b-5c): the plan's bound,
/// counted at its header's read-ahead L, allows a run reading θ less far
/// ahead to take each end up to θ after the instant that dates it, read by
/// read — exactly the bound's own where no end moves a release, the stall at
/// every deadline binding; no more where one does, a dependent released late
/// censored at its deadline —; an end taken δ later holds no more than the
/// bound would count at a horizon δ further out, which the chains make more
/// than the plan's own: the slack, no more.
#[test]
fn the_read_ahead_s_slack_allows_the_taking_lag_and_no_more() {
    let alone = independent();
    let own = peaks(T, &alone);
    for theta in [0, L / 4, L / 2, L] {
        let run = judged(L - theta, &|_, _| theta, &alone);
        assert_eq!(
            (run.held as u64, run.pending as u64),
            (own.held, own.pending),
            "θ = {theta}: the bound's own, exactly"
        );
    }
    let records = chains();
    let own = peaks(T, &records);
    let (_, bounds) = run_bounded(plan_header(T), &records, &NoHost, 1_000);
    for theta in [0, L / 4, L / 2, L] {
        let run = judged(L - theta, &|_, _| theta, &records);
        assert!(
            run.held as u64 <= own.held && run.pending as u64 <= own.pending,
            "θ = {theta}: {} and {} against the bound's {own:?}",
            run.held,
            run.pending
        );
        assert_eq!(
            run.reads.iter().map(|r| r.1).max().unwrap_or(0),
            run.held,
            "θ = {theta}: the reads' cells reach the run's peak"
        );
        for &(line, held, pending) in &run.reads {
            let [_, _, _, h, p] = bounds[(line - 2) as usize];
            assert!(
                held as u64 <= h && pending as u64 <= p,
                "θ = {theta}, line {line}: {held} held, {pending} not ended, the bound's {h} and {p}"
            );
        }
        let mut wider = false;
        for past in [1, 500, 1_301, 3_107, 5_000] {
            let run = judged(L - theta, &|_, _| theta + past, &records);
            let at = peaks_at(L + past, &records);
            assert!(
                run.held as u64 <= at.held && run.pending as u64 <= at.pending,
                "θ = {theta}, {past} past it: {} and {} against the bound at a horizon {past} further out, {at:?}",
                run.held,
                run.pending
            );
            wider |= run.held as u64 > own.held;
        }
        assert!(wider, "θ = {theta}: no lag past the slack held more");
    }
}

/// Members of a barrier key 200 µs apart, every one answered at its
/// deadline, and the key's holder after the last — over a span many
/// timeouts long, so that the bound counts a window of them.
fn members(n: u64) -> Vec<Record> {
    let mut records: Vec<Record> = (0..n)
        .map(|i| step(id("device", i, "managed", 0), 1 + i * 200))
        .collect();
    let mut holder = step(id("tenant", 1, "report", 0), 1 + n * 200);
    holder.after.push(Dep::Each {
        kind: "device".into(),
        scope: vec![7],
        label: "managed".into(),
        n: 0,
        on: On::Settled,
        count: Some(n),
    });
    records.push(holder);
    records
}

/// DS F1 of amendment 11's round: a barrier key frees its members in order,
/// so one member's end taken past the read-ahead's slack holds the members
/// planned after it that ended meanwhile — more the later it is taken —,
/// what no count allows; within the slack, nothing past the bound.
#[test]
fn a_barrier_key_amplifies_a_taking_past_the_slack() {
    let records = members(200);
    let own = peaks(T, &records);
    let (_, bounds) = run_bounded(plan_header(T), &records, &NoHost, 1_000);
    let theta = L / 2;
    // The first member judged at the slack, then past it.
    let first = |lag: u64| move |line: u64, _: u32| if line == 2 { lag } else { 0 };
    let within = judged(L - theta, &first(theta), &records);
    assert!(
        within.held as u64 <= own.held,
        "{} held, {}",
        within.held,
        own.held
    );
    for &(line, held, _) in &within.reads {
        assert!(held as u64 <= bounds[(line - 2) as usize][3], "line {line}");
    }
    let past: Vec<usize> = [theta + 1_000, theta + 2_000, theta + 4_000]
        .into_iter()
        .map(|lag| judged(L - theta, &first(lag), &records).held)
        .collect();
    eprintln!(
        "a barrier's members held: the plan's {}, past the slack {past:?}",
        own.held
    );
    assert!(
        past[0] as u64 > own.held && past.windows(2).all(|w| w[0] < w[1]),
        "{past:?} against the plan's {}",
        own.held
    );
}
