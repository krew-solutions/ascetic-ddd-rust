//! ADR-0047 decision 24: a run's report from its journal — each operation's
//! counts and latencies by percentile, the harness's lag, the run's validity —
//! against runs of `sim` whose every time the script states.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use ascetic_ddd_command_log::record::{Action, Header, On, Record};
use ascetic_ddd_scheduler::journal::{self, Fault, FaultClass, JournalError, Line, Reader};
use ascetic_ddd_scheduler::machine::{Judgement, MACHINE_REVISION};
use ascetic_ddd_scheduler::report::{Report, report};
use ascetic_ddd_scheduler::sim::{self, Attempt};
use fixture::*;

fn journal_header(header: &Header) -> journal::Header {
    journal::Header {
        journal: journal::JOURNAL_VERSION,
        machine: MACHINE_REVISION,
        source: "report".to_owned(),
        log: "0".repeat(64),
        validator: "a test's validator".to_owned(),
        read_ahead: 0,
        jitter: header.profile.jitter,
        resend: header.profile.resend,
        catch_up: 0,
        namespace: 1,
        t0: Some(1_763_640_000_000_000),
        gates: Vec::new(),
        judging: None,
        admission: None,
    }
}

fn folded(header: &Header, ran: &sim::Run, window: u64) -> Report {
    report(
        &journal_header(header),
        window,
        ran.journal.iter().cloned().map(Ok::<Line, JournalError>),
    )
}

/// A header whose J is large enough that `sim`'s lag never passes it.
fn roomy() -> Header {
    let mut h = header();
    h.profile.jitter = 10_000;
    h
}

fn op<'a>(r: &'a Report, label: &str) -> &'a ascetic_ddd_scheduler::report::Row {
    &r.operations
        .iter()
        .find(|o| o.label == label)
        .unwrap_or_else(|| panic!("no operation {label}: {r}"))
        .row
}

#[test]
fn a_root_s_latency_is_its_send_and_its_answer_and_its_service_the_answer() {
    let header = roomy();
    let records: Vec<Record> = (0..20u64)
        .map(|i| call("read", i + 1, 0, i * 1_000, 0))
        .collect();
    let script = |line: u64, _: u32, _: &Record| Attempt {
        sent_after: line % 7 * 3,
        ..Attempt::expected(10 + line * 5)
    };
    let ran = sim::run(header.clone(), &records, W, &script).unwrap();
    let r = folded(&header, &ran, W);
    let mut latency: Vec<u64> = (2..22u64).map(|l| l % 7 * 3 + 10 + l * 5).collect();
    let mut service: Vec<u64> = (2..22u64).map(|l| 10 + l * 5).collect();
    latency.sort_unstable();
    service.sort_unstable();
    let rank = |v: &[u64], q: u64| v[(v.len() as u64 * q).div_ceil(100) as usize - 1];
    let row = op(&r, "read");
    assert_eq!((row.read, row.expected, row.attempts), (20, 20, 20), "{r}");
    assert_eq!(row.latency.count, 20);
    assert_eq!(row.latency.p50, Some(rank(&latency, 50)), "{r}");
    assert_eq!(row.latency.p90, Some(rank(&latency, 90)), "{r}");
    assert_eq!(row.latency.max, latency.last().copied(), "{r}");
    assert_eq!(row.latency_ok, row.latency);
    assert_eq!(row.service.p50, Some(rank(&service, 50)), "{r}");
    assert_eq!(row.service.max, service.last().copied(), "{r}");
    assert_eq!(row.statuses.none, 20, "sim's answers carry no status");
    assert_eq!(r.all, *row);
    assert!(r.validity.valid, "{r}");
    assert_eq!((r.from, r.to), (0, 19_000 + latency_of(21)));
}

fn latency_of(line: u64) -> u64 {
    line % 7 * 3 + 10 + line * 5
}

#[test]
fn a_dependent_s_latency_runs_from_its_dependency_s_end() {
    let header = roomy();
    let parent = call("read", 1, 0, 0, 0);
    let child = after(call("update", 2, 0, 0, 0), &parent.step, On::Expected);
    let records = vec![parent, child];
    let script =
        |line: u64, _: u32, _: &Record| Attempt::expected(if line == 2 { 200 } else { 10 });
    let ran = sim::run(header.clone(), &records, W, &script).unwrap();
    let r = folded(&header, &ran, W);
    assert_eq!(op(&r, "read").latency.max, Some(200), "{r}");
    assert_eq!(op(&r, "update").latency.max, Some(10), "{r}");
    assert_eq!(r.all.latency.count, 2);
}

/// A poll of group `g` caused by `cause`, awaiting it as expected.
fn caused_poll(g: u64, at: u64, cause: &Record) -> Record {
    let mut r = after(polling(g, 0, at, 300, 1_500), &cause.step, On::Expected);
    if let Action::Observe(o) = &mut r.action {
        o.cause = cause.step.clone();
    }
    r
}

#[test]
fn an_observation_s_time_to_its_fact_runs_from_its_cause_s_planned_start() {
    let header = roomy();
    let script =
        |line: u64, _: u32, _: &Record| Attempt::expected(if line == 2 { 100 } else { 50 });
    // Read with its cause, which is not yet released: it waits for the cause's
    // planned start — 0; probed at the cause's end, 100, seen at 150.
    let cause = call("update", 1, 0, 0, 0);
    let records = vec![cause.clone(), caused_poll(1, 0, &cause)];
    let ran = sim::run(header.clone(), &records, W, &script).unwrap();
    let r = folded(&header, &ran, W);
    assert_eq!(op(&r, "watched").latency.max, Some(150), "{r}");
    // Read while its cause awaits a root and is not yet released: it waits for
    // the cause's release — its planned start the root's end, 100; the cause
    // ends at 200, the poll is probed then and sees its fact at 250.
    let root = call("read", 9, 0, 0, 0);
    let cause = after(call("update", 1, 0, 0, 0), &root.step, On::Expected);
    let records = vec![root, cause.clone(), caused_poll(1, 0, &cause)];
    let ran = sim::run(header.clone(), &records, W, &|line, _, _| {
        Attempt::expected(if line == 4 { 50 } else { 100 })
    })
    .unwrap();
    let r = folded(&header, &ran, W);
    assert_eq!(op(&r, "watched").latency.max, Some(150), "{r}");
    let cause = call("update", 1, 0, 0, 0);
    // Read after its cause ended: its planned start kept for W; probed at its
    // own plan, 900, seen at 950.
    let records = vec![cause.clone(), caused_poll(1, 900, &cause)];
    let ran = sim::run(header.clone(), &records, 0, &script).unwrap();
    let r = folded(&header, &ran, W);
    assert_eq!(op(&r, "watched").latency.max, Some(950), "{r}");
    assert_eq!(op(&r, "watched").orphaned, 0);
    // The same run, its cause out of a window of 0: orphaned, no sample.
    let r = folded(&header, &ran, 0);
    assert_eq!(op(&r, "watched").orphaned, 1, "{r}");
    assert_eq!(op(&r, "watched").latency.count, 0);
    assert_eq!(op(&r, "watched").expected, 1);
    // Its own cause: from its own planned start.
    let records = vec![polling(3, 0, 400, 300, 1_500)];
    let ran = sim::run(header.clone(), &records, W, &script).unwrap();
    let r = folded(&header, &ran, W);
    assert_eq!(op(&r, "watched").latency.max, Some(100), "{r}");
}

#[test]
fn the_harness_s_lag_within_j_is_valid_and_past_it_is_not() {
    let records: Vec<Record> = (0..10u64)
        .map(|i| call("read", i + 1, 0, i * 1_000, 0))
        .collect();
    let script = |_: u64, _: u32, _: &Record| Attempt::expected(20);
    for (late, valid) in [(200u64, true), (201, false)] {
        let mut header = header();
        header.profile.jitter = 200;
        // Every step read `late` past its planned start.
        let ran = sim::run_reading(header.clone(), &records, 0, &|_| late, &script).unwrap();
        let r = folded(&header, &ran, W);
        assert_eq!(r.lag.read.max, Some(late), "{r}");
        assert_eq!(
            r.lag.dispatch.max,
            Some(0),
            "a step read late is dispatched at its release"
        );
        assert_eq!(r.lag.total.max, Some(late), "{r}");
        assert_eq!(
            r.all.latency.max,
            Some(late + 20),
            "a step's latency runs from its planned start, not its release: {r}"
        );
        assert_eq!(r.validity.valid, valid, "{r}");
        if !valid {
            assert_eq!(r.validity.over, vec!["total".to_owned()]);
            assert!(
                r.to_string().contains("INVALID: total p99 201 > J 200"),
                "{r}"
            );
        }
    }
}

#[test]
fn a_fault_or_a_journal_cut_short_makes_the_run_invalid() {
    let header = roomy();
    let records = vec![call("read", 1, 0, 0, 0)];
    let ran = sim::run(header.clone(), &records, W, &|_, _, _| Attempt::expected(5)).unwrap();
    let jh = journal_header(&header);
    let mut lines: Vec<Line> = ran.journal.clone();
    lines.push(Line::Fault(Fault {
        at: 10,
        class: FaultClass::Backstop { line: 2 },
    }));
    let r = report(&jh, W, lines.into_iter().map(Ok));
    assert_eq!((r.validity.faults, r.validity.valid), (1, false), "{r}");
    let cut = ran
        .journal
        .iter()
        .cloned()
        .map(Ok)
        .chain([Err(JournalError::Truncated)]);
    let r = report(&jh, W, cut);
    assert_eq!(
        (r.validity.complete, r.validity.valid),
        (false, false),
        "{r}"
    );
    assert!(r.to_string().contains("truncated"), "{r}");
}

#[test]
fn a_wake_that_ends_a_step_is_a_dispatch_s_lag_and_a_skip_has_no_latency() {
    let header = roomy();
    // A poll that never sees its fact ends unknown by its wake at its deadline;
    // every wake taken 7 µs late. The step awaiting it is skipped.
    let poll = polling(1, 0, 0, 300, 1_500);
    let dependent = after(call("read", 2, 0, 0, 0), &poll.step, On::Expected);
    let records = vec![poll, dependent];
    let script = |_: u64, _: u32, _: &Record| Attempt {
        judgement: Judgement::Unexpected,
        ..Attempt::expected(20)
    };
    let ran = sim::run_waking_late(header.clone(), &records, W, &|_| 0, &|_| 7, &script).unwrap();
    let r = folded(&header, &ran, W);
    let woken = ran
        .journal
        .iter()
        .filter(|l| matches!(l, Line::End(e) if e.wake.is_some()))
        .count() as u64;
    assert!(woken >= 1, "{r}");
    assert_eq!(r.lag.dispatch.count, r.all.attempts + woken, "{r}");
    assert_eq!(r.lag.dispatch.max, Some(7), "{r}");
    let poll = op(&r, "watched");
    assert_eq!((poll.unknown, poll.latency.count), (1, 1), "{r}");
    assert_eq!(
        poll.latency.max,
        Some(1_500),
        "dated at its deadline: a lower bound"
    );
    let skipped = op(&r, "read");
    assert_eq!((skipped.skipped, skipped.latency.count), (1, 0), "{r}");
}

#[test]
fn an_answer_judged_past_j_after_its_arrival_makes_the_run_invalid() {
    let records: Vec<Record> = (0..10u64)
        .map(|i| call("read", i + 1, 0, i * 5_000, 0))
        .collect();
    for (judging, valid) in [(200u64, true), (201, false)] {
        let mut header = header();
        header.profile.jitter = 200;
        let ran = sim::run_judging_by(
            header.clone(),
            &records,
            W,
            &|_| 0,
            &|_, _| judging,
            &|_, _, _, _| Attempt::expected(20),
        )
        .unwrap();
        let r = folded(&header, &ran, W);
        assert_eq!(r.lag.judging.max, Some(judging), "{r}");
        assert_eq!(
            r.all.service.max,
            Some(20),
            "an attempt's service ends at its answer's arrival, not its judgement: {r}"
        );
        assert_eq!(r.validity.valid, valid, "{r}");
        if !valid {
            assert_eq!(r.validity.over, vec!["judging".to_owned()]);
        }
    }
}

/// A never-sent attempt's closing report, after its step's end, is the
/// harness's lag: its hand-off and its thread's lag counted with every sent
/// attempt's.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test reads a golden run from its file"
)]
fn a_never_sent_attempt_s_closing_report_is_in_the_harness_s_lag() {
    for name in ["retry_never_sent", "last_poll_never_sent"] {
        let path = format!("{}/golden/runs/{name}.jsonl", env!("CARGO_MANIFEST_DIR"));
        let bytes = std::fs::read(&path).unwrap();
        let reader = Reader::new(std::io::Cursor::new(bytes.clone())).unwrap();
        let h = reader.header().clone();
        let lines: Vec<Line> = reader.map(Result::unwrap).collect();
        let mut first = std::collections::BTreeSet::new();
        let sent = lines
            .iter()
            .filter(|l| matches!(l, Line::Sent(s) if first.insert((s.line, s.attempt))))
            .count() as u64;
        let reports = lines
            .iter()
            .filter(|l| matches!(l, Line::Answer(a) if a.unsent.is_some()))
            .count() as u64;
        assert!(reports >= 1, "{name}");
        let r = report(&h, u64::MAX, lines.into_iter().map(Ok));
        assert_eq!(r.lag.handoff.count, sent + reports, "{name}: {r}");
        assert_eq!(r.lag.source.count, sent + reports, "{name}: {r}");
    }
}

/// Every golden run folds; its ends are its reads, and its latencies its ends
/// but its skips and its orphans.
#[test]
#[expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "a test reads the golden runs from their directory"
)]
fn every_golden_run_folds_and_its_counts_add_up() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("golden/runs");
    let mut runs = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let reader =
            Reader::new(std::io::BufReader::new(std::fs::File::open(&path).unwrap())).unwrap();
        let h = reader.header().clone();
        let r = report(&h, u64::MAX, reader);
        let rows = r.operations.iter().map(|o| &o.row).chain([&r.all]);
        for row in rows {
            let ends = row.expected + row.unexpected + row.unknown + row.skipped;
            if r.validity.complete && r.validity.faults == 0 {
                assert_eq!(row.read, ends, "{}: {r}", path.display());
            }
            assert_eq!(
                row.latency.count + row.orphaned,
                ends - row.skipped,
                "{}: {r}",
                path.display()
            );
            assert!(
                row.latency_ok.count <= row.expected,
                "{}: {r}",
                path.display()
            );
        }
        runs += 1;
    }
    assert!(runs >= 40, "{runs} golden runs");
    // The journal of every variant, its fields at their bounds: no panic.
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("golden/journal.jsonl");
    let reader = Reader::new(std::io::BufReader::new(std::fs::File::open(&path).unwrap())).unwrap();
    let h = reader.header().clone();
    let _ = report(&h, u64::MAX, reader).to_string();
}
