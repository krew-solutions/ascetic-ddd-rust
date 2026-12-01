//! K2b-7e-6b-0 of ADR-0047 (decision 23's step 3b): the counterfactual pair's
//! harness. Every clean corpus log run in `sim` with its answers judged a
//! drawn time after they arrive (D) and judged at once (Z); the steps no
//! delayed judgement reaches — by a step dependency, a barrier, a hole or an
//! observation's cause — compared line for line (P1). Under today's floor a
//! judgement holds every step, so P1 fails; once the floor is gone it must
//! hold. Run on purpose, its counts printed: K2b-7e-6b-4 makes P1 an
//! assertion.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::collections::{BTreeMap, BTreeSet};

use ascetic_ddd_command_log::record::{Action, Dep, Header, Record};
use ascetic_ddd_command_log::validate::{NoHost, holes};
use ascetic_ddd_faker::{Key, Seed};
use ascetic_ddd_scheduler::journal;
use ascetic_ddd_scheduler::machine::{Captured, End, Judgement};
use ascetic_ddd_scheduler::sim::{Attempt, Conduct, run_judging, run_reading};
use fixture::*;

/// The reference's script (`tests/reference.rs`): mostly expected, refusals
/// of every kind, some answers never coming.
fn script(seed: u64, log: &str) -> impl Fn(u64, u32, &Record) -> Attempt + use<> {
    let root = Key::root(Seed(seed)).child(log);
    move |line, attempt, r| {
        let k = root.at(line).at(u64::from(attempt));
        let draw = |label: &str, m: u64| k.child(label).unit().raw() % m;
        let judgement = match draw("judgement", 20) {
            0 => Judgement::Unexpected,
            1 => Judgement::NotTaken,
            2 => Judgement::Unknown,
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

/// Every attempt answered as expected exactly at its deadline (the plan's
/// own bound's schedule): a call's window used whole.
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

/// One answer in eight judged a drawn time after it arrives, up to `most`
/// µs; the rest at once: most steps no delay reaches.
fn judging(seed: u64, log: &str, most: u64) -> impl Fn(u64, u32) -> u64 + use<> {
    let root = Key::root(Seed(seed)).child(log).child("judging");
    move |line, attempt| {
        let k = root.at(line).at(u64::from(attempt));
        match k.child("some").unit().raw() % 8 {
            0 => 1 + k.child("by").unit().raw() % most,
            _ => 0,
        }
    }
}

/// The lines a delayed judgement may reach, conservatively: a line with any
/// attempt judged late, then every line depending on one by a step, every
/// barrier holder, every reader of a hole, every observation whose cause is
/// reached.
fn reached(records: &[Record], delayed: &dyn Fn(u64) -> bool) -> BTreeSet<u64> {
    let line_of: BTreeMap<_, u64> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (r.step.clone(), i as u64 + 2))
        .collect();
    let mut out = BTreeSet::new();
    for (i, r) in records.iter().enumerate() {
        let line = i as u64 + 2;
        let by_dep = r.after.iter().any(|d| match d {
            Dep::Step { step, .. } => line_of.get(step).is_some_and(|l| out.contains(l)),
            Dep::Each { .. } => true,
        });
        let by_cause = matches!(&r.action, Action::Observe(o)
            if line_of.get(&o.cause).is_none_or(|l| out.contains(l)));
        if delayed(line) || by_dep || by_cause || !holes(r).is_empty() {
            out.insert(line);
        }
    }
    out
}

/// A line's journal lines, its number's: what P1 compares.
fn lines_of(journal: &[journal::Line], line: u64) -> Vec<&journal::Line> {
    journal
        .iter()
        .filter(|l| match l {
            journal::Line::Read(r) => r.line == line,
            journal::Line::Released(r) => r.line == line,
            journal::Line::Dispatch(d) => d.line == line,
            journal::Line::Sent(s) => s.line == line,
            journal::Line::Answer(a) => a.line == line,
            journal::Line::End(e) => e.line == line,
            _ => false,
        })
        .collect()
}

#[derive(Default)]
struct Counts {
    runs: u64,
    steps: u64,
    unreached: u64,
    p1_violations: u64,
    censored_in_d_only: u64,
    polls_unknown_at_deadline_in_d_only: u64,
}

#[test]
#[ignore = "a measurement, run on purpose: the pair on today's floor"]
fn the_pair_on_today_s_floor() {
    let mut grids: BTreeMap<&str, Counts> = BTreeMap::new();
    for (name, records) in fixture::corpus::logs() {
        let mut headers = vec![("corpus", fixture::corpus::corpus_header())];
        if name.matches('-').count() == 1 {
            headers.push(("short", fixture::corpus::short_header()));
        }
        for (hname, header) in headers {
            let (report, _) = run_bounded(header.clone(), &records, &NoHost, 1_000);
            if !report.violations.is_empty() {
                continue;
            }
            type S = Box<dyn Fn(u64, u32, &Record) -> Attempt>;
            let scripts: Vec<(&str, u64, S)> = vec![
                ("seeded", 1, Box::new(script(1, &name))),
                ("seeded", 2, Box::new(script(2, &name))),
                ("at_deadline", 0, Box::new(at_deadline(header.clone()))),
            ];
            for (sname, seed, s) in scripts {
                let j = judging(seed, &name, 2_000);
                let z = run_reading(header.clone(), &records, 0, &|_| 0, &*s).unwrap();
                let d = run_judging(header.clone(), &records, 0, &|_| 0, &j, &*s).unwrap();
                // An answer D took, judged late: its line is delayed.
                let judged: BTreeSet<u64> = d
                    .journal
                    .iter()
                    .filter_map(|l| match l {
                        journal::Line::Answer(a)
                            if a.ignored.is_none() && j(a.line, a.attempt) > 0 =>
                        {
                            Some(a.line)
                        }
                        _ => None,
                    })
                    .collect();
                let delayed = |line: u64| judged.contains(&line);
                let reach = reached(&records, &delayed);
                let c = grids
                    .entry(match (hname, sname) {
                        ("corpus", "seeded") => "corpus/seeded",
                        ("corpus", _) => "corpus/at_deadline",
                        (_, "seeded") => "short/seeded",
                        _ => "short/at_deadline",
                    })
                    .or_default();
                c.runs += 1;
                let ends =
                    |r: &ascetic_ddd_scheduler::sim::Run| -> BTreeMap<u64, (End, Option<u64>)> {
                        r.entries
                            .iter()
                            .map(|e| (e.line, (e.end.clone(), e.wake)))
                            .collect()
                    };
                let (ez, ed) = (ends(&z), ends(&d));
                for (i, r) in records.iter().enumerate() {
                    let line = i as u64 + 2;
                    c.steps += 1;
                    if !reach.contains(&line) {
                        c.unreached += 1;
                        if lines_of(&z.journal, line) != lines_of(&d.journal, line) {
                            c.p1_violations += 1;
                        }
                    }
                    let poll = matches!(r.action, Action::Observe(_));
                    match (ez.get(&line), ed.get(&line)) {
                        (Some((End::Expected, _)), Some((End::Unknown, None))) if !poll => {
                            c.censored_in_d_only += 1;
                        }
                        (Some((End::Expected, _)), Some((End::Unknown, Some(_)))) if poll => {
                            c.polls_unknown_at_deadline_in_d_only += 1;
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    for (grid, c) in &grids {
        eprintln!(
            "PAIR {grid}: runs={} steps={} unreached={} p1_violations={} censored_in_d_only={} polls_unknown_at_deadline_in_d_only={}",
            c.runs,
            c.steps,
            c.unreached,
            c.p1_violations,
            c.censored_in_d_only,
            c.polls_unknown_at_deadline_in_d_only
        );
    }
}
