//! K2b-7e-6b-0 and K2b-7e-6b-4 of ADR-0047 (decision 23's step 3b, its
//! amendment 8): the counterfactual pair. Every clean corpus log run in `sim`
//! with its answers judged a drawn time after they arrive (D) and judged at
//! once (Z), on a grid — the corpus's timeouts and short ones; seeded
//! scripts, every call answered at its deadline, and a stand answering an
//! observation not yet until an instant —; the steps no delayed judgement
//! reaches — by a step dependency, a barrier, a hole or an observation's
//! cause — compared line for line (P1). Under the judging floor a judgement
//! held every step, and P1 failed (K2b-7e-6b-0: 199 of 4,813 steps); with
//! nothing held while an answer is judged, it holds.

#[path = "../../command-log/tests/fixture/mod.rs"]
#[allow(unused_imports, clippy::disallowed_methods, clippy::disallowed_types)]
mod fixture;

use std::collections::{BTreeMap, BTreeSet};

use ascetic_ddd_command_log::record::{Action, Dep, Header, Record};
use ascetic_ddd_command_log::validate::{NoHost, holes};
use ascetic_ddd_faker::{Key, Seed};
use ascetic_ddd_scheduler::journal;
use ascetic_ddd_scheduler::machine::{Captured, End, Judgement};
use ascetic_ddd_scheduler::sim::{Attempt, Conduct, run_judging_by};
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

/// A stand answering an observation not yet until an instant — the line's
/// planned one plus a drawn quarter, half or three quarters of its timeout —,
/// as expected from then, each probe answered after a drawn latency; every
/// other step as the seeded script answers it. A poll dispatched late by a
/// judgement reaches the instant in fewer polls.
fn not_yet(seed: u64, log: &str) -> impl Fn(u64, u64, u32, &Record) -> Attempt + use<> {
    let seeded = script(seed, log);
    let root = Key::root(Seed(seed)).child(log).child("not_yet");
    move |dispatched, line, attempt, r| {
        let Action::Observe(o) = &r.action else {
            return seeded(line, attempt, r);
        };
        let k = root.at(line);
        let until = r.at + o.timeout * (1 + k.child("until").unit().raw() % 3) / 4;
        let latency = 1 + k.at(u64::from(attempt)).child("answer").unit().raw() % 300;
        let judgement = if dispatched + latency < until {
            Judgement::Unexpected
        } else {
            Judgement::Expected(vec![])
        };
        Attempt {
            code: None,
            after: None,
            sent_after: 0,
            answer_after: Some(latency),
            judgement,
            conduct: Conduct::default(),
        }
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

/// A journal line's instant, for the lines P1 compares.
fn at_of(l: &journal::Line) -> Option<u64> {
    match l {
        journal::Line::Read(r) => Some(r.at),
        journal::Line::Released(r) => Some(r.at),
        journal::Line::Dispatch(d) => Some(d.at),
        journal::Line::Sent(s) => Some(s.at),
        journal::Line::Answer(a) => Some(a.at),
        journal::Line::End(e) => Some(e.at),
        _ => None,
    }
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
    delayed: u64,
    /// Unreached steps with a line stamped inside an answer's open interval
    /// between its arrival and its judgement: the ones a floor would move.
    overlapping: u64,
    p1_violations: u64,
    censored_in_d_only: u64,
    polls_unknown_at_deadline_in_d_only: u64,
}

/// P1 (decision 23's amendment 8): on every cell of the grid, a step no
/// delayed judgement reaches journals the same lines judged at once and
/// judged late; the grid's judgements reach steps in every cell. The shapes
/// the amended decision names are counted beside it: calls expected at none
/// and censored at a delay — the window shortened —, observations expected
/// at none and ended unknown by their wake at a delay.
#[test]
fn a_step_no_judgement_reaches_journals_the_same_lines() {
    let mut grids: BTreeMap<&str, Counts> = BTreeMap::new();
    let mut first: Option<String> = None;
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
            type S = Box<dyn Fn(u64, u64, u32, &Record) -> Attempt>;
            let seeded = |seed| -> S {
                let s = script(seed, &name);
                Box::new(move |_, line, attempt, r| s(line, attempt, r))
            };
            let at = at_deadline(header.clone());
            let scripts: Vec<(&str, u64, S)> = vec![
                ("seeded", 1, seeded(1)),
                ("seeded", 2, seeded(2)),
                (
                    "at_deadline",
                    0,
                    Box::new(move |_, line, attempt, r| at(line, attempt, r)),
                ),
                ("not_yet", 3, Box::new(not_yet(3, &name))),
            ];
            for (sname, seed, s) in scripts {
                let j = judging(seed, &name, 2_000);
                let z =
                    run_judging_by(header.clone(), &records, 0, &|_| 0, &|_, _| 0, &*s).unwrap();
                let d = run_judging_by(header.clone(), &records, 0, &|_| 0, &j, &*s).unwrap();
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
                // The open intervals in which an answer was being judged.
                let judging: Vec<(u64, u64)> = d
                    .journal
                    .iter()
                    .filter_map(|l| match l {
                        journal::Line::Answer(a) if a.arrived < a.at => Some((a.arrived, a.at)),
                        _ => None,
                    })
                    .collect();
                let c = grids
                    .entry(match (hname, sname) {
                        ("corpus", "seeded") => "corpus/seeded",
                        ("corpus", "at_deadline") => "corpus/at_deadline",
                        ("corpus", _) => "corpus/not_yet",
                        (_, "seeded") => "short/seeded",
                        (_, "at_deadline") => "short/at_deadline",
                        _ => "short/not_yet",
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
                    if reach.contains(&line) {
                        c.delayed += 1;
                    } else {
                        c.unreached += 1;
                        let inside = lines_of(&d.journal, line).iter().any(|l| {
                            at_of(l).is_some_and(|t| judging.iter().any(|(a, j)| *a < t && t < *j))
                        });
                        if inside {
                            c.overlapping += 1;
                        }
                        if lines_of(&z.journal, line) != lines_of(&d.journal, line) {
                            c.p1_violations += 1;
                            first.get_or_insert_with(|| {
                                format!(
                                    "{name}/{hname}/{sname} line {line}: at none {:?}, judged late {:?}",
                                    lines_of(&z.journal, line),
                                    lines_of(&d.journal, line)
                                )
                            });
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
            "PAIR {grid}: runs={} steps={} unreached={} delayed={} overlapping={} p1_violations={} censored_in_d_only={} polls_unknown_at_deadline_in_d_only={}",
            c.runs,
            c.steps,
            c.unreached,
            c.delayed,
            c.overlapping,
            c.p1_violations,
            c.censored_in_d_only,
            c.polls_unknown_at_deadline_in_d_only
        );
    }
    assert_eq!(grids.len(), 6, "every cell of the grid");
    // Not vacuous: in every cell some step no judgement reaches has a line
    // stamped while an answer was being judged — where a floor would hold it.
    for (grid, c) in &grids {
        assert!(
            c.delayed > 0 && c.overlapping > 0,
            "{grid}: nothing to tell apart"
        );
    }
    assert!(
        grids.values().all(|c| c.p1_violations == 0),
        "P1: a step no judgement reaches journals otherwise; the first: {}",
        first.unwrap_or_default()
    );
}

/// A run's journal folded: each line's class, from line 2.
fn classes(
    name: &str,
    header: &Header,
    records: &[Record],
    ran: &ascetic_ddd_scheduler::sim::Run,
) -> Vec<ascetic_ddd_scheduler::verdict::Class> {
    use ascetic_ddd_scheduler::journal::{JOURNAL_VERSION, Reader, Writer};
    use ascetic_ddd_scheduler::machine::MACHINE_REVISION;
    use ascetic_ddd_scheduler::verdict::{Log, fold};
    let log = String::from_utf8(bytes(header.clone(), records)).unwrap();
    let identity = serde_json::from_str::<serde_json::Value>(log.lines().last().unwrap()).unwrap()
        ["trailer"]["sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    let journal_header = journal::Header {
        journal: JOURNAL_VERSION,
        machine: MACHINE_REVISION,
        source: "pair".to_owned(),
        log: identity.clone(),
        validator: "a test's validator".to_owned(),
        read_ahead: 0,
        jitter: header.profile.jitter,
        resend: header.profile.resend,
        catch_up: header.profile.reserve / 2,
        namespace: 1,
        t0: Some(1_763_640_000_000_000),
        gates: Vec::new(),
        judging: None,
        admission: None,
    };
    let mut writer = Writer::new(Vec::new(), journal_header.clone()).unwrap();
    for l in &ran.journal {
        writer.line(l).unwrap();
    }
    let bytes = writer.finish().unwrap().0;
    let open = || Reader::new(std::io::Cursor::new(bytes.clone())).unwrap();
    let folded = fold(
        &journal_header,
        &Log {
            sha256: identity,
            records: records.len() as u64,
        },
        open(),
        open(),
    );
    assert!(!folded.classes.is_empty(), "{name}: {:?}", folded.verdict);
    folded.classes
}

/// The chain accumulation (decision 23's amendment 4, K2b-7e-6b's owed): on
/// the pair's grid, a step a Root when its answers are judged late and not
/// when judged at once, whose critical chain's harness lateness — each link's
/// dispatches past their dues — sums past J while every link stays within
/// it: the fold, excusing link by link, would charge the system with what the
/// harness summed. A nonzero count makes the accumulation due, with its own
/// round. Measured on purpose, its counts printed.
#[test]
#[ignore = "a measurement, run on purpose: the chain accumulation"]
fn the_chain_accumulation_on_the_pair_s_grid() {
    use ascetic_ddd_scheduler::machine::Critical;
    use ascetic_ddd_scheduler::verdict::Class;
    let mut grids: BTreeMap<&str, (u64, u64, u64, u64)> = BTreeMap::new();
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
            type S = Box<dyn Fn(u64, u64, u32, &Record) -> Attempt>;
            let seeded = |seed| -> S {
                let s = script(seed, &name);
                Box::new(move |_, line, attempt, r| s(line, attempt, r))
            };
            let at = at_deadline(header.clone());
            let scripts: Vec<(&str, u64, S)> = vec![
                ("seeded", 1, seeded(1)),
                ("seeded", 2, seeded(2)),
                (
                    "at_deadline",
                    0,
                    Box::new(move |_, line, attempt, r| at(line, attempt, r)),
                ),
                ("not_yet", 3, Box::new(not_yet(3, &name))),
            ];
            for (sname, seed, s) in scripts {
                let j = judging(seed, &name, 2_000);
                let z =
                    run_judging_by(header.clone(), &records, 0, &|_| 0, &|_, _| 0, &*s).unwrap();
                let d = run_judging_by(header.clone(), &records, 0, &|_| 0, &j, &*s).unwrap();
                let cz = classes(&name, &header, &records, &z);
                let cd = classes(&name, &header, &records, &d);
                // Each line's dispatches past their dues, summed as the fold
                // sums a step's harness lateness, in the delayed run.
                let mut late: BTreeMap<u64, u64> = BTreeMap::new();
                for l in &d.journal {
                    if let journal::Line::Dispatch(x) = l {
                        *late.entry(x.line).or_default() += x.at.saturating_sub(x.due);
                    }
                }
                let critical: BTreeMap<u64, Option<Critical>> =
                    d.entries.iter().map(|e| (e.line, e.critical)).collect();
                let jitter = header.profile.jitter;
                let cell = grids
                    .entry(match (hname, sname) {
                        ("corpus", "not_yet") => "corpus/not_yet",
                        ("corpus", _) => "corpus/other",
                        (_, "not_yet") => "short/not_yet",
                        _ => "short/other",
                    })
                    .or_default();
                cell.0 += 1;
                for (i, (z, dd)) in cz.iter().zip(&cd).enumerate() {
                    if *dd != Class::Root || *z == Class::Root {
                        continue;
                    }
                    cell.1 += 1;
                    let e = d.entries.iter().find(|e| e.line == i as u64 + 2).unwrap();
                    eprintln!(
                        "ROOT-AT-D {name}/{hname}/{sname} line {}: {:?} at none, {:?} ended {} released {} dispatched {:?} attempts {}",
                        i + 2,
                        z,
                        e.end,
                        e.ended,
                        e.released,
                        e.dispatched,
                        e.attempts
                    );
                    // The chain: the step, its critical dependency, theirs.
                    let mut line = i as u64 + 2;
                    let (mut sum, mut worst, mut links) = (0u64, 0u64, 0u64);
                    let mut seen = std::collections::BTreeSet::new();
                    while seen.insert(line) {
                        let l = late.get(&line).copied().unwrap_or(0);
                        sum += l;
                        worst = worst.max(l);
                        links += 1;
                        match critical.get(&line).copied().flatten() {
                            Some(Critical::Step(c) | Critical::Member(c)) => line = c,
                            None => break,
                        }
                    }
                    if sum > jitter && worst <= jitter {
                        cell.2 += 1;
                        eprintln!(
                            "ACCUMULATED {name}/{hname}/{sname} line {}: {links} links, {sum} µs summed, the worst {worst}",
                            i + 2
                        );
                    }
                    if worst > jitter {
                        cell.3 += 1;
                    }
                }
            }
        }
    }
    for (grid, (runs, roots, accumulated, one_link)) in &grids {
        eprintln!(
            "CHAIN {grid}: runs={runs} roots_at_d_only={roots} accumulated_past_j={accumulated} one_link_past_j={one_link}"
        );
    }
}
