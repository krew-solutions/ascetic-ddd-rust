//! A deterministic stand (ADR-0047 § Executors): the machine driven in
//! virtual time by a script that says, for each attempt, when its bytes leave,
//! when its answer comes and how it is judged. A handler that does not answer
//! by the deadline reports unknown at it, as the shell's will; an answer past
//! it is taken only as its carrier's conduct says ([`Conduct`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use ascetic_ddd_command_log::LogError;
use ascetic_ddd_command_log::record::{Action, Dep, Header, Hole, Probe, Record, Subject, Value};

use crate::frontier::Frontier;
use crate::journal;
use crate::machine::{
    Captured, Code, End, Entry, Input, Judgement, Line, Machine, Output, Refusal, Seen, Unsent,
};
use crate::order::Ordered;

/// What becomes of one attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempt {
    /// Microseconds from dispatch until its bytes leave.
    pub sent_after: u64,
    /// Microseconds from its bytes leaving until its answer, if it comes.
    pub answer_after: Option<u64>,
    /// How its answer is judged.
    pub judgement: Judgement,
    /// Microseconds its answer's `Retry-After` asks for (ADR-0047 decision
    /// 15).
    pub after: Option<u64>,
    /// Its answer's problem code, as the journal may carry it: the most an
    /// answer's facts hold beside its judgement (ADR-0047 K2b-7e-6b-2c-4).
    pub code: Option<Code>,
    /// What its carrier does past its deadline (ADR-0047 K2b-7e-6b-2d).
    pub conduct: Conduct,
}

/// What a carrier does past its attempt's deadline (ADR-0047 K2b-7e-6b-2d):
/// its looks — each due at an instant, each finding the answer or not. An
/// answer past the deadline is taken up to the closing look, and its bracket
/// (decision 17) runs from the last instant it was known absent: the later of
/// the hand-off and the last earlier look that found nothing. The default
/// takes nothing past the deadline — the model every script stated before.
/// REST's: an earlier look at `D − J/2`, the closing one at `D + 1`, its
/// hand-off decorated (`crates/load-run`'s `rest.rs`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Conduct {
    /// Its last look before the closing one, in microseconds from the
    /// deadline — before it if negative; none, no look but the hand-off. A
    /// look before the answer finds it absent there.
    pub looked: Option<i64>,
    /// Its closing look, in microseconds past the deadline: an answer by
    /// then is taken, found past its deadline; 0 takes none.
    pub closing: u64,
    /// Whether its hand-off is decorated (decision 21): a bracket then
    /// carries the hand-off's instant.
    pub decorated: bool,
}

impl Attempt {
    /// Sent at once and answered after `latency`, as expected, capturing
    /// nothing.
    pub fn expected(latency: u64) -> Attempt {
        Attempt {
            sent_after: 0,
            answer_after: Some(latency),
            judgement: Judgement::Expected(vec![]),
            after: None,
            code: None,
            conduct: Conduct::default(),
        }
    }
}

/// What a run did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Run {
    /// Every step's entry, by line.
    pub entries: Vec<Entry>,
    /// Every dispatch: when, which line, which attempt, with what captured.
    pub dispatches: Vec<(u64, Line, u32, Vec<Captured>)>,
    /// The most steps the machine held at once.
    pub held: usize,
    /// Every input the machine took, with its stamp, in the order it took
    /// them; wakes left out (a trace of the run: verify/tla/TraceScheduler.tla).
    pub inputs: Vec<(u64, Input)>,
    /// The steps the machine held when the run ended, and those its window
    /// kept: every other cell freed, they are equal.
    pub left: usize,
    /// See `left`.
    pub kept: usize,
    /// How many steps ended each way, kept or not: expected, unexpected,
    /// unknown, skipped.
    pub ends: [u64; 4],
    /// Attempts dispatched past each step's first.
    pub resent: u64,
    /// The most steps read and not ended at once.
    pub pending: usize,
    /// The barrier keys the machine kept by the end.
    pub barriers: usize,
    /// The journal's lines between its header and its trailer, as
    /// [`journal::events`] writes them: only with the run's inputs kept.
    pub journal: Vec<journal::Line>,
}

/// Runs `records` (lines 2, 3, …) against the script, reading `read_ahead`
/// microseconds ahead of the clock.
pub fn run(
    header: Header,
    records: &[Record],
    read_ahead: u64,
    script: &dyn Fn(Line, u32, &Record) -> Attempt,
) -> Result<Run, LogError> {
    run_reading(header, records, read_ahead, &|_| 0, script)
}

/// The most inputs a run takes: past it a machine that loops is stopped.
pub const INPUTS: u64 = 1 << 22;

/// [`run`] over lines as an iterator yields them, keeping no entry, dispatch
/// or input: only the counts. What it holds is the machine's own and the
/// lines in flight — what a heap executor measures.
pub fn run_streaming(
    header: Header,
    records: &mut dyn Iterator<Item = Record>,
    read_ahead: u64,
    script: &dyn Fn(Line, u32, &Record) -> Attempt,
) -> Result<Run, LogError> {
    drive(
        header,
        &mut records.map(Arc::new),
        read_ahead,
        Delays {
            lag: &|_| 0,
            wake_lag: &|_| 0,
            judging: &|_, _| 0,
        },
        &mut Scripted { script },
        false,
    )
}

/// [`run`] with a reader that lags: a line is read `lag(line)` microseconds
/// after it may be, and never before the line above it.
pub fn run_reading(
    header: Header,
    records: &[Record],
    read_ahead: u64,
    lag: &dyn Fn(Line) -> u64,
    script: &dyn Fn(Line, u32, &Record) -> Attempt,
) -> Result<Run, LogError> {
    drive(
        header,
        &mut records.iter().cloned().map(Arc::new),
        read_ahead,
        Delays {
            lag,
            wake_lag: &|_| 0,
            judging: &|_, _| 0,
        },
        &mut Scripted { script },
        true,
    )
}

/// [`run_reading`] with the machine's wakes taken late: a wake for `w` is
/// taken at `w + wake_lag(w)`, as a real timer's slack takes it (ADR-0047
/// decision 7's A3 broken on purpose, decision 16).
pub fn run_waking_late(
    header: Header,
    records: &[Record],
    read_ahead: u64,
    lag: &dyn Fn(Line) -> u64,
    wake_lag: &dyn Fn(u64) -> u64,
    script: &dyn Fn(Line, u32, &Record) -> Attempt,
) -> Result<Run, LogError> {
    drive(
        header,
        &mut records.iter().cloned().map(Arc::new),
        read_ahead,
        Delays {
            lag,
            wake_lag,
            judging: &|_, _| 0,
        },
        &mut Scripted { script },
        true,
    )
}

/// [`run_reading`] with each answer judged `judging(line, attempt)` µs after
/// it arrives, a floor held meanwhile as the shell's is (ADR-0047 decision
/// 23's step 3a): nothing stamped at or past the floor is taken until the
/// judgement — the machine's own wakes and lines neither —, and then they are
/// taken late, at the instant the floor ends. At no judging, [`run_reading`]
/// exactly.
pub fn run_judging(
    header: Header,
    records: &[Record],
    read_ahead: u64,
    lag: &dyn Fn(Line) -> u64,
    judging: &dyn Fn(Line, u32) -> u64,
    script: &dyn Fn(Line, u32, &Record) -> Attempt,
) -> Result<Run, LogError> {
    drive(
        header,
        &mut records.iter().cloned().map(Arc::new),
        read_ahead,
        Delays {
            lag,
            wake_lag: &|_| 0,
            judging,
        },
        &mut Scripted { script },
        true,
    )
}

/// The harness's own delays in a run: a line read late, a wake taken late,
/// an answer judged after it arrives.
struct Delays<'a> {
    lag: &'a dyn Fn(Line) -> u64,
    wake_lag: &'a dyn Fn(u64) -> u64,
    judging: &'a dyn Fn(Line, u32) -> u64,
}

/// What carries out the machine's dispatches: a script, or a model stand.
trait Handler {
    /// Attempt `attempt` of `record` dispatched at `at`, its captured holes
    /// filled from `captured`, to end by `deadline`: what becomes of it, on the
    /// timeline.
    #[allow(clippy::too_many_arguments)]
    fn dispatch(
        &mut self,
        at: u64,
        line: Line,
        attempt: u32,
        record: &Record,
        captured: &[Captured],
        deadline: u64,
        timeline: &mut Timeline,
    );
    /// The handler's own next instant, if it has one.
    fn next(&self) -> Option<u64> {
        None
    }
    /// What it does up to `t`, on the timeline.
    fn advance(&mut self, t: u64, timeline: &mut Timeline) {
        let _ = (t, timeline);
    }
}

/// What an attempt's handler sees, at an instant to come.
#[derive(Debug)]
enum Event {
    Sent {
        line: Line,
        attempt: u32,
    },
    Answer {
        line: Line,
        attempt: u32,
        judgement: Judgement,
        after: Option<u64>,
        /// Its problem's code: boxed, rare, an event's size the others'.
        code: Option<Box<Code>>,
        /// Its attempt's deadline, the instant it was handed off, the last
        /// instant it was known absent and whether the hand-off was
        /// decorated: what an answer found past its deadline carries
        /// (decision 17), as the shell's does.
        deadline: u64,
        handed: u64,
        absent: u64,
        decorated: bool,
    },
    /// A never-sent attempt's closing report (ADR-0047 decision 19).
    Left {
        line: Line,
        attempt: u32,
        unsent: Unsent,
    },
    /// An answer's judgement, its floor held since it arrived (decision 23's
    /// step 3a): boxed, an event's size the others' (below).
    Judged(Box<(crate::frontier::Hold, Judgement, Seen)>),
}

// An event a timeline holds a step in flight: its size is in `sim`'s heap
// an attempt, which `load-run`'s costs subtract from the shell's (its
// `tests/costs.rs`) — a judgement held, rare, boxed rather than grown into.
const _: () = assert!(size_of::<Event>() <= 104);

/// The closing report `sim` draws for a never-sent attempt dispatched at
/// `dispatched` — and the shell's scripted carrier, so that both write the
/// same bytes: every side of the fold's rule over the lines, by their numbers
/// (ADR-0047 decision 19). No lag: `sim`'s time is virtual.
pub fn drawn_unsent(line: Line, attempt: u32, dispatched: u64) -> Unsent {
    let a = u64::from(attempt);
    let refused = u32::try_from(line.wrapping_add(a.wrapping_mul(2)) % 3).unwrap_or(0);
    let handed = (line.wrapping_add(a) % 4 != 0).then_some(dispatched);
    Unsent {
        decorated: handed,
        handed,
        connected: None,
        lag: 0,
        refused,
        refused_by: (refused > 0).then_some(match line % 4 {
            0 => Refusal::Refused,
            1 => Refusal::Reset,
            2 => Refusal::Aborted,
            _ => Refusal::Closed,
        }),
        code: Code::of("sim.unsent"),
    }
}

/// A never-sent attempt's report, a microsecond past its deadline: after
/// its censor, as the shell's.
fn left(timeline: &mut Timeline, line: Line, attempt: u32, dispatched: u64, deadline: u64) {
    timeline.add(
        deadline.saturating_add(1),
        Event::Left {
            line,
            attempt,
            unsent: drawn_unsent(line, attempt, dispatched),
        },
    );
}

/// The handlers' events to come, given to the frontier as their instants come
/// (ADR-0047 decision 16): what the shell's tasks stamp as they see them.
#[derive(Debug, Default)]
pub(crate) struct Timeline {
    events: BTreeMap<(u64, u64), Event>,
    seq: u64,
    /// The virtual clock's instant: an event scripted before it happens at
    /// it, as a shell's task sleeping until an instant passed wakes at once
    /// and stamps its now — a dispatch taken late by a floor (decision 23's
    /// step 3a).
    now: u64,
}

impl Timeline {
    fn add(&mut self, at: u64, e: Event) {
        self.seq = self.seq.saturating_add(1);
        self.events.insert((at.max(self.now), self.seq), e);
    }

    fn first(&self) -> Option<u64> {
        self.events.first_key_value().map(|(k, _)| k.0)
    }

    /// Whether an answer arriving at `t` is judged after it: a floor opening
    /// at `t`, which holds the machine's own wakes and lines there.
    fn opens(&self, t: u64, judging: &dyn Fn(Line, u32) -> u64) -> bool {
        self.events
            .range((t, 0)..=(t, u64::MAX))
            .any(|(_, e)| matches!(e, Event::Answer { line, attempt, .. } if judging(*line, *attempt) > 0))
    }

    /// Everything seen up to `t`, given to the frontier in its order; an
    /// answer judged after it arrives held there, its judgement on the
    /// timeline.
    fn apply(
        &mut self,
        t: u64,
        frontier: &mut Frontier,
        judging: &dyn Fn(Line, u32) -> u64,
    ) -> Result<(), LogError> {
        let below = |b: crate::frontier::Below| LogError::Malformed {
            line: 0,
            reason: b.to_string(),
        };
        while let Some(entry) = self.events.first_entry() {
            let at = entry.key().0;
            if at > t {
                break;
            }
            match entry.remove() {
                Event::Sent { line, attempt } => {
                    frontier.sent(at, line, attempt).map_err(below)?;
                }
                Event::Left {
                    line,
                    attempt,
                    unsent,
                } => frontier
                    .left(at, line, attempt, Box::new(unsent))
                    .map_err(|e| LogError::Malformed {
                        line: 0,
                        reason: e.to_string(),
                    })?,
                Event::Answer {
                    line,
                    attempt,
                    judgement,
                    after,
                    code,
                    deadline,
                    handed,
                    absent,
                    decorated,
                } => {
                    let hold = frontier.arrived(at, line, attempt).map_err(below)?;
                    // Found past its deadline — taken by its carrier's
                    // closing look, or a hand-off a floor made late (decision
                    // 23's step 3a) —, where it was not, as the shell's
                    // carrier reports it (K2b-7e-6b-2d).
                    let found = hold.late().then_some(crate::machine::Found {
                        absent,
                        deadline,
                        handed: decorated.then_some(handed),
                    });
                    let seen = Seen {
                        after,
                        code: code.map(|c| *c),
                        found: found.map(Box::new),
                        ..Seen::default()
                    };
                    match judging(line, attempt) {
                        0 => frontier.ended(hold, judgement, seen).map_err(below)?,
                        d => self.add(
                            at.saturating_add(d),
                            Event::Judged(Box::new((hold, judgement, seen))),
                        ),
                    }
                }
                Event::Judged(judged) => {
                    let (hold, judgement, seen) = *judged;
                    frontier.ended(hold, judgement, seen).map_err(below)?;
                }
            }
        }
        Ok(())
    }
}

/// What an answer says: its judgement, the `Retry-After` it asks for, its
/// problem's code; and what its carrier does past the deadline.
struct Said {
    judgement: Judgement,
    after: Option<u64>,
    code: Option<Code>,
    conduct: Conduct,
}

/// The answer of an attempt handed off at `handed` and answered at
/// `answered`, saying `said`: on the timeline if it comes by the deadline,
/// or past it by the carrier's closing look — the frontier then censors the
/// attempt at its deadline and holds the answer late, its bracket from the
/// last instant the carrier knew it absent (K2b-7e-6b-2d).
fn answer(
    timeline: &mut Timeline,
    line: Line,
    attempt: u32,
    answered: Option<u64>,
    deadline: u64,
    handed: u64,
    said: Said,
) {
    let Said {
        judgement,
        after,
        code,
        conduct,
    } = said;
    if let Some(t) = answered
        && t <= deadline.saturating_add(conduct.closing)
    {
        // The earlier look found it absent only if it came before it.
        let absent = conduct
            .looked
            .and_then(|o| deadline.checked_add_signed(o))
            .filter(|&l| l < t)
            .map_or(handed, |l| l.max(handed));
        timeline.add(
            t,
            Event::Answer {
                line,
                attempt,
                judgement,
                after,
                code: code.map(Box::new),
                deadline,
                handed,
                absent,
                decorated: conduct.decorated,
            },
        );
    }
}

struct Scripted<'a> {
    script: &'a dyn Fn(Line, u32, &Record) -> Attempt,
}

impl Handler for Scripted<'_> {
    fn dispatch(
        &mut self,
        at: u64,
        line: Line,
        attempt: u32,
        record: &Record,
        _: &[Captured],
        deadline: u64,
        timeline: &mut Timeline,
    ) {
        let a = (self.script)(line, attempt, record);
        let sent = at.saturating_add(a.sent_after);
        if sent < deadline {
            timeline.add(sent, Event::Sent { line, attempt });
        } else {
            left(timeline, line, attempt, at, deadline);
        }
        // An attempt whose bytes never left is answered by nobody.
        let answered = (sent < deadline)
            .then_some(a.answer_after)
            .flatten()
            .map(|d| sent.saturating_add(d));
        let handed = timeline.now;
        answer(
            timeline,
            line,
            attempt,
            answered,
            deadline,
            handed,
            Said {
                judgement: a.judgement,
                after: a.after,
                code: a.code,
                conduct: a.conduct,
            },
        );
    }
}

/// The machine against `handler`, the lines as `records` yields them; with
/// `keep`, its entries, dispatches and inputs kept in the run.
fn drive(
    header: Header,
    records: &mut dyn Iterator<Item = Arc<Record>>,
    read_ahead: u64,
    delays: Delays<'_>,
    handler: &mut dyn Handler,
    keep: bool,
) -> Result<Run, LogError> {
    let Delays {
        lag,
        wake_lag,
        judging,
    } = delays;
    let mut machine = Machine::unbounded(Arc::new(header), read_ahead);
    let mut queue = Ordered::new();
    let mut timeline = Timeline::default();
    let mut frontier = Frontier::new();
    // What the handlers saw up to `t`, through the frontier, into the queue:
    // the instant settled, as nothing in `sim` is stamped later at it.
    let settle = |t: u64,
                  timeline: &mut Timeline,
                  frontier: &mut Frontier,
                  queue: &mut Ordered|
     -> Result<(), LogError> {
        timeline.apply(t, frontier, judging)?;
        for (at, input) in frontier.drain(t, true) {
            queue.push(at, input);
        }
        Ok(())
    };
    let mut wakes: BTreeSet<u64> = BTreeSet::new();
    // The lines read and not ended, for their dispatches.
    let mut live: BTreeMap<Line, Arc<Record>> = BTreeMap::new();
    // The next line to read and when: once it may be, plus its lag, and not
    // before the line above it.
    let upcoming = |line: Line, last: u64, records: &mut dyn Iterator<Item = Arc<Record>>| {
        records.next().map(|r| {
            let may = r.at.saturating_sub(read_ahead).saturating_add(lag(line));
            (may.max(last), r)
        })
    };
    let mut line: Line = 2;
    let mut pending = upcoming(line, 0, records);
    let mut taken = 0u64;
    let mut run = Run {
        entries: Vec::new(),
        dispatches: Vec::new(),
        held: 0,
        inputs: Vec::new(),
        left: 0,
        kept: 0,
        ends: [0; 4],
        resent: 0,
        pending: 0,
        barriers: 0,
        journal: Vec::new(),
    };
    queue.push(0, Input::Wake);
    // Every turn takes an input, applies an event or moves time on; a run
    // turning more often than that loops (a frontier that never censors a
    // deadline it names, say), and is stopped rather than left to hang.
    let mut turns = 0u64;
    // The virtual clock: what is taken late is taken at the instant it is,
    // never before one already reached.
    let mut clock = 0u64;
    loop {
        turns = turns.saturating_add(1);
        if turns > INPUTS.saturating_mul(4) {
            return Err(LogError::Malformed {
                line: 0,
                reason: format!("the run turned {turns} times: it loops"),
            });
        }
        // The next instant: an input, a wake, the handler's own, or the next
        // line's reading. An answer being judged holds a floor: the machine's
        // own wakes and lines wait for its end, and no deadline at or past it
        // is censored meanwhile (decision 23's step 3a, the shell's floor).
        let floor = frontier.floor();
        let held = floor.is_some();
        let reading = pending
            .as_ref()
            .map(|(t, _)| (*t).max(machine.now()))
            .filter(|_| !held);
        let Some(t) = [
            queue.first(),
            wakes.first().copied().filter(|_| !held),
            handler.next(),
            timeline.first(),
            frontier
                .next_deadline()
                .filter(|d| floor.is_none_or(|f| *d < f)),
            reading,
        ]
        .into_iter()
        .flatten()
        .min() else {
            break;
        };
        let t = t.max(clock);
        clock = t;
        timeline.now = clock;
        handler.advance(t, &mut timeline);
        // A floor opening at `t` holds the machine's own there too.
        let mut held = held || timeline.opens(t, judging);
        // The machine's own after a floor that ended at `t`: a wake only if
        // the machine still wants one — those it asked for under the floor
        // and took since are gone, as the shell's turn asks the machine.
        let mut after_floor = false;
        loop {
            while let Some((when, r)) = if held { None } else { pending.take() } {
                if when.max(machine.now()) > t {
                    pending = Some((when, r));
                    break;
                }
                live.insert(line, r.clone());
                queue.push(t, Input::Line { line, record: r });
                line = line.saturating_add(1);
                pending = upcoming(line, when, records);
            }
            if after_floor {
                while wakes.first().is_some_and(|w| *w <= t) {
                    wakes.pop_first();
                }
                if machine.next_wake().is_some_and(|w| w <= t) {
                    queue.push(t, Input::Wake);
                }
            }
            while !held && !after_floor && wakes.first().is_some_and(|w| *w <= t) {
                wakes.pop_first();
                queue.push(t, Input::Wake);
            }
            settle(t, &mut timeline, &mut frontier, &mut queue)?;
            // A floor ended at `t`: the machine's own it held taken at `t`,
            // before what the tasks it spawns stamp there — the shell's turn
            // after a floor's end takes them, those stamps the next turn's.
            if held && frontier.floor().is_none() && !timeline.opens(t, judging) {
                held = false;
                after_floor = true;
                continue;
            }
            break;
        }
        while let Some((at, input)) = queue.pop(t) {
            let taken_input = keep.then(|| input.clone());
            if let Some(input) = &taken_input
                && *input != Input::Wake
            {
                run.inputs.push((at, input.clone()));
            }
            taken = taken.saturating_add(1);
            if taken > INPUTS {
                return Err(LogError::Malformed {
                    line: 0,
                    reason: format!("the machine took more than {INPUTS} inputs: it loops"),
                });
            }
            let outputs = machine.step(at, input)?;
            if let Some(input) = &taken_input {
                run.journal.extend(journal::events(at, input, &outputs));
            }
            for output in outputs {
                match output {
                    Output::Want(_)
                    | Output::Bound { .. }
                    | Output::Released { .. }
                    | Output::Ignored { .. } => {}
                    Output::WakeAt(w) => {
                        // Taken late by `wake_lag`, as a real timer may.
                        wakes.insert(w.max(at).saturating_add(wake_lag(w)));
                    }
                    Output::Dispatch {
                        line,
                        attempt,
                        deadline,
                        captured,
                        ..
                    } => {
                        if let Some((at, censor)) = frontier.open(at, line, attempt, deadline) {
                            queue.push(at, censor);
                        }
                        // Its task's first instant, the shell's hand-off: the
                        // clock's, a dispatch taken late by a floor handed
                        // late (decision 23's step 3a).
                        frontier.handed(at.max(clock), line, attempt);
                        if let Some(record) = live.get(&line) {
                            handler.dispatch(
                                at,
                                line,
                                attempt,
                                record,
                                &captured,
                                deadline,
                                &mut timeline,
                            );
                        }
                        if attempt > 1 {
                            run.resent = run.resent.saturating_add(1);
                        }
                        if keep {
                            run.dispatches.push((at, line, attempt, captured));
                        }
                    }
                    Output::Ended(e) => {
                        live.remove(&e.line);
                        let kind = match e.end {
                            End::Expected => 0,
                            End::Unexpected => 1,
                            End::Unknown => 2,
                            End::Skipped(_) => 3,
                        };
                        if let Some(n) = run.ends.get_mut(kind) {
                            *n = n.saturating_add(1);
                        }
                        if keep {
                            run.entries.push(*e);
                        }
                    }
                }
            }
            run.held = run.held.max(machine.held());
            run.pending = run.pending.max(live.len());
            settle(t, &mut timeline, &mut frontier, &mut queue)?;
        }
    }
    run.entries.sort_by_key(|e| e.line);
    run.left = machine.held();
    run.kept = machine.kept();
    run.barriers = machine.barriers();
    Ok(run)
}

/// A model stand from the host's contracts (ADR-0047 Rule of Three, 3): a
/// resource's ETag a version that each write of it raises, a request whose
/// `If-Match` names another version refused; a barrier's holder answered as
/// expected only if every member read before it was processed first;
/// requests processed in the order they arrive, which their delays choose. It
/// knows nothing of the decision's sentences: a clean log must end with every
/// step expected under every delay that fails nothing.
pub fn run_stand(
    header: Header,
    records: &[Record],
    read_ahead: u64,
    delays: &dyn Fn(Line, u32) -> (u64, u64, u64),
) -> Result<Run, LogError> {
    run_stand_failing(header, records, read_ahead, delays, None)
}

/// A failure the stand injects at a step's first attempt (ADR-0047 K1e-3d):
/// what a network or a server does, not what the decision says of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    /// The request is lost on its way: never processed, never answered.
    LostRequest,
    /// The request is processed, its answer lost.
    LostAnswer,
    /// The request is refused unprocessed, with an answer the contract
    /// defines and `expect` does not list.
    Refused,
}

/// [`run_stand`] with `failure` injected at a line's first attempt.
pub fn run_stand_failing(
    header: Header,
    records: &[Record],
    read_ahead: u64,
    delays: &dyn Fn(Line, u32) -> (u64, u64, u64),
    failure: Option<(Line, Failure)>,
) -> Result<Run, LogError> {
    let mut stand = Stand {
        header: header.clone(),
        delays,
        records: records.to_vec(),
        arriving: BTreeMap::new(),
        versions: BTreeMap::new(),
        processed: BTreeSet::new(),
        failure,
    };
    drive(
        header,
        &mut records.iter().cloned().map(Arc::new),
        read_ahead,
        Delays {
            lag: &|_| 0,
            wake_lag: &|_| 0,
            judging: &|_, _| 0,
        },
        &mut stand,
        true,
    )
}

/// A request on its way: what it carries, the delay of its answer, its
/// deadline, the failure it meets.
type Arriving = (Vec<Captured>, u64, u64, Option<Failure>);

struct Stand<'a> {
    header: Header,
    delays: &'a dyn Fn(Line, u32) -> (u64, u64, u64),
    records: Vec<Record>,
    /// Requests on their way: when they arrive, which, with what, and the
    /// delay of their answer and their deadline.
    arriving: BTreeMap<(u64, Line, u32), Arriving>,
    versions: BTreeMap<(Subject, String), u64>,
    /// The requests the stand has handled, refused or not: what a barrier's
    /// holder must follow (a refusal is the server's answer, not a request
    /// that never arrived).
    processed: BTreeSet<Line>,
    failure: Option<(Line, Failure)>,
}

impl Stand<'_> {
    fn record(&self, line: Line) -> Option<&Record> {
        self.records
            .get(usize::try_from(line.saturating_sub(2)).unwrap_or(usize::MAX))
    }

    /// What the stand makes of a request: its state changed, its answer.
    fn process(&mut self, line: Line, captured: &[Captured]) -> Judgement {
        let Some(r) = self.record(line).cloned() else {
            return Judgement::Unknown;
        };
        self.processed.insert(line);
        let rest = match &r.action {
            Action::Rest(rest) => Some(rest.clone()),
            Action::Observe(o) => match &o.probe {
                Probe::Rest(rest) => Some(rest.clone()),
                Probe::Bus { .. } => None,
            },
            _ => None,
        };
        if let Some(rest) = rest {
            // An If-Match names the version it was captured at.
            for f in &rest.headers {
                if let Value::Hole(Hole::Captured { subject, slot, .. }) = &f.value
                    && f.name.eq_ignore_ascii_case("If-Match")
                {
                    let now = self
                        .versions
                        .get(&(subject.clone(), slot.clone()))
                        .copied()
                        .unwrap_or(0);
                    let sent = captured
                        .iter()
                        .find(|c| &c.subject == subject && &c.slot == slot)
                        .map(|c| c.value.clone());
                    if sent != Some(now.to_string().into_bytes()) {
                        return Judgement::Unexpected;
                    }
                }
            }
            if matches!(r.action, Action::Rest(_))
                && let Some(op) = self.header.operations.iter().find(|o| o.name == rest.op)
            {
                for slot in &op.writes {
                    let v = self
                        .versions
                        .entry((r.step.subject.clone(), slot.clone()))
                        .or_insert(0);
                    *v = v.saturating_add(1);
                }
            }
        }
        // A barrier's holder counts the members processed before it.
        for d in &r.after {
            if let Dep::Each {
                kind,
                scope,
                label,
                n,
                ..
            } = d
            {
                let member = |e: &Record| {
                    &e.step.subject.kind == kind
                        && &e.step.subject.scope == scope
                        && &e.step.label == label
                        && e.step.n == *n
                };
                let index = usize::try_from(line.saturating_sub(2)).unwrap_or(0);
                let before: Vec<Line> = self
                    .records
                    .iter()
                    .take(index)
                    .enumerate()
                    .filter(|(_, e)| member(e))
                    .map(|(i, _)| (i as u64).saturating_add(2))
                    .collect();
                if before.iter().any(|m| !self.processed.contains(m)) {
                    return Judgement::Unexpected;
                }
            }
        }
        let captures = r
            .capture
            .iter()
            .map(|c| Captured {
                subject: c.subject.clone(),
                slot: c.slot.clone(),
                value: self
                    .versions
                    .get(&(c.subject.clone(), c.slot.clone()))
                    .copied()
                    .unwrap_or(0)
                    .to_string()
                    .into_bytes(),
            })
            .collect();
        Judgement::Expected(captures)
    }
}

impl Handler for Stand<'_> {
    fn dispatch(
        &mut self,
        at: u64,
        line: Line,
        attempt: u32,
        _: &Record,
        captured: &[Captured],
        deadline: u64,
        timeline: &mut Timeline,
    ) {
        let (sent_after, there, back) = (self.delays)(line, attempt);
        let sent = at.saturating_add(sent_after);
        if sent >= deadline {
            left(timeline, line, attempt, at, deadline);
            return;
        }
        timeline.add(sent, Event::Sent { line, attempt });
        let failure = self
            .failure
            .filter(|(l, _)| *l == line && attempt == 1)
            .map(|(_, f)| f);
        if failure == Some(Failure::LostRequest) {
            let handed = timeline.now;
            answer(
                timeline,
                line,
                attempt,
                None,
                deadline,
                handed,
                Said {
                    judgement: Judgement::Unknown,
                    after: None,
                    code: None,
                    conduct: Conduct::default(),
                },
            );
            return;
        }
        self.arriving.insert(
            (sent.saturating_add(there), line, attempt),
            (captured.to_vec(), back, deadline, failure),
        );
    }

    fn next(&self) -> Option<u64> {
        self.arriving.first_key_value().map(|(k, _)| k.0)
    }

    fn advance(&mut self, t: u64, timeline: &mut Timeline) {
        while let Some((&(arrived, line, attempt), _)) = self.arriving.first_key_value() {
            if arrived > t {
                break;
            }
            let Some((_, (captured, back, deadline, failure))) = self.arriving.pop_first() else {
                break;
            };
            let (judgement, answered) = match failure {
                Some(Failure::Refused) => {
                    self.processed.insert(line);
                    (Judgement::Unexpected, true)
                }
                Some(Failure::LostAnswer) => (self.process(line, &captured), false),
                Some(Failure::LostRequest) | None => (self.process(line, &captured), true),
            };
            // The stand takes nothing past the deadline: its hand-off is
            // read here, at the request's arrival — a bracket's start only
            // the day the stand takes an answer past it (ADR-0047 § Owed).
            let handed = timeline.now;
            answer(
                timeline,
                line,
                attempt,
                answered.then(|| arrived.saturating_add(back)),
                deadline,
                handed,
                Said {
                    judgement: if answered {
                        judgement
                    } else {
                        Judgement::Unknown
                    },
                    after: None,
                    code: None,
                    conduct: Conduct::default(),
                },
            );
        }
    }
}
