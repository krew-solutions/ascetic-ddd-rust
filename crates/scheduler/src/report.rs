//! A run's report (ADR-0047 decision 24): what a load engine gives — each
//! operation's counts, outcomes and latencies by percentile — folded from the
//! run's journal in one pass, with the run's validity: the harness's own lag
//! within J. It judges no step.
//!
//! - **An operation** is a step's key, kind and label, and its action: the
//!   journal's name for it. A REST operation's name never enters the journal,
//!   so a row is a step's name, not an endpoint's.
//! - **A step's latency** runs from its planned start (`intended`: its plan's
//!   instant, or its dependencies' end and its think time) to its end, for
//!   every end but a skip. A timeout is in it, dated at its deadline, so a
//!   percentile at the timeout is a lower bound. **An observation's** runs from
//!   its cause's planned start: the time to its fact. Beside it, the latency of
//!   the expected ends alone.
//! - **An attempt's service time** runs from its bytes leaving to its answer's
//!   arrival, for answered attempts.
//! - **The harness's lag**: a step read past its planned start; a wake taken
//!   past its due; a hand-off; the source thread's lag; their total for each
//!   attempt from its start; an answer judged past its arrival. The run is
//!   valid iff its journal is whole, holds no fault, and the total's and the
//!   judging's p99 are within the profile's J.
//!
//! Memory: the steps read and not ended; each ended step's planned start for
//! the log's window W behind the reading, which an observation read later may
//! name as its cause; a few histograms an operation.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use ascetic_ddd_command_log::frame::{self, FrameError};
use ascetic_ddd_command_log::record::Name;
use ascetic_ddd_command_log::wire::u64s;
use serde::Serialize;

use crate::histogram::{Histogram, Quantiles};
use crate::journal::{
    Action, Answer, Dispatch, End, Ended, Header, JournalError, Line, Read, Released, Sent,
};
use crate::machine::Line as Number;

/// Answers by their status's class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Statuses {
    /// 200–299.
    #[serde(with = "u64s")]
    pub s2xx: u64,
    /// 300–399.
    #[serde(with = "u64s")]
    pub s3xx: u64,
    /// 400–499.
    #[serde(with = "u64s")]
    pub s4xx: u64,
    /// 500–599.
    #[serde(with = "u64s")]
    pub s5xx: u64,
    /// Any other status.
    #[serde(with = "u64s")]
    pub other: u64,
    /// No status: a censor, a broken connection, a carrier that is not HTTP.
    #[serde(with = "u64s")]
    pub none: u64,
}

/// An operation's figures, or the run's.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Row {
    /// Steps read.
    #[serde(with = "u64s")]
    pub read: u64,
    /// Steps ended as expected.
    #[serde(with = "u64s")]
    pub expected: u64,
    /// Steps ended otherwise than expected.
    #[serde(with = "u64s")]
    pub unexpected: u64,
    /// Steps ended unknown: no answer by the deadline, or none that could tell.
    #[serde(with = "u64s")]
    pub unknown: u64,
    /// Steps skipped: what they awaited failed.
    #[serde(with = "u64s")]
    pub skipped: u64,
    /// Observations whose cause's planned start had left the window: ended,
    /// not in the latency.
    #[serde(with = "u64s")]
    pub orphaned: u64,
    /// Attempts dispatched.
    #[serde(with = "u64s")]
    pub attempts: u64,
    /// Answers taken, by status.
    pub statuses: Statuses,
    /// A step's latency, µs, every end but a skip.
    pub latency: Quantiles,
    /// A step's latency, µs, the expected ends alone.
    pub latency_ok: Quantiles,
    /// An attempt's service time, µs, answered attempts.
    pub service: Quantiles,
}

/// One operation's row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Operation {
    /// Its steps' kind.
    pub kind: Name,
    /// Its steps' label.
    pub label: Name,
    /// Its steps' action.
    pub action: Action,
    /// Its figures.
    pub row: Row,
}

/// The harness's own lag, µs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Lag {
    /// A step released past its planned start: read late.
    pub read: Quantiles,
    /// A wake taken past its due: a dispatch's, or an end's.
    pub dispatch: Quantiles,
    /// An attempt handed to its carrier past its dispatch.
    pub handoff: Quantiles,
    /// The source thread's lag before an attempt's bytes left.
    pub source: Quantiles,
    /// An attempt's whole: hand-off and thread lag from its start — a first
    /// attempt's planned start, a later one's due.
    pub total: Quantiles,
    /// An answer judged past its arrival.
    pub judging: Quantiles,
}

/// Whether the run measured the system: its journal whole, no fault, and the
/// harness's total and judging lag within J at their p99.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Validity {
    /// J, the profile's jitter.
    #[serde(with = "u64s")]
    pub bound: u64,
    /// Whether the journal was read to its verified trailer.
    pub complete: bool,
    /// Faults the journal holds.
    #[serde(with = "u64s")]
    pub faults: u64,
    /// The lag rows whose p99 passed J.
    pub over: Vec<Name>,
    /// Whether the run is valid.
    pub valid: bool,
}

/// A run's report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Report {
    /// The log the run ran: its commitment's digest.
    pub log: String,
    /// J, µs.
    #[serde(with = "u64s")]
    pub jitter: u64,
    /// The earliest planned start of a step that was not skipped, µs.
    #[serde(with = "u64s")]
    pub from: u64,
    /// The latest end of a step that was not skipped, µs.
    #[serde(with = "u64s")]
    pub to: u64,
    /// The operations, by kind, label and action.
    pub operations: Vec<Operation>,
    /// The run's figures.
    pub all: Row,
    /// The harness's lag.
    pub lag: Lag,
    /// The run's validity.
    pub validity: Validity,
}

impl Report {
    /// The report as one canonical JSON line.
    pub fn line(&self) -> Result<Vec<u8>, FrameError> {
        frame::canonical(self)
    }
}

/// An operation's running figures.
#[derive(Default)]
struct Tally {
    read: u64,
    expected: u64,
    unexpected: u64,
    unknown: u64,
    skipped: u64,
    orphaned: u64,
    attempts: u64,
    statuses: Statuses,
    latency: Histogram,
    latency_ok: Histogram,
    service: Histogram,
}

impl Tally {
    fn row(&self) -> Row {
        Row {
            read: self.read,
            expected: self.expected,
            unexpected: self.unexpected,
            unknown: self.unknown,
            skipped: self.skipped,
            orphaned: self.orphaned,
            attempts: self.attempts,
            statuses: self.statuses,
            latency: self.latency.summary(),
            latency_ok: self.latency_ok.summary(),
            service: self.service.summary(),
        }
    }
}

/// The harness's lag, running.
#[derive(Default)]
struct Lags {
    read: Histogram,
    dispatch: Histogram,
    handoff: Histogram,
    source: Histogram,
    total: Histogram,
    judging: Histogram,
}

/// An operation's key: kind, label, and its action's rank.
type Group = (Name, Name, u8);

fn rank(a: Action) -> u8 {
    match a {
        Action::Rest => 0,
        Action::Bus => 1,
        Action::Observe => 2,
        Action::Poll => 3,
        Action::Host => 4,
    }
}

fn name(a: Action) -> &'static str {
    match a {
        Action::Rest => "rest",
        Action::Bus => "bus",
        Action::Observe => "observe",
        Action::Poll => "poll",
        Action::Host => "host",
    }
}

/// A step read and not ended.
struct Open {
    group: Group,
    /// Whether it observes; then whether it is its own cause.
    observes: bool,
    own_cause: bool,
    planned: u64,
    intended: Option<u64>,
    /// An observation's cause's planned start, once known.
    cause_start: Option<u64>,
    /// Observations read before this step's release, naming it as cause.
    waiting: Vec<Number>,
    attempt: u32,
    dispatched: u64,
    /// The current attempt's start: a first attempt's planned start, a later
    /// one's due.
    start: u64,
    sent: Option<u64>,
}

/// A journal folded into its report, line by line.
pub struct Fold {
    log: String,
    jitter: u64,
    window: u64,
    cursor: u64,
    groups: BTreeMap<Group, (Action, Tally)>,
    all: Tally,
    lag: Lags,
    open: BTreeMap<Number, Open>,
    /// Ended steps' planned starts, W behind the reading.
    ended: BTreeMap<Number, u64>,
    by_planned: BTreeSet<(u64, Number)>,
    /// Steps ended with their last attempt never sent, until its closing
    /// report: its dispatch and its start.
    unsent: BTreeMap<Number, (u64, u64)>,
    faults: u64,
    from: Option<u64>,
    to: u64,
}

impl Fold {
    /// A fold of a journal under `header`, its log's window `window`.
    pub fn new(header: &Header, window: u64) -> Fold {
        Fold {
            log: header.log.clone(),
            jitter: header.jitter,
            window,
            cursor: 0,
            groups: BTreeMap::new(),
            all: Tally::default(),
            lag: Lags::default(),
            open: BTreeMap::new(),
            ended: BTreeMap::new(),
            by_planned: BTreeSet::new(),
            unsent: BTreeMap::new(),
            faults: 0,
            from: None,
            to: 0,
        }
    }

    /// Takes the journal's next line.
    pub fn take(&mut self, line: &Line) {
        match line {
            Line::Read(r) => self.read(r),
            Line::Released(r) => self.released(r),
            Line::Dispatch(d) => self.dispatch(d),
            Line::Sent(s) => self.sent(s),
            Line::Answer(a) => self.answer(a),
            Line::End(e) => self.end(e),
            Line::Fault(_) => self.faults = self.faults.saturating_add(1),
            Line::Header(_) | Line::Sample(_) | Line::Trailer(_) => {}
        }
    }

    /// The report: `complete` when the journal was read to its trailer.
    pub fn finish(self, complete: bool) -> Report {
        let lag = Lag {
            read: self.lag.read.summary(),
            dispatch: self.lag.dispatch.summary(),
            handoff: self.lag.handoff.summary(),
            source: self.lag.source.summary(),
            total: self.lag.total.summary(),
            judging: self.lag.judging.summary(),
        };
        let bound = self.jitter;
        let over: Vec<Name> = [("total", lag.total), ("judging", lag.judging)]
            .into_iter()
            .filter(|(_, q)| q.p99.is_some_and(|p| p > bound))
            .map(|(n, _)| n.to_owned())
            .collect();
        let valid = complete && self.faults == 0 && over.is_empty();
        Report {
            log: self.log,
            jitter: self.jitter,
            from: self.from.unwrap_or(0),
            to: self.to,
            operations: self
                .groups
                .into_iter()
                .map(|((kind, label, _), (action, t))| Operation {
                    kind,
                    label,
                    action,
                    row: t.row(),
                })
                .collect(),
            all: self.all.row(),
            lag,
            validity: Validity {
                bound,
                complete,
                faults: self.faults,
                over,
                valid,
            },
        }
    }

    fn tally(&mut self, group: &Group) -> Option<&mut Tally> {
        self.groups.get_mut(group).map(|(_, t)| t)
    }

    fn read(&mut self, r: &Read) {
        self.cursor = self.cursor.max(r.planned);
        while let Some(&(planned, line)) = self.by_planned.first() {
            if self.cursor.saturating_sub(planned) <= self.window {
                break;
            }
            self.by_planned.pop_first();
            self.ended.remove(&line);
        }
        let group = (r.key.kind.clone(), r.key.label.clone(), rank(r.action));
        let t = &mut self
            .groups
            .entry(group.clone())
            .or_insert_with(|| (r.action, Tally::default()))
            .1;
        t.read = t.read.saturating_add(1);
        self.all.read = self.all.read.saturating_add(1);
        let observes = r.action.observes();
        let own_cause = r.cause.is_none_or(|c| c == r.line);
        let mut cause_start = None;
        if observes
            && !own_cause
            && let Some(c) = r.cause
        {
            if let Some(&intended) = self.ended.get(&c) {
                cause_start = Some(intended);
            } else if let Some(cause) = self.open.get_mut(&c) {
                match cause.intended {
                    Some(i) => cause_start = Some(i),
                    None => cause.waiting.push(r.line),
                }
            }
        }
        self.open.insert(
            r.line,
            Open {
                group,
                observes,
                own_cause,
                planned: r.planned,
                intended: None,
                cause_start,
                waiting: Vec::new(),
                attempt: 0,
                dispatched: 0,
                start: 0,
                sent: None,
            },
        );
    }

    fn released(&mut self, r: &Released) {
        self.lag.read.record(r.released.saturating_sub(r.intended));
        let waiting = match self.open.get_mut(&r.line) {
            Some(o) => {
                o.intended = Some(r.intended);
                if o.observes && o.own_cause {
                    o.cause_start = Some(r.intended);
                }
                std::mem::take(&mut o.waiting)
            }
            None => return,
        };
        for w in waiting {
            if let Some(o) = self.open.get_mut(&w) {
                o.cause_start = Some(r.intended);
            }
        }
    }

    fn dispatch(&mut self, d: &Dispatch) {
        self.lag.dispatch.record(d.at.saturating_sub(d.due));
        let Some(o) = self.open.get_mut(&d.line) else {
            return;
        };
        o.attempt = d.attempt;
        o.dispatched = d.at;
        o.start = if d.attempt <= 1 {
            o.intended.unwrap_or(d.due)
        } else {
            d.due
        };
        o.sent = None;
        let group = o.group.clone();
        if let Some(t) = self.tally(&group) {
            t.attempts = t.attempts.saturating_add(1);
        }
        self.all.attempts = self.all.attempts.saturating_add(1);
    }

    fn sent(&mut self, s: &Sent) {
        let Some(o) = self.open.get_mut(&s.line) else {
            return;
        };
        if s.attempt != o.attempt || o.sent.is_some() {
            return;
        }
        o.sent = Some(s.at);
        self.lag
            .handoff
            .record(s.handed.saturating_sub(o.dispatched));
        self.lag.source.record(s.lag);
        self.lag
            .total
            .record(s.handed.saturating_sub(o.start).saturating_add(s.lag));
    }

    fn answer(&mut self, a: &Answer) {
        // A never-sent attempt's closing report, after its step's end: its
        // path is the harness's lag.
        if let Some(u) = &a.unsent {
            if let Some((dispatched, start)) = self.unsent.remove(&a.line) {
                let handed = u.handed.unwrap_or(a.arrived);
                self.lag.handoff.record(handed.saturating_sub(dispatched));
                self.lag.source.record(u.lag);
                self.lag
                    .total
                    .record(handed.saturating_sub(start).saturating_add(u.lag));
            }
            return;
        }
        if a.ignored.is_some() {
            return;
        }
        let Some(o) = self.open.get(&a.line) else {
            return;
        };
        let group = o.group.clone();
        let service = (!a.censored && a.attempt == o.attempt)
            .then_some(o.sent)
            .flatten()
            .map(|sent| a.arrived.saturating_sub(sent));
        if !a.censored {
            self.lag.judging.record(a.at.saturating_sub(a.arrived));
        }
        let class = |s: &mut Statuses| {
            let n = match a.status.map(|s| s.checked_div(100).unwrap_or(0)) {
                None => &mut s.none,
                Some(2) => &mut s.s2xx,
                Some(3) => &mut s.s3xx,
                Some(4) => &mut s.s4xx,
                Some(5) => &mut s.s5xx,
                Some(_) => &mut s.other,
            };
            *n = n.saturating_add(1);
        };
        if let Some(t) = self.tally(&group) {
            class(&mut t.statuses);
            if let Some(v) = service {
                t.service.record(v);
            }
        }
        class(&mut self.all.statuses);
        if let Some(v) = service {
            self.all.service.record(v);
        }
    }

    fn end(&mut self, e: &Ended) {
        let Some(o) = self.open.remove(&e.line) else {
            return;
        };
        self.ended.insert(e.line, e.intended);
        self.by_planned.insert((o.planned, e.line));
        for w in &o.waiting {
            if let Some(x) = self.open.get_mut(w) {
                x.cause_start = Some(e.intended);
            }
        }
        if o.attempt >= 1 && o.sent.is_none() {
            self.unsent.insert(e.line, (o.dispatched, o.start));
        }
        // A wake that ended the step, taken past its due: a dispatch's lag
        // with no dispatch line; with no attempt, the whole of it.
        if let Some(w) = e.wake {
            self.lag.dispatch.record(e.at.saturating_sub(w));
            if e.attempts == 0 {
                self.lag.total.record(e.at.saturating_sub(e.intended));
            }
        }
        let skipped = matches!(e.end, End::Skipped(_));
        let latency = if skipped {
            None
        } else {
            let start = if o.observes {
                o.cause_start
            } else {
                Some(e.intended)
            };
            self.from = Some(self.from.map_or(e.intended, |f| f.min(e.intended)));
            self.to = self.to.max(e.ended);
            Some(start.map(|s| e.ended.saturating_sub(s)))
        };
        let expected = e.end == End::Expected;
        for t in [
            self.groups.get_mut(&o.group).map(|(_, t)| t),
            Some(&mut self.all),
        ]
        .into_iter()
        .flatten()
        {
            let n = match e.end {
                End::Expected => &mut t.expected,
                End::Unexpected => &mut t.unexpected,
                End::Unknown => &mut t.unknown,
                End::Skipped(_) => &mut t.skipped,
            };
            *n = n.saturating_add(1);
            match latency {
                Some(Some(v)) => {
                    t.latency.record(v);
                    if expected {
                        t.latency_ok.record(v);
                    }
                }
                Some(None) => t.orphaned = t.orphaned.saturating_add(1),
                None => {}
            }
        }
    }
}

/// The report of `lines`, a journal under `header` whose log's window is
/// `window`: complete iff every line was read and the trailer verified — the
/// first error ends it.
pub fn report<I>(header: &Header, window: u64, lines: I) -> Report
where
    I: IntoIterator<Item = Result<Line, JournalError>>,
{
    let mut fold = Fold::new(header, window);
    let mut complete = true;
    for line in lines {
        match line {
            Ok(l) => fold.take(&l),
            Err(_) => {
                complete = false;
                break;
            }
        }
    }
    fold.finish(complete)
}

struct Q<'a>(&'a Quantiles);

impl fmt::Display for Q<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = |x: Option<u64>| x.map_or_else(|| "-".to_owned(), |x| x.to_string());
        write!(
            f,
            "n {}  p50 {}  p90 {}  p95 {}  p99 {}  p99.9 {}  max {}",
            self.0.count,
            v(self.0.p50),
            v(self.0.p90),
            v(self.0.p95),
            v(self.0.p99),
            v(self.0.p999),
            v(self.0.max)
        )
    }
}

fn write_row(f: &mut fmt::Formatter<'_>, title: &str, r: &Row, span: u64) -> fmt::Result {
    let ends = r
        .expected
        .saturating_add(r.unexpected)
        .saturating_add(r.unknown);
    // Ends a second, to a thousandth.
    let rate = ends
        .saturating_mul(1_000_000_000)
        .checked_div(span)
        .map_or_else(
            || "-".to_owned(),
            |m| {
                format!(
                    "{}.{:03}",
                    m.checked_div(1_000).unwrap_or(0),
                    m.checked_rem(1_000).unwrap_or(0)
                )
            },
        );
    let s = &r.statuses;
    writeln!(
        f,
        "{title}: {} read; {} expected, {} unexpected, {} unknown, {} skipped, {} orphaned; {} attempts (2xx {}, 3xx {}, 4xx {}, 5xx {}, other {}, none {}); {rate} ends/s",
        r.read,
        r.expected,
        r.unexpected,
        r.unknown,
        r.skipped,
        r.orphaned,
        r.attempts,
        s.s2xx,
        s.s3xx,
        s.s4xx,
        s.s5xx,
        s.other,
        s.none
    )?;
    writeln!(
        f,
        "  latency, µs, a step's, every end but skipped: {}",
        Q(&r.latency)
    )?;
    writeln!(
        f,
        "  latency, µs, expected ends:                   {}",
        Q(&r.latency_ok)
    )?;
    writeln!(
        f,
        "  service, µs, answered attempts:               {}",
        Q(&r.service)
    )
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let span = self.to.saturating_sub(self.from);
        let log = self.log.get(..12).unwrap_or(&self.log);
        writeln!(
            f,
            "run of log {log}…: {span} µs from the first planned start to the last end; J {} µs",
            self.jitter
        )?;
        for op in &self.operations {
            let title = format!("step {}/{} ({})", op.kind, op.label, name(op.action));
            write_row(f, &title, &op.row, span)?;
        }
        write_row(f, "all", &self.all, span)?;
        writeln!(f, "harness lag, µs:")?;
        let l = &self.lag;
        for (n, q) in [
            ("read", &l.read),
            ("dispatch", &l.dispatch),
            ("handoff", &l.handoff),
            ("source", &l.source),
            ("total", &l.total),
            ("judging", &l.judging),
        ] {
            writeln!(f, "  {n:<9}{}", Q(q))?;
        }
        let v = &self.validity;
        if v.valid {
            return writeln!(
                f,
                "VALID: the harness's total and judging lag within J {} µs at p99",
                v.bound
            );
        }
        let mut why = Vec::new();
        for n in &v.over {
            let p99 = if n == "total" {
                l.total.p99
            } else {
                l.judging.p99
            };
            why.push(format!("{n} p99 {} > J {}", p99.unwrap_or(0), v.bound));
        }
        if v.faults > 0 {
            why.push(format!("faults {}", v.faults));
        }
        if !v.complete {
            why.push("truncated".to_owned());
        }
        writeln!(f, "INVALID: {}", why.join(" / "))
    }
}
