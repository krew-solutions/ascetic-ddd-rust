//! The validator (ADR-0053 decisions 9 and 16): one streaming pass over a log
//! on one clock, the read cursor — the running maximum of `at` — behind which
//! the window is measured and evicted exactly, and a budget of step ids past
//! which uniqueness is decided by an external sort. Streams, slots, barrier
//! counts, buckets and declared deviations are held whole, unbounded until
//! decision 16's later slices.
//!
//! Framing — the header, canonical lines, the trailer — is the [`Reader`]'s,
//! and fails the pass. Every other rule is collected as a [`Violation`], so one
//! pass reports them all. `vectors/reference.py` decides the same rules from
//! their definitions, quadratically, and is compared with this on a corpus.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::fmt;
use std::fs;
use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};

use crate::disk::{Disk, LocalDisk};
use crate::log::{LogError, Reader};
use crate::rate::{self, Curve, Lower};
use crate::record::{
    Action, Bus, By, Capture, Codec, Dep, Field, Form, Header, Hole, Limit, Observe, Of, On,
    Outcome, Payload, Place, Predicate, Probe, Record, Rendering, Rest, Safety, Source, Span,
    StepId, Subject, Test, Value,
};
use crate::runs::{Event, Sorter};
use crate::shape::{self, Shape};
use crate::spill::{Counted, SpillDir};

/// A rule of decisions 5, 7 and 9.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rule {
    /// The header contradicts itself: a kind both rendered and captured, an
    /// operation named twice.
    Header,
    /// `(at, StepId)` not strictly above the line before.
    Order,
    /// A step id a second time.
    Duplicate,
    /// A dependency on no step planned earlier within the window `W`, or of a
    /// retained label.
    Edge,
    /// A barrier's `count` other than the steps it names planned before it.
    Barrier,
    /// A captured value whose producer is not awaited as expected, or, being
    /// the slot's latest writer, captures no value of it.
    Producer,
    /// A captured value read from a step that is not the slot's latest writer.
    Stale,
    /// A slot's writer that does not await the previous writer's end and each
    /// of its readers.
    Writers,
    /// A stream position out of `[1, 2³¹ − 1]`, not above the one before, or
    /// whose predecessor is not awaited as expected.
    Stream,
    /// A gap on a stream the profile declares gapless.
    Gap,
    /// A span outside its payload, overlapping another, in a form its codec
    /// cannot carry, or that the host finds is not its field.
    Span,
    /// An id rendered for a kind the profile does not render, or captured for a
    /// kind it does not capture.
    Profile,
    /// An operation not in the table, an observation that polls every 0, an
    /// idempotent call that sends a value of a slot its own first attempt
    /// rewrites (ADR-0054 decision 15), a call from a source past the
    /// profile's (decision 18).
    Operation,
    /// A dependency the host's domain requires, not awaited.
    Required,
    /// A deviation that names no rule, or breaks none.
    Deviation,
    /// An arrival a bucket's curve refuses (decision 14).
    Rate,
    /// A limit's value a call does not give; no deviation exempts it.
    Key,
    /// A step planned before its dependencies and its think time allow: a
    /// release is never earlier than planned (ADR-0054 decision 3).
    Feasible,
    /// A measure from no step planned on an earlier line.
    Measure,
    /// An observation whose cause it does not await, nor is.
    Cause,
    /// An observation of the bus whose fact may be another's: a key not
    /// rendered of its cause's step, or an `until` or a capture beside the key
    /// (ADR-0054 decisions 12, 25). A key captured from the cause would need
    /// the cause awaited expected: armed after its answer, past the hold.
    Fact,
    /// An observation of the bus that arms after its fact may be read: not its
    /// own cause, and awaiting the cause otherwise than sent (not awaiting it is
    /// the cause rule's), thinking, or planned other than one microsecond after
    /// it (ADR-0054 decision 25).
    Arm,
    /// A step that awaits a dependency only sent and carries a measure or an
    /// expectation: sent is the harness's order, not the server's (ADR-0054
    /// decision 6).
    Sent,
    /// A REST call whose request cannot be built — a template, a literal, an
    /// arity, a header the step may not plan, bytes where a text is needed —
    /// which the shell could not send (ADR-0054 decision 15).
    Frame,
    /// A predicate whose pointer is not RFC 6901's, whose literal is not JSON
    /// text, or whose value is bytes (ADR-0054 decision 15).
    Predicate,
    /// An expectation its action cannot have, or none where the step asserts
    /// its answer: a REST call expects responses, a message its delivery, an
    /// observation its effect, a host call nothing, its port judging it; only a
    /// step awaiting a dependency only sent expects nothing (ADR-0054 decision
    /// 15).
    Expect,
    /// A secret — key material, a value a step captured as secret — in a
    /// request's target or a message's key, which every proxy logs (ADR-0054
    /// decision 15).
    Secret,
}

/// The rules no deviation exempts: the scheduler's premises, a key, a
/// deviation itself (ADR-0054 decision 13); what the shell could not send or
/// judge, an assertion left out, a secret in what proxies log (decision 15).
const NON_DEVIABLE: [Rule; 10] = [
    Rule::Order,
    Rule::Duplicate,
    Rule::Edge,
    Rule::Producer,
    Rule::Key,
    Rule::Deviation,
    Rule::Frame,
    Rule::Predicate,
    Rule::Expect,
    Rule::Secret,
];

impl Rule {
    /// Every rule, in order.
    pub const ALL: [Rule; 27] = [
        Rule::Header,
        Rule::Order,
        Rule::Duplicate,
        Rule::Edge,
        Rule::Barrier,
        Rule::Producer,
        Rule::Stale,
        Rule::Writers,
        Rule::Stream,
        Rule::Gap,
        Rule::Span,
        Rule::Profile,
        Rule::Operation,
        Rule::Required,
        Rule::Deviation,
        Rule::Rate,
        Rule::Key,
        Rule::Feasible,
        Rule::Measure,
        Rule::Cause,
        Rule::Fact,
        Rule::Arm,
        Rule::Sent,
        Rule::Frame,
        Rule::Predicate,
        Rule::Expect,
        Rule::Secret,
    ];

    /// The rule's name, as a deviation names it.
    pub fn name(self) -> &'static str {
        match self {
            Rule::Header => "header",
            Rule::Order => "order",
            Rule::Duplicate => "duplicate",
            Rule::Edge => "edge",
            Rule::Barrier => "barrier",
            Rule::Producer => "producer",
            Rule::Stale => "stale",
            Rule::Writers => "writers",
            Rule::Stream => "stream",
            Rule::Gap => "gap",
            Rule::Span => "span",
            Rule::Profile => "profile",
            Rule::Operation => "operation",
            Rule::Required => "required",
            Rule::Deviation => "deviation",
            Rule::Rate => "rate",
            Rule::Key => "key",
            Rule::Feasible => "feasible",
            Rule::Measure => "measure",
            Rule::Cause => "cause",
            Rule::Fact => "fact",
            Rule::Arm => "arm",
            Rule::Sent => "sent",
            Rule::Frame => "frame",
            Rule::Predicate => "predicate",
            Rule::Expect => "expect",
            Rule::Secret => "secret",
        }
    }

    /// The rule a name names.
    pub fn named(name: &str) -> Option<Rule> {
        Rule::ALL.into_iter().find(|r| r.name() == name)
    }
}

impl fmt::Display for Rule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A rule a line breaks.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Violation {
    /// The line, the header's being 1.
    pub line: u64,
    /// The rule.
    pub rule: Rule,
    /// What breaks it.
    pub detail: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}: {}: {}", self.line, self.rule, self.detail)
    }
}

/// What the steps a run holds keep once ended (ADR-0054 decision 22): their
/// barrier keys' bytes, their capture specs, those specs' subjects' and
/// slots' bytes — a sum over the held set.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct Kept {
    /// Barrier keys' bytes: a subject's kind and scope, a label.
    pub keys: u64,
    /// Capture specs: the values kept for later readers.
    pub captures: u64,
    /// Their subjects' and slots' bytes.
    pub capture_bytes: u64,
}

impl Kept {
    fn of(s: &Shape) -> Kept {
        Kept {
            keys: s.key_bytes,
            captures: s.captures.elements,
            capture_bytes: s.capture_bytes,
        }
    }

    fn plus(self, o: Kept) -> Kept {
        Kept {
            keys: self.keys.saturating_add(o.keys),
            captures: self.captures.saturating_add(o.captures),
            capture_bytes: self.capture_bytes.saturating_add(o.capture_bytes),
        }
    }

    fn less(self, o: Kept) -> Kept {
        Kept {
            keys: self.keys.saturating_sub(o.keys),
            captures: self.captures.saturating_sub(o.captures),
            capture_bytes: self.capture_bytes.saturating_sub(o.capture_bytes),
        }
    }

    fn most(self, o: Kept) -> Kept {
        Kept {
            keys: self.keys.max(o.keys),
            captures: self.captures.max(o.captures),
            capture_bytes: self.capture_bytes.max(o.capture_bytes),
        }
    }
}

/// What a run must hold, as the log plans it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Peaks {
    /// The most completions kept at once for later dependencies: the steps
    /// whose latest occurrence is within `W` behind the cursor, and the
    /// retained.
    pub completions: u64,
    /// The most captured slots live at once: those whose latest writer is
    /// within `W` behind the cursor, or retained.
    pub captures: u64,
    /// The polls the REST observations imply, summed over the log (not at
    /// once): each one's timeout over its interval, and one.
    pub polls: u64,
    /// The plan's own bound (ADR-0054 decision 7, K1e-2): the most steps a
    /// machine holds at once when every action ends at its deadline and every
    /// line is read within `[at − L, at]`, `L` the header's read-ahead — those
    /// the window keeps, and those it let go whose hold has not ended at a
    /// read: their end, the latest end of their barrier key's members up to
    /// them, the release of a step they pin.
    pub held: u64,
    /// Of them, the most not ended.
    pub pending: u64,
    /// The latest end: no run of the plan ends later.
    pub horizon: u64,
    /// The barrier keys: one a step's own, kept for the run.
    pub barriers: u64,
    /// The shapes of the steps not ended at once, each count at its peak over
    /// the reads (ADR-0054 decision 22, K2b-7e-2b): what a machine and its
    /// attempts hold of their records is priced by them, at the run's build.
    pub pending_shape: Shape,
    /// The most steps not ended at once were every end a jitter later: the
    /// handles a run holds past their deadline until their closing looks, due
    /// a microsecond past it and each allowed the jitter late — the look's
    /// own lateness on its source's thread, not the taking lag, which the
    /// read-ahead's horizon allows (ADR-0054 decision 23's amendment 11).
    pub late: u64,
    /// Their shapes, each count at its peak.
    pub late_shape: Shape,
    /// What the steps held keep once ended, each count at its peak.
    pub kept: Kept,
    /// By a call's or a probe's source, the most steps taking its sockets
    /// not ended at once.
    pub sockets: Vec<u64>,
    /// The barrier keys' bytes — a subject's kind and scope, a label —, one a
    /// key: a machine keeps each key for the run.
    pub barrier_bytes: u64,
    /// Each count's most over a single record (K2b-7e-2b-2): a record the
    /// reader holds ahead of the machine, none of the pending yet, is priced
    /// by it.
    pub record: Shape,
    /// The channels a step publishes to, as places in the header's table,
    /// ascending (ADR-0055 decision 3): a run readies its producer on them
    /// alone.
    pub published: Vec<u32>,
    /// The channels an observation probes, alike: a run positions its reader
    /// on them alone.
    pub observed: Vec<u32>,
}

/// What a pass found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// The steps read.
    pub records: u64,
    /// The least [`Limits::kept`] violations by (line, rule, detail), in that
    /// order.
    pub violations: Vec<Violation>,
    /// How many there were, kept or not.
    pub violated: u64,
    /// The peaks.
    pub peaks: Peaks,
}

/// What only the host knows.
pub trait Host {
    /// Whether `span` holds exactly the bytes of the field it names in
    /// `payload`: the host decodes its own message.
    fn span(&self, payload: &Payload, span: &Span) -> Result<(), String> {
        let _ = (payload, span);
        Ok(())
    }

    /// The steps `record` must await, and how, that only the host's domain
    /// knows: the step that opened a Device's life before a fact of it, a
    /// message's declared causal dependency.
    fn required(&self, record: &Record) -> Vec<(StepId, On)> {
        let _ = record;
        Vec::new()
    }
}

/// A host that knows nothing more.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoHost;

impl Host for NoHost {}

/// The memory a pass may use.
#[derive(Clone, Debug)]
pub struct Limits {
    /// Bytes of events — step ids, stream messages — held in memory before the
    /// larger buffer goes to disk as a sorted run (decision 16). At the end
    /// the same memory reads the runs back, a block a run.
    pub memory: usize,
    /// Where runs go: a directory of the caller's, its files removed after.
    pub spill: PathBuf,
    /// Violations kept in the report.
    pub kept: usize,
    /// The most runs a merge holds open; 0 derives it from the open-file
    /// limit ([`crate::disk::fan_in`]). Never more than `memory` reads a block
    /// of at a time.
    pub fan_in: usize,
    /// Whether `spill` may be memory (tmpfs): refused unless allowed.
    pub memory_spill: bool,
    /// Who hears the pass's runs, if anyone.
    pub progress: Option<crate::engine::Observer>,
    /// The most entries a hot part may hold — the completions kept, captured
    /// slots, barrier counts, buckets, declared deviations, polls in flight —
    /// past which the pass fails by name (decision 16).
    pub hot: u64,
}

impl Limits {
    /// 256 MiB of events in memory, spills under `spill`, a merge as wide as
    /// the open-file limit and the memory allow, no spill in memory, hot parts
    /// of at most 2²⁵ entries each — some 2.7 GB of completions at about 80
    /// bytes an entry.
    pub fn new(spill: impl Into<PathBuf>) -> Limits {
        Limits {
            memory: 256 << 20,
            spill: spill.into(),
            kept: 10_000,
            fan_in: 0,
            memory_spill: false,
            progress: None,
            hot: 32 << 20,
        }
    }
}

/// The disk a validation needs for its runs, given the bytes of events its
/// records make ([`run_bytes`]), `fan_in` wide: none while they fit in memory.
pub(crate) fn spill_need(bytes: u64, limits: &Limits, fan_in: usize) -> u64 {
    let memory = limits.memory.max(1) as u64;
    if bytes <= memory {
        return 0;
    }
    // A run holds at least half the memory: the larger buffer goes.
    crate::runs::need(bytes, memory.div_ceil(2), fan_in)
}

/// The most runs a pass's merge holds open: as `limits` says or the open-file
/// limit allows, and a block a run within the memory.
pub(crate) fn fan_in(limits: &Limits, disk: &dyn Disk) -> std::io::Result<usize> {
    let wide = match limits.fan_in {
        0 => crate::disk::fan_in(disk.open_files()?),
        n => n.max(2),
    };
    Ok(wide.min((limits.memory / crate::runs::READ_BUFFER).max(2)))
}

/// The bytes of events a record makes in the validator's runs: its id, and a
/// stream message's event.
pub(crate) fn run_bytes(r: &Record) -> u64 {
    let id = (IdEvent::SIZE as u64).saturating_mul((r.measure.len() as u64).saturating_add(1));
    match stream_of(r) {
        Some(_) => id.saturating_add(StreamEvent::size_of(predecessors(r).count()) as u64),
        None => id,
    }
}

/// The stream a message is on, if it is one.
fn stream_of(r: &Record) -> Option<&crate::record::StreamPosition> {
    match &r.action {
        Action::Bus(Bus {
            stream: Some(s), ..
        }) => Some(s),
        _ => None,
    }
}

/// The steps a record awaits as expected on its own subject: the only ones
/// that may be its stream's message before it.
fn predecessors(r: &Record) -> impl Iterator<Item = &StepId> {
    r.after.iter().filter_map(move |d| match d {
        Dep::Step { step, on } if *on == On::Expected && step.subject == r.step.subject => {
            Some(step)
        }
        _ => None,
    })
}

/// A step id's digest in the validator's runs and window.
fn id_digest(step: &StepId) -> Result<[u8; 16], LogError> {
    crate::window::digest(step)
}

/// A step id seen, for uniqueness, or a measure's `from` asked for: its
/// digest and line. Sorted by digest and line, a query follows the ids of
/// its line, so that only an earlier line's id answers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct IdEvent {
    digest: [u8; 16],
    line: u64,
    query: bool,
}

impl IdEvent {
    const SIZE: usize = 25;
}

impl Event for IdEvent {
    fn size(&self) -> usize {
        IdEvent::SIZE
    }

    fn write(&self, out: &mut dyn Write) -> std::io::Result<()> {
        out.write_all(&self.digest)?;
        out.write_all(&self.line.to_le_bytes())?;
        out.write_all(&[u8::from(self.query)])
    }

    fn read<R: Read>(run: &mut Counted<R>) -> std::io::Result<IdEvent> {
        let mut buf = [0u8; IdEvent::SIZE];
        run.exact(&mut buf)?;
        let (d, rest) = buf.split_at(16);
        let (l, q) = rest.split_at(8);
        let mut digest = [0u8; 16];
        digest.copy_from_slice(d);
        let mut line = [0u8; 8];
        line.copy_from_slice(l);
        Ok(IdEvent {
            digest,
            line: u64::from_le_bytes(line),
            query: q == [1],
        })
    }
}

/// A stream's message, for the stream rules decided at the end: replayed per
/// stream in line order, as the reference defines them.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct StreamEvent {
    /// The digest of (subject, stream).
    key: [u8; 16],
    line: u64,
    position: u32,
    gapless: bool,
    step: [u8; 16],
    /// The digests of the steps it awaits as expected on its subject.
    deps: Vec<[u8; 16]>,
}

impl StreamEvent {
    const FIXED: usize = 16 + 8 + 4 + 1 + 16 + 4;

    fn size_of(deps: usize) -> usize {
        StreamEvent::FIXED.saturating_add(deps.saturating_mul(16))
    }
}

impl Event for StreamEvent {
    fn size(&self) -> usize {
        StreamEvent::size_of(self.deps.len())
    }

    fn write(&self, out: &mut dyn Write) -> std::io::Result<()> {
        out.write_all(&self.key)?;
        out.write_all(&self.line.to_le_bytes())?;
        out.write_all(&self.position.to_le_bytes())?;
        out.write_all(&[u8::from(self.gapless)])?;
        out.write_all(&self.step)?;
        let n = u32::try_from(self.deps.len()).map_err(std::io::Error::other)?;
        out.write_all(&n.to_le_bytes())?;
        for d in &self.deps {
            out.write_all(d)?;
        }
        Ok(())
    }

    fn read<R: Read>(run: &mut Counted<R>) -> std::io::Result<StreamEvent> {
        let mut buf = [0u8; StreamEvent::FIXED];
        run.exact(&mut buf)?;
        let take = |at: usize, n: usize| buf.get(at..at.saturating_add(n)).unwrap_or(&[]);
        let digest = |at: usize| {
            let mut d = [0u8; 16];
            d.copy_from_slice(take(at, 16));
            d
        };
        let mut line = [0u8; 8];
        line.copy_from_slice(take(16, 8));
        let mut position = [0u8; 4];
        position.copy_from_slice(take(24, 4));
        let mut n = [0u8; 4];
        n.copy_from_slice(take(45, 4));
        let mut deps = Vec::new();
        for _ in 0..u32::from_le_bytes(n) {
            let mut d = [0u8; 16];
            run.exact(&mut d)?;
            deps.push(d);
        }
        Ok(StreamEvent {
            key: digest(0),
            line: u64::from_le_bytes(line),
            position: u32::from_le_bytes(position),
            gapless: take(28, 1) == [1],
            step: digest(29),
            deps,
        })
    }
}

/// How strongly a step is awaited: an `Expected` wait is also a settled one,
/// and either is also a start.
fn strength(on: On) -> u8 {
    match on {
        On::Sent => 0,
        On::Settled => 1,
        On::Expected => 2,
    }
}

/// Whether `record` awaits `step` at least as `on`.
fn awaits(record: &Record, step: &StepId, on: On) -> bool {
    record.after.iter().any(|d| match d {
        Dep::Step { step: s, on: o } => s == step && strength(*o) >= strength(on),
        Dep::Each { .. } => false,
    })
}

/// Every hole a record holds, in its values and its payloads' spans.
pub fn holes(record: &Record) -> Vec<&Hole> {
    fn value<'a>(v: &'a Value, out: &mut Vec<&'a Hole>) {
        if let Value::Hole(h) = v {
            out.push(h);
        }
    }
    fn fields<'a>(fs: &'a [Field], out: &mut Vec<&'a Hole>) {
        for f in fs {
            value(&f.value, out);
        }
    }
    fn payload<'a>(p: &'a Payload, out: &mut Vec<&'a Hole>) {
        out.extend(p.holes.iter().map(|s| &s.hole));
    }
    fn rest<'a>(r: &'a Rest, out: &mut Vec<&'a Hole>) {
        r.path.iter().for_each(|v| value(v, out));
        fields(&r.query, out);
        fields(&r.headers, out);
        if let Some(b) = &r.body {
            payload(b, out);
        }
    }
    fn predicates<'a>(ps: &'a [Predicate], out: &mut Vec<&'a Hole>) {
        for p in ps {
            match &p.test {
                Test::Exists => {}
                Test::Equals(v) | Test::Contains(v) => value(v, out),
            }
        }
    }
    let mut out = Vec::new();
    match &record.action {
        Action::Rest(r) => rest(r, &mut out),
        Action::Bus(Bus {
            key,
            headers,
            payload: p,
            ..
        }) => {
            value(key, &mut out);
            fields(headers, &mut out);
            payload(p, &mut out);
        }
        Action::Observe(o) => {
            match &o.probe {
                Probe::Rest(p) => rest(&p.call, &mut out),
                Probe::Bus { key, .. } => value(key, &mut out),
            }
            predicates(&o.until, &mut out);
        }
        Action::Host(h) => payload(&h.args, &mut out),
    }
    for e in &record.expect {
        if let Outcome::Response { body, .. } = e {
            predicates(body, &mut out);
        }
    }
    out
}

/// Every payload a record carries.
fn payloads(record: &Record) -> Vec<&Payload> {
    match &record.action {
        Action::Rest(r) => r.body.iter().collect(),
        Action::Bus(b) => vec![&b.payload],
        Action::Observe(o) => match &o.probe {
            Probe::Rest(p) => p.call.body.iter().collect(),
            Probe::Bus { .. } => Vec::new(),
        },
        Action::Host(h) => vec![&h.args],
    }
}

/// The REST calls a record makes: its action's, its probe's.
fn calls(record: &Record) -> Vec<&Rest> {
    match &record.action {
        Action::Rest(r) => vec![r],
        Action::Observe(o) => match &o.probe {
            Probe::Rest(p) => vec![&p.call],
            Probe::Bus { .. } => Vec::new(),
        },
        Action::Bus(_) | Action::Host(_) => Vec::new(),
    }
}

/// A slot's latest writer and who has read from it since.
struct Slot {
    writer: StepId,
    readers: BTreeSet<StepId>,
    /// Whether the writer captures the slot's value: a writer that only
    /// writes it gives its readers nothing to send (ADR-0054 decision 5).
    captured: bool,
    /// Whether the writer captures it as secret: its readers may send it only
    /// in a body or a header (ADR-0054 decision 15).
    secret: bool,
}

/// A barrier's key: the kind, scope, label and occurrence its members share.
type BarrierKey = crate::plan::MemberKey;

/// A step the window keeps, in the plan's worst schedule (ADR-0054 K1e-2):
/// its latest intended start, its latest end, and the latest instant a
/// machine may still hold it.
#[derive(Clone, Copy, Debug, Default)]
struct Held {
    intended: u64,
    end: u64,
    hold: u64,
    /// What it keeps once ended (decision 22).
    kept: Kept,
}

/// A step read and not ended, by its worst end: its shape and the source
/// whose socket it takes (decision 22).
struct Ending {
    end: u64,
    /// Its line: ties broken in reading order.
    line: u64,
    shape: Shape,
    socket: Option<u32>,
}

impl PartialEq for Ending {
    fn eq(&self, o: &Ending) -> bool {
        (self.end, self.line) == (o.end, o.line)
    }
}

impl Eq for Ending {}

impl PartialOrd for Ending {
    fn partial_cmp(&self, o: &Ending) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

impl Ord for Ending {
    fn cmp(&self, o: &Ending) -> std::cmp::Ordering {
        (self.end, self.line).cmp(&(o.end, o.line))
    }
}

struct Pass<'h, H: Host> {
    host: &'h H,
    disk: &'h dyn Disk,
    /// [`Limits::memory`].
    memory: usize,
    header: Header,
    kept: usize,
    report: Report,
    previous: Option<(u64, StepId)>,
    /// The steps a later line may bind (ADR-0054 decision 2), with their
    /// worst schedule.
    window: crate::window::Window<Held>,
    /// [`Limits::hot`].
    hot: u64,
    /// A barrier key's members planned so far, the latest `at` of them, and
    /// the latest worst end.
    barriers: BTreeMap<BarrierKey, (u64, u64, u64)>,
    /// The holds of steps the window let go that a machine may still hold, and
    /// what each keeps: a min-heap, popped as reads pass them (ADR-0054 K1e-2).
    beyond: BinaryHeap<Reverse<(u64, Kept)>>,
    /// The steps read and not ended, by their worst ends, alike.
    ends: BinaryHeap<Reverse<Ending>>,
    /// Those ended less than a jitter ago (decision 22).
    late: BinaryHeap<Reverse<Ending>>,
    /// The shapes of `ends`, and of `ends` and `late`, summed; what the held
    /// keep, summed; by source, the steps of `ends` taking its sockets.
    pending_sum: Shape,
    late_sum: Shape,
    kept_sum: Kept,
    sockets: Vec<u64>,
    progress: Option<crate::engine::Observer>,
    slots: BTreeMap<(Subject, String), Slot>,
    /// Live captures: slots whose latest writer is within W of the cursor
    /// (its `at`) or retained (`None`).
    live: BTreeMap<(Subject, String), Option<u64>>,
    /// The live captures by their writer's planned time, for eviction.
    live_order: BTreeSet<(u64, (Subject, String))>,
    /// The least violations found, at most `kept`: a max-heap.
    least: BinaryHeap<Violation>,
    /// Stream messages, decided at the end by stream.
    streams: Sorter<StreamEvent>,
    /// Step ids, for uniqueness, decided at the end.
    ids: Sorter<IdEvent>,
    /// Lines that declared a deviation, its rule, and whether it was used.
    deviations: BTreeMap<u64, (Rule, bool)>,
    /// The read cursor: the running maximum of `at` up to the line in hand
    /// (decision 16). W is measured behind it; a line's calls arrive at it.
    cursor: u64,
    /// The header's refused limits, by operation and index: never evaluated.
    refused: BTreeSet<(String, usize)>,
    /// Each bucket's curve and lower model, by its name and value.
    buckets: BTreeMap<(String, Vec<u8>), (Curve, Lower)>,
    /// Observations' polls still to arrive, in (time, line) order.
    polls: BinaryHeap<Reverse<Polling>>,
}

/// An observation's polls still to arrive, ordered by their next poll's (time,
/// line).
#[derive(Clone, Debug)]
struct Polling {
    next: u64,
    line: u64,
    k: u64,
    last: u64,
    every: u64,
    forced: bool,
    counts: Vec<Count>,
}

impl PartialEq for Polling {
    fn eq(&self, other: &Polling) -> bool {
        (self.next, self.line, self.k) == (other.next, other.line, other.k)
    }
}

impl Eq for Polling {}

impl PartialOrd for Polling {
    fn partial_cmp(&self, other: &Polling) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Polling {
    fn cmp(&self, other: &Polling) -> std::cmp::Ordering {
        (self.next, self.line, self.k).cmp(&(other.next, other.line, other.k))
    }
}

/// A bucket a call counts against: its name and value, and its limit.
#[derive(Clone, Debug)]
struct Count {
    bucket: String,
    value: Vec<u8>,
    limit: Limit,
}

/// The most polls an observation may imply.
const MAX_POLLS: u64 = 1 << 20;

impl<H: Host> Pass<'_, H> {
    /// A violation of `rule` at `line`, unless the line declared it. The
    /// report keeps the least `kept` by (line, rule, detail), whenever each is
    /// found; a detail is written only if it could be kept.
    fn violate(&mut self, line: u64, rule: Rule, detail: impl FnOnce() -> String) {
        // No deviation exempts the scheduler's premises — order, uniqueness,
        // edges, producers — nor a key — an arrival left out of its bucket
        // would be an under-count — nor itself: one declared against them is
        // unused, and says so.
        if let Some((declared, used)) = self.deviations.get_mut(&line)
            && *declared == rule
            && !NON_DEVIABLE.contains(&rule)
        {
            *used = true;
            return;
        }
        self.report.violated = self.report.violated.saturating_add(1);
        if self.kept == 0 {
            return;
        }
        if self.least.len() < self.kept {
            self.least.push(Violation {
                line,
                rule,
                detail: detail(),
            });
            return;
        }
        let Some(most) = self.least.peek() else {
            return;
        };
        if (line, rule) > (most.line, most.rule) {
            return;
        }
        let v = Violation {
            line,
            rule,
            detail: detail(),
        };
        if &v < most {
            self.least.pop();
            self.least.push(v);
        }
    }

    fn header(&mut self) {
        let profile = &self.header.profile;
        let both: Vec<String> = profile
            .rendered
            .iter()
            .filter(|k| profile.captured.contains(k))
            .cloned()
            .collect();
        let mut names = BTreeSet::new();
        let twice: Vec<String> = self
            .header
            .operations
            .iter()
            .filter(|o| !names.insert(o.name.clone()))
            .map(|o| o.name.clone())
            .collect();
        for k in both {
            self.violate(1, Rule::Header, || {
                format!("kind {k:?} both rendered and captured")
            });
        }
        for o in twice {
            self.violate(1, Rule::Header, || format!("operation {o:?} twice"));
        }
        // Every action has a deadline; an operation's lies below the stand's
        // route timeout by more than the jitter, so that a slow call cannot
        // end either censored or as the gateway's own answer by microseconds.
        let (route, jitter) = (
            self.header.profile.route_timeout,
            self.header.profile.jitter,
        );
        let mut found = Vec::new();
        for o in &self.header.operations {
            if o.safety == Safety::NotTaken && o.not_run.is_empty() {
                found.push(format!(
                    "operation {:?}: resent when not taken, but no problem code certifies it",
                    o.name
                ));
            }
            if o.timeout == 0 || o.timeout.saturating_add(jitter) >= route {
                found.push(format!(
                    "operation {:?}: a timeout of {} µs, not within (0, {route} − {jitter})",
                    o.name, o.timeout
                ));
            }
        }
        // What the shell reads and sends by (ADR-0054 decision 15): a
        // pointer to the problem's code, a correlation header no step or
        // decorator may take, a resend's floor, an answer's cap, the stand's
        // idle.
        let profile = &self.header.profile;
        if crate::json::tokens(&profile.problem).is_err() {
            found.push(format!(
                "profile: the problem pointer {:?} is not RFC 6901's",
                profile.problem
            ));
        }
        if !crate::request::token(&profile.correlation)
            || crate::request::RESERVED
                .iter()
                .any(|r| r.eq_ignore_ascii_case(&profile.correlation))
        {
            found.push(format!(
                "profile: the correlation header {:?} is not a header's name of its own",
                profile.correlation
            ));
        }
        for (name, v) in [
            ("resend", profile.resend),
            ("answer_cap", profile.answer_cap),
            ("idle", profile.idle),
        ] {
            if v == 0 {
                found.push(format!("profile: no {name}"));
            }
        }
        // A body is read into a tape whose places are `u32`s (ADR-0054
        // decision 23, K2b-7e-4b-2): a longer one would be unreadable.
        if profile.answer_cap > crate::json::LONGEST {
            found.push(format!(
                "profile: an answer cap past {} bytes",
                crate::json::LONGEST
            ));
        }
        let mut channels = BTreeSet::new();
        for c in &self.header.channels {
            if !channels.insert(c.name.clone()) {
                found.push(format!("channel {:?} twice", c.name));
            }
            if c.publish == Some(0) {
                found.push(format!("channel {:?}: a publish bound of 0", c.name));
            }
        }
        let mut calls = BTreeSet::new();
        for c in &self.header.calls {
            if !calls.insert(c.name.clone()) {
                found.push(format!("host call {:?} twice", c.name));
            }
            if c.timeout == 0 {
                found.push(format!("host call {:?}: no timeout", c.name));
            }
        }
        for detail in found {
            self.violate(1, Rule::Header, || detail);
        }
        let (found, refused) = self.limits();
        self.refused = refused;
        for detail in found {
            self.violate(1, Rule::Header, || detail);
        }
    }

    /// What is wrong with the header's limits — a zero parameter, a `Path` that
    /// names no parameter, one bucket of two shapes, no source, a reserve of all
    /// — and the limits refused, which are never evaluated: by operation and
    /// index, every limit of a bucket of two shapes among them.
    fn limits(&self) -> (Vec<String>, BTreeSet<(String, usize)>) {
        let mut found = Vec::new();
        let mut refused = BTreeSet::new();
        let mut misshapen = BTreeSet::new();
        let profile = &self.header.profile;
        if profile.sources == 0 {
            found.push("no source".to_owned());
        }
        if profile.reserve >= 1000 {
            found.push(format!("a reserve of {} per thousand", profile.reserve));
        }
        let mut shapes: BTreeMap<&str, &Limit> = BTreeMap::new();
        let shape = |l: &Limit| (l.by.clone(), l.requests, l.per_seconds, l.burst);
        for op in &self.header.operations {
            for (i, l) in op.limits.iter().enumerate() {
                if !rate::valid(l) {
                    found.push(format!("{} {}: a zero parameter", op.name, l.key));
                    refused.insert((op.name.clone(), i));
                }
                if let By::At(Place::Path(name)) = &l.by
                    && !rate::parameters(&op.path).contains(name)
                {
                    found.push(format!(
                        "{} {}: {{{name}}} is no parameter of {}",
                        op.name, l.key, op.path
                    ));
                    refused.insert((op.name.clone(), i));
                }
                match shapes.get(l.bucket.as_str()) {
                    Some(first) if shape(first) != shape(l) => {
                        found.push(format!("bucket {:?} of two shapes", l.bucket));
                        misshapen.insert(l.bucket.clone());
                    }
                    Some(_) => {}
                    None => {
                        shapes.insert(&l.bucket, l);
                    }
                }
            }
        }
        for op in &self.header.operations {
            for (i, l) in op.limits.iter().enumerate() {
                if misshapen.contains(&l.bucket) {
                    refused.insert((op.name.clone(), i));
                }
            }
        }
        (found, refused)
    }

    /// The buckets a call counts against; a limit it gives no value for is a
    /// `key` violation, and counts nowhere.
    fn counts(&mut self, line: u64, rest: &Rest) -> Vec<Count> {
        let Some(op) = self.header.operations.iter().find(|o| o.name == rest.op) else {
            return Vec::new();
        };
        let sources = self.header.profile.sources;
        let mut out = Vec::new();
        let mut missing = Vec::new();
        let refused = &self.refused;
        let limits = op
            .limits
            .iter()
            .enumerate()
            .filter(|(i, _)| !refused.contains(&(op.name.clone(), *i)))
            .map(|(_, l)| l);
        for l in limits {
            match rate::value(l, op, rest, sources) {
                Ok(value) => out.push(Count {
                    bucket: l.bucket.clone(),
                    value,
                    limit: l.clone(),
                }),
                Err(reason) => missing.push(format!("{} {}: {reason}", op.name, l.key)),
            }
        }
        for detail in missing {
            self.violate(line, Rule::Key, || detail);
        }
        out
    }

    /// An arrival at `t` from `line` in every bucket it counts against. A
    /// deliberate refusal spends, and is used only if the lower model refuses it.
    fn arrive(&mut self, t: u64, line: u64, forced: bool, counts: &[Count]) {
        let (jitter, reserve) = (self.header.profile.jitter, self.header.profile.reserve);
        for c in counts {
            let key = (c.bucket.clone(), c.value.clone());
            if !self.buckets.contains_key(&key) {
                let (Some(curve), Some(lower)) = (
                    Curve::new(&c.limit, jitter, reserve),
                    Lower::new(&c.limit, jitter),
                ) else {
                    continue;
                };
                self.buckets.insert(key.clone(), (curve, lower));
            }
            let Some((curve, lower)) = self.buckets.get_mut(&key) else {
                continue;
            };
            let admitted = curve.arrive(t, forced);
            let certain = !lower.arrive(t);
            if forced {
                if certain && let Some((Rule::Rate, used)) = self.deviations.get_mut(&line) {
                    *used = true;
                }
            } else if !admitted {
                let detail = format!("{} {} at {t}: past its curve", c.bucket, c.limit.key);
                self.violate(line, Rule::Rate, || detail);
            }
        }
    }

    /// The polls due by `t`, in (time, line) order.
    fn drain(&mut self, t: u64) {
        while let Some(Reverse(p)) = self.polls.peek()
            && p.next <= t
        {
            let Some(Reverse(mut p)) = self.polls.pop() else {
                break;
            };
            let counts = std::mem::take(&mut p.counts);
            self.arrive(p.next, p.line, p.forced, &counts);
            p.counts = counts;
            if p.k < p.last {
                p.k = p.k.saturating_add(1);
                p.next = p.next.saturating_add(p.every);
                self.polls.push(Reverse(p));
            }
        }
    }

    /// The line's calls: a REST action at the cursor, an observation's polls
    /// from it, every `every` to its timeout.
    fn offered(&mut self, line: u64, r: &Record) {
        let t = self.cursor;
        self.drain(t);
        let forced = matches!(self.deviations.get(&line), Some((Rule::Rate, _)));
        match &r.action {
            Action::Rest(rest) => {
                let counts = self.counts(line, rest);
                self.arrive(t, line, forced, &counts);
            }
            Action::Observe(o) => {
                if let Probe::Rest(poll) = &o.probe {
                    let counts = self.counts(line, &poll.call);
                    self.arrive(t, line, forced, &counts);
                    let polls = o.timeout.checked_div(poll.every).filter(|n| *n < MAX_POLLS);
                    if let Some(last) = polls
                        && last > 0
                        && !counts.is_empty()
                    {
                        self.polls.push(Reverse(Polling {
                            next: t.saturating_add(poll.every),
                            line,
                            k: 1,
                            last,
                            every: poll.every,
                            forced,
                            counts,
                        }));
                    }
                }
            }
            Action::Bus(_) | Action::Host(_) => {}
        }
    }

    fn record(&mut self, line: u64, r: &Record) -> Result<(), LogError> {
        self.report.records = self.report.records.saturating_add(1);
        self.cursor = self.cursor.max(r.at);
        if let Some(d) = &r.deviation {
            match Rule::named(&d.rule) {
                Some(rule) => {
                    self.deviations.insert(line, (rule, false));
                }
                None => self.violate(line, Rule::Deviation, || {
                    format!("{:?} names no rule", d.rule)
                }),
            }
        }
        self.order(line, r);
        let digest = id_digest(&r.step)?;
        self.ids.push(IdEvent {
            digest,
            line,
            query: false,
        });
        for m in &r.measure {
            self.ids.push(IdEvent {
                digest: id_digest(&m.from)?,
                line,
                query: true,
            });
        }
        self.hold()?;
        self.evict();
        let ready = self.edges(line, r)?;
        self.secrets(line, r);
        self.captures(line, r);
        self.stream(line, r)?;
        self.observation(line, r)?;
        self.sent_only(line, r);
        self.spans(line, r);
        self.profile(line, r);
        self.operations(line, r);
        self.frame(line, r);
        self.predicates(line, r);
        self.expectations(line, r);
        for (step, on) in self.host.required(r) {
            if !awaits(r, &step, on) {
                self.violate(line, Rule::Required, || {
                    format!("{step:?} not awaited as {on:?}")
                });
            }
        }
        self.offered(line, r);
        self.keep(line, r, digest, ready)?;
        self.within(line)
    }

    /// Every hot part within [`Limits::hot`] entries: past it the pass fails,
    /// naming the part, rather than grow until the machine kills it.
    fn within(&self, line: u64) -> Result<(), LogError> {
        let parts = [
            ("completions", self.window.len()),
            ("captures", self.slots.len()),
            ("barrier counts", self.barriers.len()),
            ("buckets", self.buckets.len()),
            ("deviations", self.deviations.len()),
            ("polls", self.polls.len()),
            ("held past the window", self.beyond.len()),
            ("pending", self.ends.len()),
        ];
        match parts.into_iter().find(|(_, n)| *n as u64 > self.hot) {
            Some((part, n)) => Err(LogError::Hot {
                part,
                held: n as u64,
                line,
            }),
            None => Ok(()),
        }
    }

    fn order(&mut self, line: u64, r: &Record) {
        let key = (r.at, r.step.clone());
        if let Some(previous) = &self.previous
            && &key <= previous
        {
            self.violate(line, Rule::Order, || {
                format!("({}, {:?}) not above the line before", r.at, r.step)
            });
        }
        self.previous = Some(key);
    }

    /// The dependencies bound, `feasible` (decision 3), and the latest worst
    /// end among them (K1e-2).
    fn edges(&mut self, line: u64, r: &Record) -> Result<u64, LogError> {
        let mut ready = 0u64;
        // A step's think after the start of the run, before its plan: with no
        // dependency, or only empty barriers, nothing else checks it.
        if r.think > r.at {
            let (think, at) = (r.think, r.at);
            self.violate(line, Rule::Feasible, || {
                format!("{think} µs of think, after its plan at {at}")
            });
        }
        for d in &r.after {
            match d {
                Dep::Step { step, .. } => {
                    // Eviction behind the cursor is exact (decision 16): a step
                    // in the window is within W of it.
                    let at_l = r.at;
                    let digest = id_digest(step)?;
                    let found = self.window.get(&digest).map(|e| {
                        ready = ready.max(e.1.end);
                        e.0
                    });
                    let think = r.think;
                    match found {
                        Some(at) if at >= at_l => self.violate(line, Rule::Edge, || {
                            format!("{step:?} planned at {at}, not before {at_l}")
                        }),
                        Some(at) if at.saturating_add(think) > at_l => {
                            self.violate(line, Rule::Feasible, || {
                                format!("{step:?} planned at {at}, and {think} µs of think, after {at_l}")
                            });
                        }
                        Some(_) => {}
                        None => self.violate(line, Rule::Edge, || {
                            format!("{step:?} is no step planned within W behind the cursor, nor retained")
                        }),
                    }
                }
                Dep::Each {
                    kind,
                    scope,
                    label,
                    n,
                    count,
                    ..
                } => {
                    let (planned, latest, end) = self
                        .barriers
                        .get(&crate::plan::barrier_key(kind, scope, label, *n))
                        .copied()
                        .unwrap_or((0, 0, 0));
                    ready = ready.max(end);
                    if let Some(c) = count
                        && *c != planned
                    {
                        self.violate(line, Rule::Barrier, || {
                            format!("{kind} {label}#{n}: {c} counted, {planned} planned before")
                        });
                    }
                    let (think, at_l) = (r.think, r.at);
                    if planned > 0 && latest.saturating_add(think) > at_l {
                        self.violate(line, Rule::Feasible, || {
                            format!("{kind} {label}#{n}: its latest planned at {latest}, and {think} µs of think, after {at_l}")
                        });
                    }
                }
            }
        }
        Ok(ready)
    }

    fn captures(&mut self, line: u64, r: &Record) {
        // Reads first: a step may read a slot's value and write the slot.
        let reads: BTreeSet<(Subject, String, StepId)> = holes(r)
            .into_iter()
            .filter_map(|h| match h {
                Hole::Captured {
                    subject,
                    slot,
                    from,
                } => Some((subject.clone(), slot.clone(), from.clone())),
                _ => None,
            })
            .collect();
        // One producer a slot a record: the shell fills a hole by its subject
        // and slot (ADR-0054 decision 15).
        let mut producers: BTreeMap<(&Subject, &String), usize> = BTreeMap::new();
        for (subject, slot, _) in &reads {
            let n = producers.entry((subject, slot)).or_insert(0);
            *n = n.saturating_add(1);
        }
        let twice: Vec<String> = producers
            .into_iter()
            .filter(|(_, n)| *n > 1)
            .map(|((subject, slot), _)| format!("{slot} of {subject:?}: read from two producers"))
            .collect();
        for detail in twice {
            self.violate(line, Rule::Producer, || detail);
        }
        for (subject, slot, from) in reads {
            if !awaits(r, &from, On::Expected) {
                self.violate(line, Rule::Producer, || {
                    format!("{slot} of {subject:?}: {from:?} not awaited as expected")
                });
            }
            match self.slots.get_mut(&(subject.clone(), slot.clone())) {
                Some(s) if s.writer == from => {
                    s.readers.insert(r.step.clone());
                    if !s.captured {
                        self.violate(line, Rule::Producer, || {
                            format!("{slot} of {subject:?}: {from:?} captures no value of it")
                        });
                    }
                }
                _ => self.violate(line, Rule::Stale, || {
                    format!("{slot} of {subject:?}: {from:?} is not its latest writer")
                }),
            }
        }
        let mut writes: BTreeSet<(Subject, String)> = r
            .capture
            .iter()
            .map(|c| (c.subject.clone(), c.slot.clone()))
            .collect();
        if let Action::Rest(rest) = &r.action
            && let Some(op) = self.header.operations.iter().find(|o| o.name == rest.op)
        {
            writes.extend(
                op.writes
                    .iter()
                    .map(|s| (r.step.subject.clone(), s.clone())),
            );
        }
        for key in writes {
            if let Some(previous) = self.slots.get(&key) {
                let mut missing = Vec::new();
                if !awaits(r, &previous.writer, On::Settled) {
                    missing.push(format!("the writer {:?} settled", previous.writer));
                }
                for reader in &previous.readers {
                    if reader != &r.step && !awaits(r, reader, On::Settled) {
                        missing.push(format!("the reader {reader:?} settled"));
                    }
                }
                if !missing.is_empty() {
                    let detail = format!(
                        "{} of {:?}: awaits not {}",
                        key.1,
                        key.0,
                        missing.join(", ")
                    );
                    self.violate(line, Rule::Writers, || detail);
                }
            }
            // Live while its writer may still be awaited: within W of the
            // cursor, or retained.
            if self.header.retained.contains(&r.step.label) {
                self.live.insert(key.clone(), None);
            } else if self.cursor.saturating_sub(r.at) <= self.header.window {
                self.live_order.insert((r.at, key.clone()));
                self.live.insert(key.clone(), Some(r.at));
            } else {
                self.live.remove(&key);
            }
            let mine = |c: &&Capture| c.subject == key.0 && c.slot == key.1;
            let captured = r.capture.iter().any(|c| mine(&c));
            let secret = r.capture.iter().filter(mine).any(|c| c.secret);
            self.slots.insert(
                key,
                Slot {
                    writer: r.step.clone(),
                    readers: BTreeSet::new(),
                    captured,
                    secret,
                },
            );
        }
        self.report.peaks.captures = self.report.peaks.captures.max(self.live.len() as u64);
    }

    /// A message's position checked now; its stream's order, its predecessor
    /// and its gaps at the end, by stream ([`Pass::streams_end`]).
    fn stream(&mut self, line: u64, r: &Record) -> Result<(), LogError> {
        let Some(s) = stream_of(r) else {
            return Ok(());
        };
        if !(1..=i32::MAX as u32).contains(&s.position) {
            self.violate(line, Rule::Stream, || {
                format!("{} at {}: out of [1, 2³¹ − 1]", s.name, s.position)
            });
        }
        let key = serde_json::to_vec(&(&r.step.subject, &s.name))
            .map_err(|e| LogError::Encode(e.to_string()))?;
        let deps = predecessors(r).map(id_digest).collect::<Result<_, _>>()?;
        self.streams.push(StreamEvent {
            key: crate::runs::digest(&key),
            line,
            position: s.position,
            gapless: self.header.profile.gapless.contains(&s.name),
            step: id_digest(&r.step)?,
            deps,
        });
        self.hold()
    }

    /// An observation awaits its cause, or is its own (a watch begun on its
    /// own, its deadline from its own start); one of the bus tells its
    /// cause's fact from another's by an `Equals` on a value of the cause.
    fn observation(&mut self, line: u64, r: &Record) -> Result<(), LogError> {
        let Action::Observe(o) = &r.action else {
            return Ok(());
        };
        let cause = &o.cause;
        let awaited = r.after.iter().find_map(|d| match d {
            Dep::Step { step, on } if step == cause => Some(*on),
            _ => None,
        });
        if cause != &r.step && awaited.is_none() {
            self.violate(line, Rule::Cause, || {
                format!("the cause {cause:?} is not awaited")
            });
        }
        let Probe::Bus { key, .. } = &o.probe else {
            return Ok(());
        };
        // The key rendered of the cause, and nothing else deciding (decision
        // 25): known at the arm, which awaits the cause only sent.
        let of_cause = matches!(key, Value::Hole(Hole::Rendered {
            of: Of::Step(step), ..
        }) if step == cause);
        if !of_cause {
            self.violate(line, Rule::Fact, || {
                format!("the key is not rendered of the cause {cause:?}")
            });
        }
        if !o.until.is_empty() || !r.capture.is_empty() {
            self.violate(line, Rule::Fact, || {
                "an until or a capture beside the key".to_owned()
            });
        }
        // Armed at once after its cause is handed off: a fact read before is
        // held only for the arm's race (decision 25).
        if cause != &r.step {
            let planned = self.window.get(&id_digest(cause)?).map(|e| e.0);
            let (at, think) = (r.at, r.think);
            // Not awaited at all is the cause rule's.
            if let Some(on) = awaited
                && on != On::Sent
            {
                self.violate(line, Rule::Arm, || {
                    format!("the cause {cause:?} awaited {on:?}, not sent")
                });
            }
            if think != 0 {
                self.violate(line, Rule::Arm, || format!("{think} µs of think"));
            }
            if let Some(c) = planned
                && c.checked_add(1) != Some(at)
            {
                self.violate(line, Rule::Arm, || {
                    format!("planned at {at}, its cause at {c}: not one microsecond after")
                });
            }
        }
        Ok(())
    }

    /// A step that awaits a dependency only sent carries no measure and no
    /// expectation, unless it is an observation.
    fn sent_only(&mut self, line: u64, r: &Record) {
        if matches!(r.action, Action::Observe(_)) {
            return;
        }
        let sent = r.after.iter().any(|d| match d {
            Dep::Step { on, .. } | Dep::Each { on, .. } => *on == On::Sent,
        });
        if sent && !(r.measure.is_empty() && r.expect.is_empty()) {
            self.violate(line, Rule::Sent, || {
                "a step awaiting a dependency only sent carries a measure or an expectation"
                    .to_owned()
            });
        }
    }

    /// The larger buffer to disk while both hold more than the memory.
    fn hold(&mut self) -> Result<(), LogError> {
        if self.ids.held().saturating_add(self.streams.held()) <= self.memory {
            return Ok(());
        }
        if self.ids.held() >= self.streams.held() {
            self.ids.spill(self.disk)
        } else {
            self.streams.spill(self.disk)
        }
    }

    /// Each stream's messages in line order: positions rising, each awaiting
    /// the one before as expected, a gapless stream from 1 without a gap.
    fn streams_end(&mut self) -> Result<(), LogError> {
        let streams = std::mem::replace(
            &mut self.streams,
            Sorter::new("streams", Path::new(""), 2, None),
        );
        let disk = self.disk;
        let mut before: Option<StreamEvent> = None;
        streams.drain(disk, |e| {
            match &before {
                Some(p) if p.key == e.key => {
                    if e.position <= p.position {
                        self.violate(e.line, Rule::Stream, || {
                            format!(
                                "at {}: not above {}, on line {}",
                                e.position, p.position, p.line
                            )
                        });
                    }
                    if !e.deps.contains(&p.step) {
                        self.violate(e.line, Rule::Stream, || {
                            format!(
                                "the message before, on line {}, not awaited as expected",
                                p.line
                            )
                        });
                    }
                    if e.gapless && e.position != p.position.saturating_add(1) {
                        self.violate(e.line, Rule::Gap, || {
                            format!("at {} after {}, on line {}", e.position, p.position, p.line)
                        });
                    }
                }
                _ => {
                    if e.gapless && e.position != 1 {
                        self.violate(e.line, Rule::Gap, || format!("begins at {}", e.position));
                    }
                }
            }
            before = Some(e);
            Ok(())
        })
    }

    fn spans(&mut self, line: u64, r: &Record) {
        let mut found = Vec::new();
        for p in payloads(r) {
            let mut end = 0u64;
            for span in &p.holes {
                let (start, stop) = (
                    u64::from(span.offset),
                    u64::from(span.offset).saturating_add(u64::from(span.len)),
                );
                if start < end {
                    found.push(format!("{}: overlaps the span before", span.field));
                }
                if stop > p.bytes.len() as u64 {
                    found.push(format!(
                        "{}: past the payload's {} bytes",
                        span.field,
                        p.bytes.len()
                    ));
                }
                let fits = match span.form {
                    Form::JsonToken => p.codec == Codec::Json,
                    Form::Raw => p.codec != Codec::Json,
                };
                if !fits {
                    found.push(format!(
                        "{}: a {:?} span in a {:?} payload",
                        span.field, span.form, p.codec
                    ));
                }
                if let Err(e) = self.host.span(p, span) {
                    found.push(format!("{}: {e}", span.field));
                }
                // A raw span is of a fixed length; a captured value is not
                // (ADR-0054 decision 15).
                if span.form == Form::Raw && matches!(span.hole, Hole::Captured { .. }) {
                    found.push(format!("{}: a captured value in a raw span", span.field));
                }
                end = end.max(stop);
            }
        }
        for detail in found {
            self.violate(line, Rule::Span, || detail);
        }
    }

    fn profile(&mut self, line: u64, r: &Record) {
        let profile = &self.header.profile;
        let mut found = Vec::new();
        for h in holes(r) {
            match h {
                Hole::Rendered {
                    of: Of::Subject(s),
                    role,
                    ..
                } if role == "id" && !profile.rendered.contains(&s.kind) => {
                    found.push(format!(
                        "an id rendered for {:?}, which the stand does not render",
                        s.kind
                    ));
                }
                Hole::Captured { subject, slot, .. }
                    if slot == "id" && !profile.captured.contains(&subject.kind) =>
                {
                    found.push(format!(
                        "an id captured for {:?}, which the stand does not capture",
                        subject.kind
                    ));
                }
                _ => {}
            }
        }
        for detail in found {
            self.violate(line, Rule::Profile, || detail);
        }
    }

    /// Every REST call's request can be built from its plan, and its plain
    /// values take text (ADR-0054 decision 15).
    fn frame(&mut self, line: u64, r: &Record) {
        let mut found = Vec::new();
        let correlation = &self.header.profile.correlation;
        for rest in calls(r) {
            if let Some(op) = self.header.operations.iter().find(|o| o.name == rest.op)
                && let Err(e) = crate::request::check(op, rest, correlation)
            {
                found.push(format!("{}: {e}", op.name));
            }
            let plain = rest
                .path
                .iter()
                .chain(rest.query.iter().map(|f| &f.value))
                .chain(rest.headers.iter().map(|f| &f.value));
            for v in plain {
                if let Value::Hole(Hole::Rendered {
                    rendering: Rendering::UuidBytes | Rendering::Secret32,
                    ..
                }) = v
                {
                    found.push(format!("{}: bytes where a text is needed", rest.op));
                }
            }
        }
        for detail in found {
            self.violate(line, Rule::Frame, || detail);
        }
    }

    /// Every predicate of `expect` and `until` can be judged (ADR-0054
    /// decision 15).
    fn predicates(&mut self, line: u64, r: &Record) {
        let mut found = Vec::new();
        let bodies = r.expect.iter().flat_map(|o| match o {
            Outcome::Response { body, .. } => body.as_slice(),
            Outcome::Delivered | Outcome::Observed => &[],
        });
        let until = match &r.action {
            Action::Observe(o) => o.until.as_slice(),
            _ => &[],
        };
        // A capture's pointer as a predicate's: one the reader cannot follow
        // would take nothing, silently (K2b-7e-4b-2).
        for c in &r.capture {
            if let Source::Json(pointer) = &c.source
                && crate::json::tokens(pointer).is_err()
            {
                found.push(format!(
                    "the capture's pointer {pointer:?} is not RFC 6901's"
                ));
            }
        }
        for p in bodies.chain(until) {
            if crate::json::tokens(&p.pointer).is_err() {
                found.push(format!("the pointer {:?} is not RFC 6901's", p.pointer));
            }
            match &p.test {
                Test::Exists => {}
                Test::Equals(v) | Test::Contains(v) => match v {
                    // Its tree is parsed every judgement (ADR-0054 decision
                    // 23, K2b-7e-4b-4): at most what a use carries.
                    Value::Literal(s) if s.len() > crate::answer::TAKEN => {
                        found.push(format!(
                            "{}: a literal past {} bytes",
                            p.pointer,
                            crate::answer::TAKEN
                        ));
                    }
                    Value::Literal(s) if crate::json::check(s.as_bytes()).is_err() => {
                        found.push(format!("{}: a literal that is not JSON text", p.pointer));
                    }
                    Value::Hole(Hole::Rendered {
                        rendering: Rendering::UuidBytes | Rendering::Secret32,
                        ..
                    }) => found.push(format!("{}: bytes where a value is needed", p.pointer)),
                    _ => {}
                },
            }
        }
        for detail in found {
            self.violate(line, Rule::Predicate, || detail);
        }
    }

    /// An expectation fits its action, and only a step awaiting a dependency
    /// only sent expects nothing (ADR-0054 decision 15).
    fn expectations(&mut self, line: u64, r: &Record) {
        let fits = |o: &Outcome| {
            matches!(
                (&r.action, o),
                (Action::Rest(_), Outcome::Response { .. })
                    | (Action::Bus(_), Outcome::Delivered)
                    | (Action::Observe(_), Outcome::Observed)
            )
        };
        let sent = r.after.iter().any(|d| match d {
            Dep::Step { on, .. } | Dep::Each { on, .. } => *on == On::Sent,
        });
        let mut found = Vec::new();
        if r.expect.iter().any(|o| !fits(o)) {
            found.push(match &r.action {
                Action::Host(_) => "a host call expects nothing: its port judges it",
                _ => "an expectation its action cannot have",
            });
        }
        if r.expect.is_empty() {
            match &r.action {
                Action::Observe(_) => found.push("an observation expects its effect observed"),
                Action::Rest(_) | Action::Bus(_) if !sent => {
                    found.push("no expectation of a step that asserts its answer")
                }
                _ => {}
            }
        }
        for detail in found {
            self.violate(line, Rule::Expect, || detail.to_owned());
        }
    }

    /// No secret in what proxies log: a request's target, a message's key
    /// (ADR-0054 decision 15). Read before the step's own writes.
    fn secrets(&mut self, line: u64, r: &Record) {
        let secret = |h: &Hole| match h {
            Hole::Rendered {
                rendering: Rendering::Secret32,
                ..
            } => true,
            Hole::Captured { subject, slot, .. } => self
                .slots
                .get(&(subject.clone(), slot.clone()))
                .is_some_and(|s| s.secret),
            _ => false,
        };
        let mut logged: Vec<&Value> = Vec::new();
        for rest in calls(r) {
            logged.extend(rest.path.iter());
            logged.extend(rest.query.iter().map(|f| &f.value));
        }
        match &r.action {
            Action::Bus(b) => logged.push(&b.key),
            Action::Observe(Observe {
                probe: Probe::Bus { key, .. },
                ..
            }) => logged.push(key),
            _ => {}
        }
        let found = logged
            .into_iter()
            .filter(|v| matches!(v, Value::Hole(h) if secret(h)))
            .count();
        for _ in 0..found {
            self.violate(line, Rule::Secret, || {
                "a secret in a request's target or a message's key".to_owned()
            });
        }
    }

    fn operations(&mut self, line: u64, r: &Record) {
        let mut found = Vec::new();
        for rest in calls(r) {
            // Sent from a source the profile has (ADR-0054 decision 18): the
            // shell runs one per source, and has no other.
            let sources = self.header.profile.sources;
            if rest.source >= sources {
                found.push(format!(
                    "{}: from source {}, past the profile's {sources}",
                    rest.op, rest.source
                ));
            }
            match self.header.operations.iter().find(|o| o.name == rest.op) {
                None => found.push(format!("{:?} is not in the operations table", rest.op)),
                // A repeat that answers the first attempt's outcome cannot send
                // a value its first attempt rewrote (ADR-0054 decision 15).
                Some(op) if op.safety == Safety::Idempotent => {
                    for h in holes(r) {
                        if let Hole::Captured { subject, slot, .. } = h
                            && *subject == r.step.subject
                            && op.writes.contains(slot)
                        {
                            found.push(format!(
                                "{}: idempotent, but it sends {slot}, which its own first attempt rewrites",
                                op.name
                            ));
                        }
                    }
                }
                Some(_) => {}
            }
        }
        // The channels a run readies its producer and positions its reader
        // on are derived here, as places in the header's table (ADR-0055
        // decision 3): a name outside it is a violation, never a set's member.
        let channel = match &r.action {
            Action::Bus(b) => Some((&b.channel, true)),
            Action::Observe(Observe {
                probe: Probe::Bus { channel, .. },
                ..
            }) => Some((channel, false)),
            _ => None,
        };
        if let Some((c, published)) = channel {
            match self.header.channels.iter().position(|t| &t.name == c) {
                None => found.push(format!("channel {c:?} is not in the channels table")),
                Some(i) => {
                    let set = if published {
                        &mut self.report.peaks.published
                    } else {
                        &mut self.report.peaks.observed
                    };
                    let i = u32::try_from(i).unwrap_or(u32::MAX);
                    if let Err(at) = set.binary_search(&i) {
                        set.insert(at, i);
                    }
                    if published && self.header.channels[i as usize].publish.is_none() {
                        found.push(format!("a publish to {c:?}, which has no publish bound"));
                    }
                }
            }
        }
        if let Action::Host(h) = &r.action
            && !self.header.calls.iter().any(|t| t.name == h.op)
        {
            found.push(format!("host call {:?} is not in the calls table", h.op));
        }
        if let Action::Observe(Observe {
            probe: Probe::Rest(poll),
            timeout,
            ..
        }) = &r.action
        {
            // Polls at 0, every, … up to the timeout: ⌊timeout / every⌋ + 1;
            // a probe of the bus polls nothing (ADR-0055 decision 1).
            match timeout.checked_div(poll.every) {
                Some(n) if n < MAX_POLLS => {
                    self.report.peaks.polls =
                        self.report.peaks.polls.saturating_add(n.saturating_add(1));
                }
                Some(n) => {
                    found.push(format!(
                        "an observation implying {} polls",
                        n.saturating_add(1)
                    ));
                    self.report.peaks.polls = self.report.peaks.polls.saturating_add(1);
                }
                None => {
                    found.push("an observation polling every 0".to_owned());
                    self.report.peaks.polls = self.report.peaks.polls.saturating_add(1);
                }
            }
        }
        for detail in found {
            self.violate(line, Rule::Operation, || detail);
        }
    }

    /// The steps planned more than `W` behind the cursor dropped, and the
    /// captures their writers made: no later step may depend on them, the
    /// cursor never going back. A step id kept again later stays.
    fn evict(&mut self) {
        let (w, c) = (self.header.window, self.cursor);
        let tau = c.saturating_sub(self.header.read_ahead);
        let (beyond, kept) = (&mut self.beyond, &mut self.kept_sum);
        // What the window lets go a machine may still hold (K1e-2).
        self.window.read(c, |h| {
            if h.hold >= tau {
                beyond.push(Reverse((h.hold, h.kept)));
            } else {
                *kept = kept.less(h.kept);
            }
        });
        while let Some((written, _)) = self.live_order.first() {
            if c.saturating_sub(*written) <= w {
                break;
            }
            if let Some((written, key)) = self.live_order.pop_first()
                && self.live.get(&key) == Some(&Some(written))
            {
                self.live.remove(&key);
            }
        }
    }

    /// The step, kept for later dependencies by its id's digest, with its
    /// worst schedule (ADR-0054 K1e-2); the barrier counts; the plan's bound
    /// at its read.
    fn keep(
        &mut self,
        line: u64,
        r: &Record,
        digest: [u8; 16],
        ready: u64,
    ) -> Result<(), LogError> {
        let tau = self.cursor.saturating_sub(self.header.read_ahead);
        // Its latest release, and its latest end: at its deadline, or at its
        // release if that is past it (decision 7).
        let intended = crate::plan::intended(r.at, ready, r.think);
        let timeout = crate::plan::timeout(&self.header, &r.action);
        let start = match crate::plan::cause(r) {
            Some(cause) => self
                .window
                .get(&id_digest(cause)?)
                .map_or(intended, |e| e.1.intended),
            None => intended,
        };
        let end = intended.max(start.saturating_add(timeout));
        // The steps it pins are held until its release is decided.
        for pinned in crate::plan::pins(r) {
            if let Some(h) = self.window.get_mut(&id_digest(pinned)?) {
                h.hold = h.hold.max(intended);
            }
        }
        // Every prefix of its key passes it once every member up to it ended.
        let s = &r.step;
        let key = crate::plan::member_key(s);
        if !self.barriers.contains_key(&key) {
            let bytes = key
                .0
                .len()
                .saturating_add(key.1.len())
                .saturating_add(key.2.len());
            let p = &mut self.report.peaks;
            p.barrier_bytes = p
                .barrier_bytes
                .saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX));
        }
        let b = self.barriers.entry(key).or_insert((0, 0, 0));
        let hold = end.max(b.2);
        *b = (b.0.saturating_add(1), b.1.max(r.at), b.2.max(end));
        let retained = self.header.retained.contains(&r.step.label);
        // Its shape, what it keeps once ended, the source whose socket it
        // takes (decision 22).
        let shape = shape::shape(r);
        let socket = crate::plan::socket(r);
        let kept = Kept::of(&shape);
        self.report.peaks.record = self.report.peaks.record.most(shape);
        if let Some(o) = &self.progress {
            o.0.shape(line, &shape, socket);
        }
        self.kept_sum = self.kept_sum.plus(kept);
        let (beyond, kept_sum) = (&mut self.beyond, &mut self.kept_sum);
        self.window.keep(
            digest,
            r.at,
            retained,
            Held {
                intended,
                end,
                hold,
                kept,
            },
            |h| {
                if h.hold >= tau {
                    beyond.push(Reverse((h.hold, h.kept)));
                } else {
                    *kept_sum = kept_sum.less(h.kept);
                }
            },
        );
        self.pending_sum = self.pending_sum.plus(shape);
        self.late_sum = self.late_sum.plus(shape);
        if let Some(s) = socket.and_then(|s| usize::try_from(s).ok()) {
            if self.sockets.len() <= s {
                self.sockets.resize(s.saturating_add(1), 0);
            }
            if let Some(n) = self.sockets.get_mut(s) {
                *n = n.saturating_add(1);
            }
        }
        self.ends.push(Reverse(Ending {
            end,
            line,
            shape,
            socket,
        }));
        while self.beyond.peek().is_some_and(|Reverse(h)| h.0 < tau) {
            if let Some(Reverse((_, k))) = self.beyond.pop() {
                self.kept_sum = self.kept_sum.less(k);
            }
        }
        // Past its end it is pending no more; a jitter past it, late no more.
        let late_tau = tau.saturating_sub(self.header.profile.jitter);
        while self.ends.peek().is_some_and(|Reverse(e)| e.end < tau) {
            if let Some(Reverse(e)) = self.ends.pop() {
                self.pending_sum = self.pending_sum.less(e.shape);
                if let Some(n) = e
                    .socket
                    .and_then(|s| usize::try_from(s).ok())
                    .and_then(|s| self.sockets.get_mut(s))
                {
                    *n = n.saturating_sub(1);
                }
                self.late.push(Reverse(e));
            }
        }
        while self.late.peek().is_some_and(|Reverse(e)| e.end < late_tau) {
            if let Some(Reverse(e)) = self.late.pop() {
                self.late_sum = self.late_sum.less(e.shape);
            }
        }
        let p = &mut self.report.peaks;
        let window = self.window.len() as u64;
        p.completions = p.completions.max(window);
        let held = window.saturating_add(self.beyond.len() as u64);
        let pending = self.ends.len() as u64;
        p.held = p.held.max(held);
        p.pending = p.pending.max(pending);
        p.late = p.late.max(pending.saturating_add(self.late.len() as u64));
        p.pending_shape = p.pending_shape.most(self.pending_sum);
        p.late_shape = p.late_shape.most(self.late_sum);
        p.kept = p.kept.most(self.kept_sum);
        if p.sockets.len() < self.sockets.len() {
            p.sockets.resize(self.sockets.len(), 0);
        }
        for (peak, now) in p.sockets.iter_mut().zip(&self.sockets) {
            *peak = (*peak).max(*now);
        }
        p.horizon = p.horizon.max(end);
        p.barriers = p.barriers.max(self.barriers.len() as u64);
        if let Some(o) = &self.progress {
            o.0.bound(line, intended, end, held, pending);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Report, LogError> {
        // The polls still due arrive before deviations are judged.
        self.drain(u64::MAX);
        // The hot parts go before the runs are read back: their memory reads.
        self.window = crate::window::Window::new(self.header.window);
        self.barriers = BTreeMap::new();
        self.beyond = BinaryHeap::new();
        self.ends = BinaryHeap::new();
        self.late = BinaryHeap::new();
        self.slots = BTreeMap::new();
        self.live = BTreeMap::new();
        self.live_order = BTreeSet::new();
        self.buckets = BTreeMap::new();
        self.streams_end()?;
        let ids = std::mem::replace(&mut self.ids, Sorter::new("ids", Path::new(""), 2, None));
        let disk = self.disk;
        // The digest in hand, and the first line its id was seen on.
        let mut seen: Option<([u8; 16], Option<u64>)> = None;
        ids.drain(disk, |e| {
            let first = match seen {
                Some((d, first)) if d == e.digest => first,
                _ => None,
            };
            if e.query {
                if !first.is_some_and(|l| l < e.line) {
                    self.violate(e.line, Rule::Measure, || {
                        "a measure from no step planned on an earlier line".to_owned()
                    });
                }
                seen = Some((e.digest, first));
            } else {
                if first.is_some() {
                    self.violate(e.line, Rule::Duplicate, || {
                        "a step id an earlier line has".to_owned()
                    });
                }
                seen = Some((e.digest, first.or(Some(e.line))));
            }
            Ok(())
        })?;
        let unused: Vec<(u64, Rule)> = self
            .deviations
            .iter()
            .filter(|(_, (_, used))| !used)
            .map(|(line, (rule, _))| (*line, *rule))
            .collect();
        for (line, rule) in unused {
            self.violate(line, Rule::Deviation, || {
                format!("declared against {rule}, which the line keeps")
            });
        }
        self.report.violations = std::mem::take(&mut self.least).into_sorted_vec();
        Ok(self.report)
    }
}

/// Validates a log: framing by the reader, every other rule collected.
pub fn validate<R: BufRead>(
    reader: Reader<R>,
    host: &impl Host,
    limits: &Limits,
) -> Result<Report, LogError> {
    validate_on(reader, host, limits, &LocalDisk)
}

/// [`validate`] on a given machine: its filesystems and open-file limit.
pub fn validate_on<R: BufRead>(
    reader: Reader<R>,
    host: &impl Host,
    limits: &Limits,
    disk: &dyn Disk,
) -> Result<Report, LogError> {
    fs::create_dir_all(&limits.spill)?;
    if !limits.memory_spill && disk.in_memory(&limits.spill)? {
        return Err(LogError::Io(std::io::Error::other(format!(
            "{} is in memory: a spill there is refused unless allowed",
            limits.spill.display()
        ))));
    }
    let fan_in = fan_in(limits, disk)?;
    // The pass's own directory for its runs, removed on every exit below.
    let dir = SpillDir::new(&limits.spill)?;
    let mut pass = Pass {
        host,
        disk,
        memory: limits.memory.max(1),
        hot: limits.hot,
        header: reader.header().clone(),
        kept: limits.kept,
        report: Report::default(),
        previous: None,
        window: crate::window::Window::new(reader.header().window),
        barriers: BTreeMap::new(),
        beyond: BinaryHeap::new(),
        ends: BinaryHeap::new(),
        late: BinaryHeap::new(),
        pending_sum: Shape::default(),
        late_sum: Shape::default(),
        kept_sum: Kept::default(),
        sockets: Vec::new(),
        progress: limits.progress.clone(),
        slots: BTreeMap::new(),
        live: BTreeMap::new(),
        live_order: BTreeSet::new(),
        least: BinaryHeap::new(),
        streams: Sorter::new("streams", dir.path(), fan_in, limits.progress.clone()),
        ids: Sorter::new("ids", dir.path(), fan_in, limits.progress.clone()),
        deviations: BTreeMap::new(),
        cursor: 0,
        refused: BTreeSet::new(),
        buckets: BTreeMap::new(),
        polls: BinaryHeap::new(),
    };
    pass.header();
    let mut line = 1u64;
    for record in reader {
        line = line.saturating_add(1);
        pass.record(line, &record?)?;
    }
    let report = pass.finish();
    drop(dir);
    report
}

/// Validates the log in `path`.
pub fn validate_file(path: &Path, host: &impl Host, limits: &Limits) -> Result<Report, LogError> {
    validate(crate::log::open_file(path)?, host, limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader that fails: an error reading a run is an error of the pass, not
    /// the run's end — a run cut short would hide its duplicates.
    struct Failing;

    impl Read for Failing {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("disk"))
        }
    }

    fn run<R: Read>(reader: R, left: u64) -> Counted<R> {
        Counted {
            reader,
            left,
            path: "ids.run".into(),
        }
    }

    /// A run holds exactly its count: an error reading it, a run cut short
    /// — at an event's boundary too, or inside a stream event's dependencies —
    /// or one going on past its count fail the pass, never hide a violation.
    #[test]
    fn a_run_holds_exactly_its_count() {
        use crate::runs::next;
        fn id<R: Read>(r: &mut Counted<R>) -> Result<Option<IdEvent>, LogError> {
            next(r)
        }
        assert!(id(&mut run(Failing, 1)).is_err());
        assert_eq!(id(&mut run(std::io::empty(), 0)).ok(), Some(None));
        assert!(id(&mut run(std::io::empty(), 1)).is_err());
        assert!(id(&mut run(&[0u8; 24][..], 1)).is_err());
        assert!(id(&mut run(&[0u8; 1][..], 0)).is_err());
        assert!(matches!(id(&mut run(&[0u8; 25][..], 1)), Ok(Some(_))));
        let event = StreamEvent {
            key: [1; 16],
            line: 7,
            position: 3,
            gapless: true,
            step: [2; 16],
            deps: vec![[3; 16], [4; 16]],
        };
        let mut bytes = Vec::new();
        event.write(&mut bytes).unwrap();
        assert_eq!(bytes.len(), event.size());
        let stream = |b: &[u8], left| next::<StreamEvent, _>(&mut run(b, left));
        assert_eq!(stream(&bytes, 1).ok(), Some(Some(event.clone())));
        for cut in 0..bytes.len() {
            assert!(stream(&bytes[..cut], 1).is_err(), "cut at {cut}");
        }
    }
}
