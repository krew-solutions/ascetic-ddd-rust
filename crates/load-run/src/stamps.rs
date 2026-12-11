//! The frontier's lock and the attempts that push through it (ADR-0047
//! decision 16).
//!
//! Every input an attempt reports is a read of the clock and a push into the
//! [`Frontier`] under one lock: pushes arrive in the order of their stamps, and
//! the machine's drains, taken under the same lock, never release an input
//! below one still to come. A push below what was released, an attempt dropped
//! unended, a poisoned lock — each is a harness fault, raised here and taken by
//! the machine's loop, never the system's Unknown.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::record::Record;
use ascetic_ddd_scheduler::fits::VALUE;
use ascetic_ddd_scheduler::frontier::{Below, Frontier, Hold, Left};
use ascetic_ddd_scheduler::journal::{Code, FaultClass};
use ascetic_ddd_scheduler::machine::{
    self, Captured, Found, Judgement, Line, Refusal, Seen, Unsent,
};
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinHandle};

use crate::clock::Clock;
use crate::io::Probe;

/// A harness fault: the shell, not the system under test, failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Harness {
    /// An input stamped below what the frontier released.
    Below(Below),
    /// An attempt's handle dropped before it ended: a carrier that panicked
    /// or forgot it.
    Dropped {
        /// Its step's line.
        line: Line,
        /// Which attempt.
        attempt: u32,
    },
    /// A lock poisoned by a panic while held.
    Poisoned,
    /// The loop found work due at an instant and made no progress on it.
    Stalled {
        /// The instant.
        at: u64,
    },
    /// A carrier could not carry an attempt: a frame, a route or a
    /// predicate the plan's checks should have refused.
    Carrier {
        /// Its step's line.
        line: Line,
        /// Which attempt.
        attempt: u32,
        /// What it could not do: a dotted name the carrier chooses, the only
        /// part journaled (decision 18).
        cannot: &'static str,
        /// Why, for the caller only: it may hold a host's text — a route's
        /// reason, a decorator's error — never the journal's.
        detail: String,
    },
    /// Attempt handles alive past the steps not ended and a margin: a source
    /// that cannot keep up, its tasks outliving their steps (decision 18).
    Saturated {
        /// Attempt handles alive.
        alive: usize,
    },
    /// An answer judged for the route timeout and still not ended (ADR-0047
    /// decision 17): a carrier stuck, never an OS slice.
    Held {
        /// Its step's line.
        line: Line,
        /// Which attempt.
        attempt: u32,
        /// When it arrived.
        since: u64,
        /// When the loop gave up on it.
        at: u64,
    },
    /// A carrier failed at what it does of its own, no step's — a bus
    /// reader's decoding, its table's bound (ADR-0047 decision 25): journaled
    /// as a carrier's fault at line 0.
    Own {
        /// What it could not do: a dotted name the carrier chooses, the only
        /// part journaled.
        cannot: &'static str,
        /// Why, for the caller only.
        detail: String,
    },
    /// An input taken stamped below one taken before it: the machine's
    /// clock would go back.
    Disordered {
        /// Its stamp.
        at: u64,
        /// The last taken.
        last: u64,
    },
}

impl fmt::Display for Harness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Harness::Below(b) => write!(f, "{b}"),
            Harness::Dropped { line, attempt } => {
                write!(f, "attempt {attempt} of line {line} dropped unended")
            }
            Harness::Poisoned => write!(f, "the frontier's lock poisoned"),
            Harness::Stalled { at } => write!(f, "no progress on what was due at {at} µs"),
            Harness::Carrier {
                line,
                attempt,
                cannot,
                detail,
            } => write!(f, "attempt {attempt} of line {line}: {cannot}: {detail}"),
            Harness::Saturated { alive } => {
                write!(f, "{alive} attempts alive, past the steps not ended")
            }
            Harness::Held {
                line,
                attempt,
                since,
                at,
            } => write!(
                f,
                "attempt {attempt} of line {line} judged since {since} µs, still at {at} µs"
            ),
            Harness::Own { cannot, detail } => write!(f, "the carrier's own: {cannot}: {detail}"),
            Harness::Disordered { at, last } => {
                write!(f, "an input stamped {at} µs taken after one at {last} µs")
            }
        }
    }
}

impl std::error::Error for Harness {}

impl Harness {
    /// Its class in the journal (decision 18): numbers and dotted names, no
    /// host text.
    pub fn class(&self) -> FaultClass {
        match self {
            Harness::Below(b) => FaultClass::Below {
                stamp: b.at,
                released: b.released,
            },
            Harness::Dropped { line, attempt } => FaultClass::Dropped {
                line: *line,
                attempt: *attempt,
            },
            Harness::Poisoned => FaultClass::Poisoned,
            Harness::Stalled { .. } => FaultClass::Stalled,
            Harness::Carrier {
                line,
                attempt,
                cannot,
                ..
            } => FaultClass::Carrier {
                line: *line,
                attempt: *attempt,
                cannot: Code::from(&ascetic_ddd_scheduler::machine::Code::of(cannot)),
            },
            Harness::Saturated { alive } => FaultClass::Saturated {
                alive: u64::try_from(*alive).unwrap_or(u64::MAX),
            },
            Harness::Held {
                line,
                attempt,
                since,
                ..
            } => FaultClass::Held {
                line: *line,
                attempt: *attempt,
                since: *since,
            },
            // Line 0: no step's (ADR-0047 decision 25).
            Harness::Own { cannot, .. } => FaultClass::Carrier {
                line: 0,
                attempt: 0,
                cannot: Code::from(&ascetic_ddd_scheduler::machine::Code::of(cannot)),
            },
            Harness::Disordered { at, last } => FaultClass::Disordered {
                stamp: *at,
                last: *last,
            },
        }
    }
}

/// What a carrier is given at T0 (ADR-0047 decision 25): the run's clock, and
/// where it raises a fault of its own, no step's — a bus reader's.
pub struct Started<C> {
    stamps: Arc<Stamps<C>>,
}

impl<C: Clock> Started<C> {
    pub(crate) fn new(stamps: Arc<Stamps<C>>) -> Started<C> {
        Started { stamps }
    }

    /// The run's clock: microseconds since T0.
    pub fn clock(&self) -> &C {
        self.stamps.clock()
    }

    /// A fault of the carrier's own: the run stops on it, invalid; `cannot`
    /// a dotted name the journal holds, `detail` the caller's only.
    pub fn fault(&self, cannot: &'static str, detail: String) {
        self.stamps.fault(Harness::Own { cannot, detail });
    }
}

impl<C> fmt::Debug for Started<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Started")
    }
}

pub(crate) struct State {
    pub(crate) frontier: Frontier,
    /// The first fault raised: read only with the count, by
    /// [`State::alive`].
    fault: Option<Harness>,
    /// Attempt handles alive: an attempt pushes its end before its handle
    /// goes, so none alive, read with the frontier, is none to come.
    alive: usize,
    /// The alive handles' deadlines, counted: the oldest outliving its
    /// deadline by the route timeout is a source saturated (decision 19).
    deadlines: BTreeMap<u64, usize>,
    /// The last instant the handles past their deadline were counted at:
    /// never lower (K2b-7e-2b-3e-3c).
    mark: u64,
    /// The alive handles whose deadline is before `mark`: kept by the three
    /// events that change it — a handle entering, one leaving, the mark
    /// moving —, never summed again.
    past: u64,
}

impl State {
    /// Raises `fault`: the first one stands.
    pub(crate) fn raise(&mut self, fault: Harness) {
        self.fault.get_or_insert(fault);
    }

    /// The first fault raised.
    pub(crate) fn raised(&self) -> Option<&Harness> {
        self.fault.as_ref()
    }

    /// The alive handles past their deadline at `now` — a deadline before it
    /// —, counted inside the lock the turn already holds (ADR-0047 decision
    /// 22, K2b-7e-2b-3e): the samples' `past_deadline`, not admission's
    /// `late`. Only the deadlines crossed since the last count are summed
    /// (K2b-7e-2b-3e-3c: a sum of them all cost 225 µs a turn at an egress
    /// address's ports): a turn's cost grows with the time since the last
    /// one, never with the handles alive. An instant at or below the mark
    /// moves nothing and counts at the mark.
    pub(crate) fn past_at(&mut self, now: u64) -> u64 {
        if now > self.mark {
            let crossed = self
                .deadlines
                .range(self.mark..now)
                .map(|(_, n)| u64::try_from(*n).unwrap_or(u64::MAX))
                .fold(0, u64::saturating_add);
            self.past = self.past.saturating_add(crossed);
            self.mark = now;
        }
        debug_assert!(
            self.past <= u64::try_from(self.alive).unwrap_or(u64::MAX),
            "past their deadline {} of {} alive",
            self.past,
            self.alive
        );
        self.past
    }

    /// The same, summed whole: the count's definition, its tests' oracle.
    #[cfg(test)]
    pub(crate) fn past(&self, now: u64) -> u64 {
        self.deadlines
            .range(..now)
            .map(|(_, n)| u64::try_from(*n).unwrap_or(u64::MAX))
            .fold(0, u64::saturating_add)
    }

    /// The fault raised, or else how many attempt handles are alive and the
    /// earliest deadline among them: the count is never read without the
    /// fault (decision 18).
    pub(crate) fn alive(&self) -> Result<(usize, Option<u64>), Harness> {
        match &self.fault {
            Some(f) => Err(f.clone()),
            None => Ok((self.alive, self.deadlines.keys().next().copied())),
        }
    }

    fn enter(&mut self, deadline: u64) {
        self.alive = self.alive.saturating_add(1);
        let n = self.deadlines.entry(deadline).or_insert(0);
        *n = n.saturating_add(1);
        // Entered already past the mark: a censored attempt's handle.
        if deadline < self.mark {
            self.past = self.past.saturating_add(1);
        }
    }

    /// An attempt's handle gone, raising its fault if it went unended, in one
    /// critical section with the count: none alive is never read without it
    /// (decision 18).
    fn leave(&mut self, deadline: u64, fault: Option<Harness>) {
        if let Some(f) = fault {
            self.raise(f);
        }
        self.alive = self.alive.saturating_sub(1);
        if let Some(n) = self.deadlines.get_mut(&deadline) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.deadlines.remove(&deadline);
            }
            if deadline < self.mark {
                self.past = self.past.saturating_sub(1);
            }
        }
    }
}

/// Where a send path stands (decision 18): off; on its attempt's task, from
/// `handed`; on its connection's task, from `connected`.
const OFF: u8 = 0;
const ATTEMPT: u8 = 1;
const CONNECTION: u8 = 2;

/// A send path's lag (decision 18): the scheduling lag of its wakes, summed
/// over the polls of the task that carries it — each from the later of the
/// task's last pending and the path's start on that task, at most since its
/// thread's last park that blocked. Its windows are disjoint inside
/// `[handed, Sent]`.
#[derive(Debug, Default)]
pub(crate) struct Path {
    on: AtomicU8,
    start: AtomicU64,
    lag: AtomicU64,
    /// Its task's current poll (decision 19): when it began, the window's
    /// start, and the lag it counted — a timer due within the window adds
    /// what the bound did not count.
    poll_at: AtomicU64,
    poll_since: AtomicU64,
    poll_counted: AtomicU64,
    /// The frontier pushed its `Sent` (decision 19): a censor of it is the
    /// stand's to answer for, no report owed.
    sent: AtomicBool,
}

impl Path {
    /// Moved to `on` at `at`: where it was.
    fn move_to(&self, on: u8, at: u64) -> u8 {
        self.start.store(at, Ordering::SeqCst);
        self.on.swap(on, Ordering::SeqCst)
    }

    /// Its lag so far, in microseconds.
    pub(crate) fn lag(&self) -> u64 {
        self.lag.load(Ordering::SeqCst)
    }

    /// A poll at `p` of the task `on`, pending since `w`, its thread idle
    /// since `u`.
    fn polled(&self, on: u8, p: u64, w: u64, u: u64) {
        if self.on.load(Ordering::SeqCst) == on {
            let since = w.max(self.start.load(Ordering::SeqCst));
            let lag = p.saturating_sub(since).min(p.saturating_sub(u));
            self.poll_at.store(p, Ordering::SeqCst);
            self.poll_since.store(since, Ordering::SeqCst);
            self.poll_counted.store(lag, Ordering::SeqCst);
            self.lag.fetch_add(lag, Ordering::SeqCst);
        }
    }

    /// A timer its attempt's task registered, due at `due`, found ready or
    /// dropped in the task's poll (decision 19): the task was runnable from
    /// it at the latest, so the poll's lag is at least `p − due` within its
    /// window — exact where the bound by the last blocked park is not (a
    /// whole process stalled ends in a park that blocked).
    fn woken(&self, due: u64) {
        if self.on.load(Ordering::SeqCst) != ATTEMPT {
            return;
        }
        let p = self.poll_at.load(Ordering::SeqCst);
        let since = self
            .poll_since
            .load(Ordering::SeqCst)
            .max(self.start.load(Ordering::SeqCst));
        let timer = p.saturating_sub(due.max(since));
        let counted = self.poll_counted.load(Ordering::SeqCst);
        if timer > counted {
            self.lag
                .fetch_add(timer.saturating_sub(counted), Ordering::SeqCst);
            self.poll_counted.store(timer, Ordering::SeqCst);
        }
    }
}

/// A sleep of an attempt's task, its due noted on its path once it was
/// registered and is found ready or dropped (decision 19).
pub(crate) struct Due<'a, F> {
    sleep: Pin<Box<F>>,
    due: u64,
    path: &'a Path,
    pended: bool,
    done: bool,
}

impl<F: Future<Output = ()>> Future for Due<'_, F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        match this.sleep.as_mut().poll(cx) {
            Poll::Ready(()) => {
                this.done = true;
                if this.pended {
                    this.path.woken(this.due);
                }
                Poll::Ready(())
            }
            Poll::Pending => {
                this.pended = true;
                Poll::Pending
            }
        }
    }
}

impl<F> Drop for Due<'_, F> {
    fn drop(&mut self) {
        if self.pended && !self.done {
            self.path.woken(self.due);
        }
    }
}

/// What a task's polls feed.
pub(crate) enum Feeds {
    /// Nothing: a task of its own.
    Nothing,
    /// Its attempt's path, while on the attempt's task.
    Attempt(Arc<Path>),
    /// The path of whichever request its connection carries.
    Connection(Arc<Probe>),
}

/// A task timed at each poll (decision 18).
struct Timed<C, F> {
    clock: Arc<C>,
    feeds: Feeds,
    /// Its last poll's end: pending since.
    pending: u64,
    task: Pin<Box<F>>,
}

impl<C: Clock, F: Future<Output = ()>> Future for Timed<C, F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let p = this.clock.now();
        let u = this.clock.idle_since();
        match &this.feeds {
            Feeds::Nothing => {}
            Feeds::Attempt(path) => path.polled(ATTEMPT, p, this.pending, u),
            Feeds::Connection(probe) => {
                if let Some(path) = probe.path() {
                    path.polled(CONNECTION, p, this.pending, u);
                }
            }
        }
        let done = this.task.as_mut().poll(cx);
        this.pending = this.clock.now();
        done
    }
}

/// Runs `f` on `on`'s thread and gives its value: a measurement before T0
/// (decision 18), no run's task; none if its runtime failed it.
pub(crate) async fn on_source<T, F>(on: &tokio::runtime::Handle, f: F) -> Option<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    on.spawn(async move { f() }).await.ok()
}

/// Runs `task` on `on`'s runtime before T0 (decision 20): a probe, no run's
/// task; its handle, to await or abort.
pub(crate) fn on_source_task<T, F>(on: &tokio::runtime::Handle, task: F) -> JoinHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    on.spawn(task)
}

/// Every task the shell spawns for a run, so that a stop aborts them all, and
/// a run dropped with them (decision 18). A task lets go of its own handle as
/// its future ends or is dropped (decision 22): a finished task's cell is
/// freed at once, not kept until the list is next reaped.
#[derive(Default)]
pub(crate) struct Tasks {
    inner: Mutex<Registry>,
}

#[derive(Default)]
struct Registry {
    next: u64,
    live: BTreeMap<u64, AbortHandle>,
    /// Keys whose task ended before its handle was kept.
    gone: std::collections::BTreeSet<u64>,
}

/// Held by a task's future: its key let go when the future ends or is
/// dropped.
struct Reap {
    tasks: Arc<Tasks>,
    key: u64,
}

impl Drop for Reap {
    fn drop(&mut self) {
        let mut r = self.tasks.lock();
        if r.live.remove(&self.key).is_none() {
            r.gone.insert(self.key);
        }
    }
}

impl Tasks {
    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A key for a task about to be spawned.
    fn key(&self) -> u64 {
        let mut r = self.lock();
        r.next = r.next.wrapping_add(1);
        r.next
    }

    /// The task's handle, kept unless the task already ended.
    fn keep(&self, key: u64, h: AbortHandle) {
        let mut r = self.lock();
        if !r.gone.remove(&key) {
            r.live.insert(key, h);
        }
    }

    /// Aborts every task still running.
    pub(crate) fn abort(&self) {
        for h in self.lock().live.values() {
            h.abort();
        }
    }

    /// Tasks not finished.
    pub(crate) fn running(&self) -> usize {
        self.lock()
            .live
            .values()
            .filter(|h| !h.is_finished())
            .count()
    }

    /// Handles kept: the tasks not yet ended.
    #[cfg(test)]
    pub(crate) fn kept(&self) -> usize {
        self.lock().live.len()
    }
}

/// The frontier under its lock, the clock it stamps by, and the machine's
/// signal.
pub(crate) struct Stamps<C> {
    clock: Arc<C>,
    /// The run's namespace, its gates' (decision 20).
    namespace: Namespace,
    state: Mutex<State>,
    notify: Notify,
    tasks: Arc<Tasks>,
}

impl<C: Clock> Stamps<C> {
    pub(crate) fn new(clock: Arc<C>, namespace: Namespace) -> Stamps<C> {
        Stamps {
            clock,
            namespace,
            state: Mutex::new(State {
                frontier: Frontier::new(),
                fault: None,
                alive: 0,
                deadlines: BTreeMap::new(),
                mark: 0,
                past: 0,
            }),
            notify: Notify::new(),
            tasks: Arc::new(Tasks::default()),
        }
    }

    pub(crate) fn clock(&self) -> &C {
        &self.clock
    }

    /// The state, the clock read under its lock. A poisoned lock raises its
    /// fault and still yields the state, for the machine to stop on.
    pub(crate) fn lock(&self) -> (MutexGuard<'_, State>, u64) {
        let g = match self.state.lock() {
            Ok(g) => g,
            Err(p) => {
                let mut g = p.into_inner();
                g.raise(Harness::Poisoned);
                g
            }
        };
        // The clock read under the lock: every push is in stamp order.
        let now = self.clock.now();
        (g, now)
    }

    /// Raises a fault (the first one stands) and wakes the machine.
    pub(crate) fn fault(&self, fault: Harness) {
        self.lock().0.raise(fault);
        self.notify.notify_one();
    }

    /// The fault raised, if any.
    pub(crate) fn raised(&self) -> Option<Harness> {
        self.lock().0.raised().cloned()
    }

    /// The run's tasks.
    pub(crate) fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// Spawns `task` on `on`, timed at each poll for what it `feeds`, kept
    /// for the stop to abort: the one place the shell spawns a task.
    pub(crate) fn spawn_on<F>(
        &self,
        on: &tokio::runtime::Handle,
        feeds: Feeds,
        task: F,
    ) -> AbortHandle
    where
        C: Clock,
        F: Future<Output = ()> + Send + 'static,
    {
        let key = self.tasks.key();
        let reap = Reap {
            tasks: self.tasks.clone(),
            key,
        };
        let timed = Timed {
            clock: self.clock.clone(),
            feeds,
            pending: self.clock.now(),
            task: Box::pin(async move {
                let _reap = reap;
                task.await;
            }),
        };
        let handle = on.spawn(timed).abort_handle();
        self.tasks.keep(key, handle.clone());
        handle
    }

    pub(crate) fn notify(&self) {
        self.notify.notify_one();
    }

    pub(crate) async fn notified(&self) {
        self.notify.notified().await;
    }

    fn push(&self, f: impl FnOnce(&mut Frontier, u64) -> Result<(), Below>) {
        let below = {
            let (mut g, now) = self.lock();
            f(&mut g.frontier, now).err()
        };
        if let Some(b) = below {
            self.fault(Harness::Below(b));
        }
        self.notify.notify_one();
    }
}

/// One attempt, as its carrier sees it: what to send and by when, and how
/// to report what it saw. Each report is stamped by the clock under the
/// frontier's lock, a look's before it. Dropped before it
/// [ended](Attempt::ended) or was left [unanswered](Attempt::unanswered), it
/// raises a harness fault. Its carrier's conduct past the deadline is
/// [`Carrier::carry`](crate::carrier::Carrier::carry)'s.
pub struct Attempt<C: Clock> {
    line: Line,
    attempt: u32,
    record: Arc<Record>,
    captured: Vec<Captured>,
    first: u64,
    dispatched: u64,
    deadline: u64,
    stamps: Arc<Stamps<C>>,
    hold: Option<Hold>,
    done: bool,
    /// Its send path's lag (decision 18).
    path: Arc<Path>,
    /// When it was ready to connect, decorated, and handed to a connection:
    /// a never-sent attempt's report (decision 19).
    ready: Option<u64>,
    connected_at: Option<u64>,
    /// The last instant it knew its answer had not come (decision 17): its
    /// hand-off, its request's hand-over, a look that found the answer
    /// incomplete.
    absent: u64,
    /// Whether its closing look is done: a look begun past its deadline
    /// found the answer incomplete (ADR-0047 K2b-7e-6b-2d-3). Written by
    /// looks alone.
    looked_past: bool,
}

impl<C: Clock> Attempt<C> {
    pub(crate) fn new(
        stamps: Arc<Stamps<C>>,
        line: Line,
        attempt: u32,
        record: Arc<Record>,
        captured: Vec<Captured>,
        (first, dispatched): (u64, u64),
        deadline: u64,
    ) -> Attempt<C> {
        stamps.lock().0.enter(deadline);
        Attempt {
            line,
            attempt,
            record,
            captured,
            first,
            dispatched,
            deadline,
            stamps,
            hold: None,
            done: false,
            path: Arc::new(Path::default()),
            ready: None,
            connected_at: None,
            absent: dispatched,
            looked_past: false,
        }
    }

    /// Its step's line.
    pub fn line(&self) -> Line {
        self.line
    }

    /// Which attempt, from 1.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Its step.
    pub fn record(&self) -> &Record {
        &self.record
    }

    /// Its step, shared: for a task that reports while it reads it.
    pub fn shared_record(&self) -> Arc<Record> {
        self.record.clone()
    }

    /// The values its step's producers captured.
    pub fn captured(&self) -> &[Captured] {
        &self.captured
    }

    /// When the machine dispatched it.
    pub fn dispatched(&self) -> u64 {
        self.dispatched
    }

    /// When the machine dispatched its step's first attempt: a call's frame
    /// is built from it, so a resend's is the same bytes.
    pub fn first_dispatched(&self) -> u64 {
        self.first
    }

    /// When the frontier censors it, unanswered.
    pub fn deadline(&self) -> u64 {
        self.deadline
    }

    /// The clock its reports are stamped by.
    pub fn clock(&self) -> &C {
        self.stamps.clock()
    }

    /// The run's namespace: the one its gates certified (decision 20).
    pub fn namespace(&self) -> Namespace {
        self.stamps.namespace
    }

    /// Its bytes left, now: pushed if before its deadline, once.
    pub fn sent(&self) {
        sent(&self.stamps, &self.path, self.line, self.attempt);
    }

    /// Its task's first instant, now: the hand-off's lateness from the
    /// dispatch is the harness's (ADR-0047 decision 17). The loop stamps it
    /// as the task starts, and the REST carrier again once the attempt is
    /// decorated: its send path's lag counted from the last.
    pub(crate) fn handed(&mut self) {
        let (line, attempt) = (self.line, self.attempt);
        let (mut g, now) = self.stamps.lock();
        g.frontier.handed(now, line, attempt);
        let _ = self.path.move_to(ATTEMPT, now);
        self.absent = now;
    }

    /// Its request handed to a ready connection, now: the connect's lateness
    /// from `handed` is the stand's, less its thread's lag. The last such
    /// instant stands; the path's lag goes on on the connection's task.
    pub fn connected(&mut self) {
        let (line, attempt) = (self.line, self.attempt);
        let was = {
            let (mut g, now) = self.stamps.lock();
            g.frontier.connected(now, line, attempt);
            self.absent = now;
            self.connected_at = Some(now);
            self.path.move_to(CONNECTION, now)
        };
        // Only a path on its attempt is handed to a connection: one handed
        // back is moved back first, or its lag would go uncounted.
        if was != ATTEMPT {
            self.stamps.fault(Harness::Carrier {
                line,
                attempt,
                cannot: "path.connected",
                detail: "connected while not on its attempt".to_owned(),
            });
        }
    }

    /// Ready to connect, its frame built and decorated (decision 19): its
    /// hand-off, the path's start — the lag before it, the decoration's, the
    /// hand-off's gap already (decision 19 resets it).
    pub(crate) fn decorated(&mut self) {
        self.handed();
        self.path.lag.store(0, Ordering::SeqCst);
        self.ready = Some(self.absent);
    }

    /// Whether the frontier pushed its `Sent`.
    pub fn was_sent(&self) -> bool {
        self.path.sent.load(Ordering::SeqCst)
    }

    /// Its closing report, never sent (decision 19): its path as it stands,
    /// the peer's refusals, where it stood — `code` a dotted name.
    pub fn report(&self, code: &str, refused: u32, refused_by: Option<Refusal>) -> Unsent {
        Unsent {
            // No gate yet between them (K2b-9c builds it).
            decorated: self.ready,
            handed: self.ready,
            connected: self.connected_at,
            lag: self.path.lag(),
            refused,
            refused_by,
            code: machine::Code::of(code),
        }
    }

    /// Censored and never sent, its closing report pushed (decision 19):
    /// after its deadline — at or before it, a fault.
    pub fn left(mut self, unsent: Unsent) {
        let (line, attempt) = (self.line, self.attempt);
        self.done = true;
        // Boxed before the lock every source's stamping waits on.
        let unsent = Box::new(unsent);
        let refused = {
            let (mut g, now) = self.stamps.lock();
            g.frontier.left(now, line, attempt, unsent).err()
        };
        match refused {
            None => {}
            Some(Left::Below(b)) => self.stamps.fault(Harness::Below(b)),
            Some(Left::Early { at, deadline }) => self.stamps.fault(Harness::Carrier {
                line,
                attempt,
                cannot: "path.early_report",
                detail: format!("reported at {at} µs, its deadline {deadline} µs"),
            }),
        }
        self.stamps.notify();
    }

    /// Its request handed back unsent: the path's lag goes on on its own
    /// task, until the next connection takes it.
    pub(crate) fn back(&mut self) {
        let now = self.stamps.clock().now();
        let _ = self.path.move_to(ATTEMPT, now);
    }

    /// Its send path, for the connection that carries its request.
    pub(crate) fn path(&self) -> Arc<Path> {
        self.path.clone()
    }

    /// A look at its answer (decision 17, ADR-0047 K2b-7e-6b-2d-3): a verified
    /// turn of its source runtime's driver, then `answer` polled once — its
    /// output if it is in, none if not. The look's instant is the library's,
    /// read before it: one that finds nothing is where the answer is known
    /// absent, and one begun past the deadline is its closing look. A turn
    /// sees what the source runtime's reactor holds: a transport on it,
    /// counted in the carrier's [`needs`](crate::carrier::Carrier::needs); for
    /// another, [`look_with`](Attempt::look_with).
    pub async fn look<F: Future + Unpin>(&mut self, answer: &mut F) -> Option<F::Output> {
        let began = self.clock().now();
        let found = crate::turn::after_turn(answer).await;
        if found.is_none() {
            self.absent_at(began);
        }
        found
    }

    /// A look by the carrier's own procedure, `look`, for a transport one
    /// turn of the source runtime cannot see: its instant the library's,
    /// read before it, as [`look`](Attempt::look)'s — the library vouches for
    /// the instant, the carrier for what its procedure could see.
    pub async fn look_with<T>(&mut self, look: impl Future<Output = Option<T>>) -> Option<T> {
        let began = self.clock().now();
        let found = look.await;
        if found.is_none() {
            self.absent_at(began);
        }
        found
    }

    /// Whether its closing look is done: a look begun past its deadline found
    /// the answer incomplete.
    pub fn looked_past(&self) -> bool {
        self.looked_past
    }

    /// A look begun at `began` found the answer incomplete.
    fn absent_at(&mut self, began: u64) {
        self.absent = self.absent.max(began);
        self.looked_past |= began > self.deadline;
    }

    /// What reports its bytes left, for a task that sees them leave
    /// (a connection's, not the attempt's).
    pub(crate) fn sent_hook(&self) -> impl FnOnce() + Send + 'static {
        let (stamps, path) = (self.stamps.clone(), self.path.clone());
        let (line, attempt) = (self.line, self.attempt);
        move || sent(&stamps, &path, line, attempt)
    }

    /// Its answer arrived, now: in time, its arrival pushed and its attempt
    /// judging until it ends (ADR-0047 decision 23); nothing held meanwhile.
    pub fn arrived(&mut self) {
        if self.hold.is_some() {
            return;
        }
        let (line, attempt) = (self.line, self.attempt);
        let held = {
            let (mut g, now) = self.stamps.lock();
            // An early reply's `Sent`, made at its arrival, carries the lag
            // so far.
            g.frontier.lag(line, attempt, self.path.lag());
            g.frontier.arrived(now, line, attempt)
        };
        match held {
            Ok(h) => self.hold = Some(h),
            Err(b) => self.stamps.fault(Harness::Below(b)),
        }
        self.stamps.notify();
    }

    /// Its answer judged: pushed now, carrying the instant it arrived — now,
    /// if it was not reported to have arrived. What its carrier took is held where it
    /// enters the shell (ADR-0047 decision 22, K2b-7e-2b-2b-3): each capture
    /// one of its step's specs, kept in the spec's own names, its value's
    /// buffer at most `VALUE` — or a harness fault, and no answer.
    pub fn ended(mut self, judgement: Judgement, mut seen: Seen) {
        let judgement = match kept(&self.record, judgement) {
            Ok(judgement) => judgement,
            Err((cannot, detail)) => return self.fault(cannot, detail),
        };
        self.arrived();
        if let Some(hold) = self.hold.take() {
            // A late answer carries where it was not (decision 17): nothing
            // but its hold's lateness decides it.
            if hold.late() {
                seen.found = Some(Box::new(Found {
                    absent: self.absent,
                    deadline: self.deadline,
                    handed: self.ready,
                }));
            }
            self.stamps
                .push(|f, now| f.ended(hold, judgement, seen, now));
        }
        self.done = true;
    }

    /// Nothing more comes of it: no answer, the frontier censoring it at its
    /// deadline. A sent attempt is left only at its closing look
    /// ([`Carrier::carry`](crate::carrier::Carrier::carry)): left before it, the
    /// censor's Root would rest on nothing — the carrier's fault,
    /// `path.unlooked`, as a never-sent attempt's early report is
    /// `path.early_report` (ADR-0047 K2b-7e-6b-2d-3).
    pub fn unanswered(mut self) {
        self.done = true;
        if self.was_sent() && !self.looked_past {
            let (line, attempt) = (self.line, self.attempt);
            self.stamps.fault(Harness::Carrier {
                line,
                attempt,
                cannot: "path.unlooked",
                detail: "a sent attempt left with no look begun past its deadline".to_owned(),
            });
        }
    }

    /// Its carrier could not carry it: a harness fault, `cannot` a dotted
    /// name the journal holds, `detail` the caller's only.
    pub fn fault(mut self, cannot: &'static str, detail: String) {
        let (line, attempt) = (self.line, self.attempt);
        self.hold = None;
        self.done = true;
        self.stamps.fault(Harness::Carrier {
            line,
            attempt,
            cannot,
            detail,
        });
    }

    /// Spawns a task of its carrier's on the runtime it runs on, kept with
    /// the run's for a stop to abort (decision 18).
    pub fn spawn<F>(&self, task: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.stamps
            .spawn_on(&tokio::runtime::Handle::current(), Feeds::Nothing, task);
    }

    /// Spawns a connection's task, its polls feeding the path of whichever
    /// request it carries (decision 18): its handle, for the attempt that
    /// resets it (decision 19).
    pub(crate) fn spawn_connection<F>(&self, probe: Arc<Probe>, task: F) -> AbortHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.stamps.spawn_on(
            &tokio::runtime::Handle::current(),
            Feeds::Connection(probe),
            task,
        )
    }

    /// A sleep of its task until `at`, its due noted on its send path
    /// (decision 19).
    pub(crate) fn sleep_until(&self, at: u64) -> impl Future<Output = ()> + Send + '_ {
        Due {
            sleep: Box::pin(self.clock().sleep_until(at)),
            due: at,
            path: &self.path,
            pended: false,
            done: false,
        }
    }

    /// Its send path's lag so far.
    pub(crate) fn lag(&self) -> u64 {
        self.path.lag()
    }

    /// It waited, from `from`, its path's lag then `before`, for a place at
    /// its source's cap (decision 19): the harness's, the whole wait on its
    /// path's lag — the polls inside it counted no more than the wait.
    pub(crate) fn waited(&self, from: u64, before: u64) {
        let wait = self.clock().now().saturating_sub(from);
        self.path
            .lag
            .fetch_max(before.saturating_add(wait), Ordering::SeqCst);
    }

    /// Whether its request's bytes may still leave: before its deadline
    /// (decision 19) — a connection holding one at it gives it no byte.
    pub(crate) fn sending(&self) -> Box<dyn Fn() -> bool + Send> {
        let (stamps, deadline) = (self.stamps.clone(), self.deadline);
        Box::new(move || stamps.clock().now() < deadline)
    }
}

/// Its bytes left, now: its path's lag with it, pushed if before its
/// deadline, once; the path off.
fn sent<C: Clock>(stamps: &Stamps<C>, path: &Path, line: Line, attempt: u32) {
    stamps.push(|f, now| {
        f.lag(line, attempt, path.lag());
        let _ = path.move_to(OFF, now);
        let pushed = f.sent(now, line, attempt)?;
        if pushed {
            path.sent.store(true, Ordering::SeqCst);
        }
        Ok(())
    });
}

impl<C: Clock> Drop for Attempt<C> {
    fn drop(&mut self) {
        let dropped = (!self.done || self.hold.is_some()).then_some(Harness::Dropped {
            line: self.line,
            attempt: self.attempt,
        });
        self.stamps.lock().0.leave(self.deadline, dropped);
        self.stamps.notify();
    }
}

impl<C: Clock> fmt::Debug for Attempt<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Its captured values may be secrets: never printed.
        f.debug_struct("Attempt")
            .field("line", &self.line)
            .field("attempt", &self.attempt)
            .field("dispatched", &self.dispatched)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

/// What a carrier took, held as the shell prices it (ADR-0047 decision 22,
/// K2b-7e-2b-2b-3): each capture matched to a distinct spec of `record`'s by
/// its subject and slot — in any order, as the machine looks them up — and
/// rebuilt in that spec's names, its value's buffer at most `VALUE`. Why not,
/// as a carrier fault's name and its caller's detail: positions and sizes
/// only, never a value or a carrier's text.
fn kept(record: &Record, judgement: Judgement) -> Result<Judgement, (&'static str, String)> {
    let Judgement::Expected(taken) = judgement else {
        return Ok(judgement);
    };
    let n = taken.len();
    for (i, c) in taken.iter().enumerate() {
        let held = u64::try_from(c.value.capacity()).unwrap_or(u64::MAX);
        if held > VALUE {
            return Err((
                "shell.capture.too_large",
                format!("capture {i} of {n}: a value's buffer of {held} bytes, at most {VALUE}"),
            ));
        }
        // What `take` makes alone: a carried text quoted, a carried number
        // (K2b-7e-2b-2c-3) — a host's array is never parsed.
        if !ascetic_ddd_command_log::answer::is_taken(&c.value) {
            return Err((
                "shell.capture.not_taken",
                format!(
                    "capture {i} of {n}: a value of {} bytes no take makes",
                    c.value.len()
                ),
            ));
        }
    }
    let mut kept: Vec<Captured> = Vec::with_capacity(n);
    for (i, c) in taken.into_iter().enumerate() {
        let named = |subject: &_, slot: &String| *subject == c.subject && *slot == c.slot;
        // The k-th capture of a subject and slot takes the k-th spec of them.
        let k = kept.iter().filter(|p| named(&p.subject, &p.slot)).count();
        let Some(spec) = record
            .capture
            .iter()
            .filter(|s| named(&s.subject, &s.slot))
            .nth(k)
        else {
            let cannot = if k == 0 {
                "shell.capture.unspecified"
            } else {
                "shell.capture.repeated"
            };
            return Err((
                cannot,
                format!(
                    "capture {i} of {n}: its subject and slot past its step's specs of them ({k} taken)"
                ),
            ));
        };
        kept.push(Captured {
            subject: spec.subject.clone(),
            slot: spec.slot.clone(),
            value: c.value,
        });
    }
    Ok(Judgement::Expected(kept))
}

#[cfg(test)]
mod tests {
    use super::{ATTEMPT, CONNECTION, Feeds, OFF, Path, Stamps};

    /// A frontier's state with no handle: a test's.
    fn fresh() -> super::State {
        super::State {
            frontier: super::Frontier::new(),
            fault: None,
            alive: 0,
            deadlines: std::collections::BTreeMap::new(),
            mark: 0,
            past: 0,
        }
    }

    /// An operation on the handles' deadlines, as the property draws it.
    #[derive(Clone, Copy, Debug)]
    enum Op {
        /// A handle entering at the mark's or the instant's offset.
        Enter { at_mark: bool, offset: i8 },
        /// The `i`th handle alive leaving.
        Leave(usize),
        /// A turn `step` µs on.
        Turn(u8),
        /// A count at an instant `back` µs before the last.
        Back(u8),
    }

    use proptest::strategy::Strategy as _;

    proptest::proptest! {
        /// K2b-7e-2b-3e-3c: the count kept behind the mark is the sum's at
        /// the mark after every operation — handles entering around the mark
        /// and the instant, several on one deadline, leaving, turns at one
        /// instant and on, instants back —, a turn's the sum's at its
        /// instant, never more than the handles alive.
        #[test]
        fn the_count_kept_is_the_sum_s(ops in proptest::collection::vec(
            proptest::prop_oneof![
                (proptest::bool::ANY, -3i8..=3)
                    .prop_map(|(at_mark, offset)| Op::Enter { at_mark, offset }),
                proptest::prelude::any::<usize>().prop_map(Op::Leave),
                proptest::prop_oneof![
                    proptest::strategy::Just(0u8),
                    proptest::strategy::Just(1u8),
                    2u8..6
                ]
                .prop_map(Op::Turn),
                (0u8..4).prop_map(Op::Back),
            ],
            0..300,
        )) {
            let mut g = fresh();
            let mut now = 10u64;
            let mut live: Vec<u64> = Vec::new();
            for op in ops {
                match op {
                    Op::Enter { at_mark, offset } => {
                        let base = if at_mark { g.mark } else { now };
                        let d = base.saturating_add_signed(i64::from(offset));
                        g.enter(d);
                        live.push(d);
                    }
                    Op::Leave(i) => {
                        if !live.is_empty() {
                            let d = live.swap_remove(i % live.len());
                            g.leave(d, None);
                        }
                    }
                    Op::Turn(step) => {
                        now += u64::from(step);
                        let got = g.past_at(now);
                        proptest::prop_assert_eq!(got, g.past(now));
                    }
                    Op::Back(back) => {
                        let at = now.saturating_sub(u64::from(back));
                        let mark = g.mark;
                        let got = g.past_at(at);
                        proptest::prop_assert_eq!(g.mark, mark.max(at));
                        proptest::prop_assert_eq!(got, g.past(g.mark));
                    }
                }
                proptest::prop_assert_eq!(g.past, g.past(g.mark), "{:?}", op);
                proptest::prop_assert!(g.past <= g.alive as u64);
            }
        }
    }

    /// K2b-7e-2b-3e-3c's M5′, a measurement run on purpose (`--release`): the
    /// count behind the mark against the sum it replaced, at maps of
    /// distinct deadlines up to an egress address's ports and past it —
    /// (a) every deadline past, the turns crossing none, the sum beside as
    /// the control; (b) deadlines a microsecond apart crossed by turns every
    /// Δ µs, the cost a key and a turn's share of Δ; (c) a sawtooth, the
    /// oldest leaving, a new one entering ahead, a turn. Prints nanoseconds.
    #[test]
    #[ignore = "a measurement, run on purpose with --release"]
    fn the_past_deadline_count_s_cost() {
        use crate::clock::{Clock, RealClock};
        let clock = RealClock::start(0).unwrap();
        let ns = |f: &mut dyn FnMut() -> u64, rounds: u64| {
            let at = clock.now();
            let mut sum = 0u64;
            for _ in 0..rounds {
                sum = sum.wrapping_add(f());
            }
            std::hint::black_box(sum);
            (clock.now() - at) * 1_000 / rounds
        };
        for n in [1_024u64, 28_232, 262_144] {
            // (a) Every deadline past; turns crossing none.
            let mut g = fresh();
            for d in 0..n {
                g.enter(d);
            }
            assert_eq!(g.past_at(n), n);
            let mut t = n;
            let kept = ns(
                &mut || {
                    t += 1;
                    g.past_at(std::hint::black_box(t))
                },
                1_000_000,
            );
            let mut t = n;
            let summed = ns(
                &mut || {
                    t += 1;
                    g.past(std::hint::black_box(t))
                },
                2_000_000 / n + 10,
            );
            println!("M5' (a) deadlines={n} kept_ns_a_turn={kept} summed_ns_a_turn={summed}");
            // (b) Crossed by turns every Δ µs.
            for delta in [1u64, 100, 10_000] {
                let mut g = fresh();
                for d in 0..n {
                    g.enter(d);
                }
                let turns = n.div_ceil(delta);
                let mut t = 0;
                let a_turn = ns(
                    &mut || {
                        t += delta;
                        g.past_at(std::hint::black_box(t))
                    },
                    turns,
                );
                println!(
                    "M5' (b) deadlines={n} delta_us={delta} ns_a_turn={a_turn} ns_a_key={} share_of_delta={:.4}",
                    a_turn / delta.min(n),
                    a_turn as f64 / (delta as f64 * 1_000.0)
                );
            }
            // (c) A sawtooth over n handles past their deadline.
            let mut g = fresh();
            for d in 0..n {
                g.enter(d);
            }
            let mut t = n;
            g.past_at(t);
            let mut oldest = 0u64;
            let round = ns(
                &mut || {
                    g.leave(oldest, None);
                    oldest += 1;
                    g.enter(t + n);
                    t += 1;
                    g.past_at(std::hint::black_box(t))
                },
                1_000_000,
            );
            println!("M5' (c) deadlines={n} ns_a_round={round}");
        }
    }

    /// K2b-7e-2b-3e-2b: the handles past their deadline are those whose
    /// deadline is before now — none at it —, each counted, two on one
    /// deadline two; K2b-7e-2b-3e-3c: one entered below the mark counted at
    /// once, one leaving uncounted, an instant back moving nothing.
    #[test]
    fn the_handles_past_their_deadline_are_those_before_now() {
        let mut g = fresh();
        g.enter(10);
        g.enter(10);
        g.enter(20);
        assert_eq!(
            [g.past_at(10), g.past_at(11), g.past_at(20), g.past_at(21)],
            [0, 2, 2, 3]
        );
        // Entered already past the mark: counted at once.
        g.enter(5);
        assert_eq!(g.past_at(21), 4);
        g.leave(10, None);
        assert_eq!(g.past_at(21), 3);
        // An instant back moves nothing, and counts at the mark.
        assert_eq!(g.past_at(10), 3);
        assert_eq!(g.mark, 21);
        // A deadline at the mark is not past it; the next instant's.
        g.enter(21);
        assert_eq!(g.past_at(21), 3);
        assert_eq!(g.past_at(22), 4);
    }

    /// Decision 22: a task lets go of its handle as it ends — after a burst
    /// of tasks all ended, and one aborted, none is kept, though no spawn
    /// came since to reap them.
    #[test]
    fn a_task_ended_is_let_go_at_once() {
        use std::sync::Arc;

        use crate::clock::RealClock;
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let stamps = Stamps::new(
                Arc::new(RealClock::start(1_000_000).unwrap()),
                ascetic_ddd_command_log::fills::Namespace(1),
            );
            let here = tokio::runtime::Handle::current();
            for _ in 0..64 {
                stamps.spawn_on(&here, Feeds::Nothing, async {});
            }
            let held = stamps.spawn_on(&here, Feeds::Nothing, std::future::pending());
            assert_eq!(stamps.tasks().kept(), 65);
            // Every task runs and ends; the pending one is aborted.
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            assert_eq!(stamps.tasks().kept(), 1);
            held.abort();
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            assert_eq!(stamps.tasks().kept(), 0);
        });
    }

    /// A poll's lag (decision 18): from the later of the task's last pending
    /// and the path's start on it, at most since its thread last blocked;
    /// none for a task the path is not on.
    #[test]
    fn a_poll_s_lag() {
        let path = Path::default();
        let _ = path.move_to(ATTEMPT, 100);
        // Pending since before the path's start: from the start.
        path.polled(ATTEMPT, 150, 0, 0);
        assert_eq!(path.lag(), 50);
        // The thread blocked since: from then.
        path.polled(ATTEMPT, 300, 200, 290);
        assert_eq!(path.lag(), 60);
        // A connection's poll while the path is on its attempt: nothing.
        path.polled(CONNECTION, 400, 300, 0);
        assert_eq!(path.lag(), 60);
        assert_eq!(path.move_to(CONNECTION, 400), ATTEMPT);
        path.polled(CONNECTION, 450, 0, 0);
        assert_eq!(path.lag(), 110);
        assert_eq!(path.move_to(OFF, 450), CONNECTION);
        path.polled(CONNECTION, 900, 0, 0);
        assert_eq!(path.lag(), 110);
    }

    /// A timer registered on the attempt's task, due within its poll's
    /// window, makes the poll's lag at least `p − due` (decision 19): beyond
    /// what the bound counted, once, never before the window; nothing on a
    /// connection's task, nor for a timer due after the poll began.
    #[test]
    fn a_timer_s_due_is_exact() {
        let path = Path::default();
        let _ = path.move_to(ATTEMPT, 100);
        // Pending since 50, the thread blocked until 990: the bound 10.
        path.polled(ATTEMPT, 1_000, 50, 990);
        assert_eq!(path.lag(), 10);
        // A timer due at 200: the task runnable from it — 800 in all.
        path.woken(200);
        assert_eq!(path.lag(), 800);
        // A later one, already counted; one due after the poll began.
        path.woken(500);
        path.woken(1_500);
        assert_eq!(path.lag(), 800);
        // Due before the path's start: from its start.
        let fresh = Path::default();
        let _ = fresh.move_to(ATTEMPT, 400);
        fresh.polled(ATTEMPT, 1_000, 0, 1_000);
        fresh.woken(0);
        assert_eq!(fresh.lag(), 600);
        // Re-handed in the poll, at 800: nothing before its new start.
        let handed = Path::default();
        let _ = handed.move_to(ATTEMPT, 0);
        handed.polled(ATTEMPT, 1_000, 0, 1_000);
        let _ = handed.move_to(ATTEMPT, 800);
        handed.woken(100);
        assert_eq!(handed.lag(), 200);
        // On its connection: the attempt's timers are none of its.
        assert_eq!(path.move_to(CONNECTION, 1_000), ATTEMPT);
        // Its poll's window from 1,500, the bound 10.
        path.polled(CONNECTION, 3_000, 1_500, 2_990);
        path.woken(1_000);
        assert_eq!(path.lag(), 810);
    }

    /// K2b-7e-2b-2b-3: a capture kept is rebuilt in its spec's names — a
    /// carrier's strings with room to spare are not what the shell holds.
    #[test]
    fn a_capture_is_kept_in_its_spec_s_names() {
        use ascetic_ddd_command_log::record::{
            Action, Capture, Codec, HostCall, Payload, Record, Source, StepId, Subject,
        };
        use ascetic_ddd_scheduler::machine::{Captured, Judgement};

        use super::kept;
        let group = Subject {
            kind: "group".into(),
            scope: vec![7],
            index: 1,
        };
        let record = Record {
            step: StepId {
                subject: group.clone(),
                label: "read".into(),
                n: 0,
            },
            at: 0,
            think: 0,
            after: vec![],
            action: Action::Host(HostCall {
                op: "read".into(),
                args: Payload {
                    codec: Codec::Text,
                    bytes: vec![],
                    holes: vec![],
                },
            }),
            expect: vec![],
            capture: vec![Capture {
                subject: group,
                slot: "etag".into(),
                source: Source::Header("ETag".into()),
                secret: false,
            }],
            measure: vec![],
            deviation: None,
        };
        let roomy = |s: &str| {
            let mut out = String::with_capacity(4_096);
            out.push_str(s);
            out
        };
        let mut scope = Vec::with_capacity(4_096);
        scope.push(7);
        let taken = Captured {
            subject: Subject {
                kind: roomy("group"),
                scope,
                index: 1,
            },
            slot: roomy("etag"),
            value: b"\"v\"".to_vec(),
        };
        let Ok(Judgement::Expected(kept)) = kept(&record, Judgement::Expected(vec![taken])) else {
            panic!("refused");
        };
        let c = &kept[0];
        assert_eq!(
            (
                c.subject.kind.capacity(),
                c.subject.scope.capacity(),
                c.slot.capacity()
            ),
            (5, 1, 4)
        );
    }

    /// K2b-7e-2b-2c-3: what keeping an answer's captures holds is what
    /// `run::ending` states of its record's shape: their slots, each spec's
    /// names copied — exactly, every spec taken.
    #[test]
    fn a_capture_s_keeping_holds_what_ending_states() {
        use ascetic_ddd_command_log::record::{
            Action, Capture, Codec, HostCall, Payload, Record, Source, StepId, Subject,
        };
        use ascetic_ddd_command_log::shape::shape;
        use ascetic_ddd_scheduler::machine::{Captured, Judgement};

        use super::kept;
        let subject = |kind: &str, scope: usize| Subject {
            kind: kind.into(),
            scope: vec![7; scope],
            index: 1,
        };
        let specs: Vec<Capture> = [
            ("group", 1, "etag"),
            ("device", 16, "id"),
            ("tenant-of-many", 3, "a-long-slot"),
        ]
        .into_iter()
        .map(|(kind, scope, slot)| Capture {
            subject: subject(kind, scope),
            slot: slot.into(),
            source: Source::Header("ETag".into()),
            secret: false,
        })
        .collect();
        let record = Record {
            step: StepId {
                subject: subject("group", 1),
                label: "read".into(),
                n: 0,
            },
            at: 0,
            think: 0,
            after: vec![],
            action: Action::Host(HostCall {
                op: "read".into(),
                args: Payload {
                    codec: Codec::Text,
                    bytes: vec![],
                    holes: vec![],
                },
            }),
            expect: vec![],
            capture: specs.clone(),
            measure: vec![],
            deviation: None,
        };
        let taken: Vec<Captured> = specs
            .iter()
            .map(|c| Captured {
                subject: c.subject.clone(),
                slot: c.slot.clone(),
                value: b"\"v\"".to_vec(),
            })
            .collect();
        let Ok(Judgement::Expected(kept)) = kept(&record, Judgement::Expected(taken)) else {
            panic!("refused");
        };
        let held = kept.capacity() * size_of::<Captured>()
            + kept
                .iter()
                .map(|c| c.subject.kind.capacity() + c.subject.scope.capacity() + c.slot.capacity())
                .sum::<usize>();
        assert_eq!(held as u64, crate::run::ending(&shape(&record)));
    }
}
