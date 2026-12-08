//! The facts a run reads and the observations awaiting them (ADR-0047
//! decision 25): a pure table, its instants given by its caller. The carrier
//! reads its clock under the table's lock, so they never go back; one that
//! does is refused, a harness fault.
//!
//! An observation arms under its key — a channel, an event, the value the
//! stand's decoder gives a fact — until its deadline. A fact of its key ends
//! it: one read while it waits, at the fact's instant; or one read before it
//! armed, held for `hold` microseconds — the arm's race through the hand-off —
//! at the arm's. A fact ends every observation waiting on its key, at or
//! before its deadline; none waiting, it is held, the latest of its key
//! replacing an earlier. An observation past its deadline is taken back by
//! [`Facts::due`]. At most `held` keys are held at once: one more is a harness
//! fault, never a fact dropped in silence.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;

/// Why the table refused an instant or a fact: the harness's fault.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// An instant before one the table already took.
    Backwards {
        /// The instant given.
        at: u64,
        /// The latest the table took.
        last: u64,
    },
    /// A fact to hold past the table's bound.
    Overflow {
        /// The bound.
        held: usize,
    },
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Fault::Backwards { at, last } => {
                write!(f, "the facts' table given {at} µs after {last} µs")
            }
            Fault::Overflow { held } => {
                write!(f, "a fact to hold past the table's {held}")
            }
        }
    }
}

impl std::error::Error for Fault {}

/// The table: observations waiting by key, facts held by key.
#[derive(Debug)]
pub struct Facts<K, W> {
    hold: u64,
    held: usize,
    last: u64,
    /// Arms in their order: a sequence number, for ties of deadlines.
    next: u64,
    /// The observations waiting on each key: their sequence and deadline.
    waiting: BTreeMap<K, Vec<(u64, u64, W)>>,
    /// The same, by deadline: what [`Facts::due`] takes back.
    deadlines: BTreeMap<(u64, u64), K>,
    /// Each held key's latest fact.
    seen: BTreeMap<K, u64>,
    /// Facts in the order read, each with its instant: the latest of a key
    /// is the one `seen` names, the others are passed over when they expire.
    order: VecDeque<(u64, K)>,
}

impl<K: Ord + Clone, W> Facts<K, W> {
    /// A table holding a fact `hold` µs, at most `held` keys at once.
    pub fn new(hold: u64, held: usize) -> Facts<K, W> {
        Facts {
            hold,
            held,
            last: 0,
            next: 0,
            waiting: BTreeMap::new(),
            deadlines: BTreeMap::new(),
            seen: BTreeMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Arms `observation` at `now` under `key` until `deadline`: back at once
    /// if a fact of its key is held — it ends at `now` — else kept.
    pub fn arm(
        &mut self,
        now: u64,
        key: K,
        deadline: u64,
        observation: W,
    ) -> Result<Option<W>, Fault> {
        self.at(now)?;
        if self.seen.contains_key(&key) {
            return Ok(Some(observation));
        }
        let sequence = self.next;
        self.next = self.next.saturating_add(1);
        self.deadlines.insert((deadline, sequence), key.clone());
        self.waiting
            .entry(key)
            .or_default()
            .push((sequence, deadline, observation));
        Ok(None)
    }

    /// A fact of `key` read at `now`: the observations it ends, waiting on its
    /// key with a deadline not before `now`; none, it is held.
    pub fn see(&mut self, now: u64, key: K) -> Result<Vec<W>, Fault> {
        self.at(now)?;
        let ended = match self.waiting.remove(&key) {
            Some(all) => {
                let (ended, late): (Vec<_>, Vec<_>) = all
                    .into_iter()
                    .partition(|(_, deadline, _)| *deadline >= now);
                // Past their deadlines: left for `due`, never ended by it.
                if !late.is_empty() {
                    self.waiting.insert(key.clone(), late);
                }
                ended
                    .into_iter()
                    .map(|(sequence, deadline, w)| {
                        self.deadlines.remove(&(deadline, sequence));
                        w
                    })
                    .collect()
            }
            None => Vec::new(),
        };
        if ended.is_empty() {
            if !self.seen.contains_key(&key) && self.seen.len() >= self.held {
                return Err(Fault::Overflow { held: self.held });
            }
            self.seen.insert(key.clone(), now);
            self.order.push_back((now, key));
        }
        Ok(ended)
    }

    /// The observations whose deadline is before `now`, in deadline order.
    pub fn due(&mut self, now: u64) -> Result<Vec<W>, Fault> {
        self.at(now)?;
        let mut out = Vec::new();
        while let Some(entry) = self.deadlines.first_entry() {
            let (deadline, sequence) = *entry.key();
            if deadline >= now {
                break;
            }
            let key = entry.remove();
            if let Some(all) = self.waiting.get_mut(&key) {
                if let Some(i) = all.iter().position(|(s, _, _)| *s == sequence) {
                    out.push(all.remove(i).2);
                }
                if all.is_empty() {
                    self.waiting.remove(&key);
                }
            }
        }
        Ok(out)
    }

    /// Keys held now.
    pub fn held(&self) -> usize {
        self.seen.len()
    }

    /// Observations waiting now.
    pub fn waiting(&self) -> usize {
        self.deadlines.len()
    }

    /// Takes `now`, refusing one before the last, and lets go of the facts
    /// held longer than `hold`.
    fn at(&mut self, now: u64) -> Result<(), Fault> {
        if now < self.last {
            return Err(Fault::Backwards {
                at: now,
                last: self.last,
            });
        }
        self.last = now;
        while let Some((read, _)) = self.order.front() {
            if read.saturating_add(self.hold) >= now {
                break;
            }
            if let Some((read, key)) = self.order.pop_front()
                && self.seen.get(&key) == Some(&read)
            {
                self.seen.remove(&key);
            }
        }
        Ok(())
    }
}
