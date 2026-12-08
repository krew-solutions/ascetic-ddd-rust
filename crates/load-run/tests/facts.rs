//! The facts' table against a table by definition (ADR-0047 decision 25,
//! K3b): every arm, fact and sweep of random histories decided both ways, the
//! definition from the whole history, with nothing of the table's structure.

use ascetic_ddd_load_run::facts::{Facts, Fault};
use proptest::prelude::*;

/// One step of a history, after `delta` µs.
#[derive(Clone, Debug)]
enum Op {
    /// An observation armed on `key` until `deadline` µs after its arm.
    Arm { key: u8, deadline: u64 },
    /// A fact of `key` read.
    See { key: u8 },
    /// The sweep.
    Due,
}

/// What a step gave: the observations it ended or took back, by arm number,
/// or a fault.
type Out = Result<Vec<usize>, Fault>;

/// The table by definition: the history so far, each step decided from it.
struct Definition {
    hold: u64,
    held: usize,
    /// Every arm: its key, its instant, its deadline, whether it is over.
    arms: Vec<(u8, u64, u64, bool)>,
    /// Every fact held: its key and instant — a fact read while none of its
    /// key waited in time.
    facts: Vec<(u8, u64)>,
}

impl Definition {
    fn waiting(&self, key: u8, now: u64) -> Vec<usize> {
        (0..self.arms.len())
            .filter(|&i| {
                let (k, _, deadline, over) = self.arms[i];
                k == key && !over && deadline >= now
            })
            .collect()
    }

    /// A key has a fact held at `now`: one read within `hold` before it.
    fn held_at(&self, key: u8, now: u64) -> bool {
        self.facts
            .iter()
            .any(|&(k, read)| k == key && read <= now && now - read <= self.hold)
    }

    fn step(&mut self, now: u64, op: &Op) -> Out {
        match *op {
            Op::Arm { key, deadline } => {
                let n = self.arms.len();
                let ended = self.held_at(key, now);
                self.arms.push((key, now, now + deadline, ended));
                Ok(if ended { vec![n] } else { vec![] })
            }
            Op::See { key } => {
                let ended = self.waiting(key, now);
                if ended.is_empty() {
                    let keys: std::collections::BTreeSet<u8> = (0..=u8::MAX)
                        .filter(|&k| k != key && self.held_at(k, now))
                        .collect();
                    if !self.held_at(key, now) && keys.len() >= self.held {
                        return Err(Fault::Overflow { held: self.held });
                    }
                    self.facts.push((key, now));
                }
                for &i in &ended {
                    self.arms[i].3 = true;
                }
                Ok(ended)
            }
            Op::Due => {
                let mut late: Vec<usize> = (0..self.arms.len())
                    .filter(|&i| !self.arms[i].3 && self.arms[i].2 < now)
                    .collect();
                late.sort_by_key(|&i| (self.arms[i].2, i));
                for &i in &late {
                    self.arms[i].3 = true;
                }
                Ok(late)
            }
        }
    }
}

fn history() -> impl Strategy<Value = (u64, usize, Vec<(u64, Op)>)> {
    let op = prop_oneof![
        (0u8..3, 0u64..6).prop_map(|(key, deadline)| Op::Arm { key, deadline }),
        (0u8..3).prop_map(|key| Op::See { key }),
        Just(Op::Due),
    ];
    (
        0u64..4,
        1usize..3,
        prop::collection::vec((0u64..3, op), 1..40),
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4096))]

    /// Every step of a history gives what the definition gives, up to the
    /// first fault, which both give.
    #[test]
    fn the_table_is_its_definition((hold, held, steps) in history()) {
        let mut table: Facts<u8, usize> = Facts::new(hold, held);
        let mut definition = Definition { hold, held, arms: vec![], facts: vec![] };
        let mut now = 0u64;
        let mut armed = 0usize;
        for (delta, op) in &steps {
            now += delta;
            let got: Out = match *op {
                Op::Arm { key, deadline } => {
                    let n = armed;
                    armed += 1;
                    table.arm(now, key, now + deadline, n).map(|w| w.into_iter().collect())
                }
                Op::See { key } => table.see(now, key),
                Op::Due => table.due(now),
            };
            let want = definition.step(now, op);
            prop_assert_eq!(&got, &want, "at {} µs, {:?}", now, op);
            if got.is_err() {
                break;
            }
        }
    }
}

/// An instant before one the table took is the harness's fault.
#[test]
fn an_instant_back_is_refused() {
    let mut table: Facts<u8, ()> = Facts::new(1, 1);
    table.see(10, 0).unwrap();
    assert_eq!(table.due(9), Err(Fault::Backwards { at: 9, last: 10 }));
}

/// A fact read before its observation arms ends it at the arm, within the
/// hold and not past it; a fact past the deadline ends nothing.
#[test]
fn the_hold_and_the_deadline_bound_a_match() {
    let mut table: Facts<u8, &str> = Facts::new(5, 4);
    assert!(table.see(10, 1).unwrap().is_empty());
    assert_eq!(table.arm(15, 1, 100, "within").unwrap(), Some("within"));
    assert!(table.see(20, 2).unwrap().is_empty());
    assert_eq!(table.arm(26, 2, 100, "past").unwrap(), None);
    assert_eq!(table.arm(26, 3, 30, "late").unwrap(), None);
    assert_eq!(table.see(30, 3).unwrap(), vec!["late"]);
    assert_eq!(table.arm(31, 4, 31, "missed").unwrap(), None);
    assert!(table.see(32, 4).unwrap().is_empty());
    assert_eq!(table.due(32).unwrap(), vec!["missed"]);
    assert_eq!((table.waiting(), table.held()), (1, 1));
}
