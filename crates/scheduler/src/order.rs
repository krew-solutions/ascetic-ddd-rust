//! Inputs in the order the machine takes them (ADR-0047 decision 4): by the
//! instant their source saw them, then line, then kind — whatever order they
//! arrived in — released up to a watermark, the least instant any source may
//! still report.

use std::collections::BTreeMap;

use crate::machine::{Input, Line};

/// An input's place: its stamp, its line, its kind, the order it came in.
type Key = (u64, Line, u8, u64);

// What an input in flight weighs in a buffer's slot (ADR-0047 K2b-7e-6b-2b):
// an attempt holds up to three at once, each a slot.
const _: () = assert!(size_of::<(Key, Input)>() <= 144);

/// How many inputs a release pops one at a time before it moves the rest of
/// its prefix out whole: about where the pops cost one split of the tree,
/// some 20 on cold maps of 10^5 held on the laptop (K2b-7e-6b-2b) — the
/// power of two above it, not tuned.
const HEAD: usize = 32;

/// A buffer of stamped inputs.
#[derive(Debug, Default)]
pub struct Ordered {
    held: BTreeMap<Key, Input>,
    seq: u64,
}

/// The inputs a release moved out of a buffer, in their order: the few it
/// popped, then the rest of its prefix moved out whole, never copied
/// (ADR-0047 K2b-7e-6b-2b).
#[derive(Debug, Default)]
#[must_use = "a release's inputs are out of their buffer: dropped, they are lost"]
pub struct Released {
    head: Vec<(u64, Input)>,
    tail: BTreeMap<Key, Input>,
}

impl Released {
    /// Whether nothing was released.
    pub fn is_empty(&self) -> bool {
        self.head.is_empty() && self.tail.is_empty()
    }
}

impl IntoIterator for Released {
    type Item = (u64, Input);
    type IntoIter = std::iter::Chain<
        std::vec::IntoIter<(u64, Input)>,
        std::iter::Map<
            std::collections::btree_map::IntoIter<Key, Input>,
            fn((Key, Input)) -> (u64, Input),
        >,
    >;

    /// The popped few, then the rest: every key of the rest above every key
    /// of the few. The rest's nodes are freed as it is taken.
    fn into_iter(self) -> Self::IntoIter {
        fn stamped(((at, ..), input): (Key, Input)) -> (u64, Input) {
            (at, input)
        }
        self.head.into_iter().chain(
            self.tail
                .into_iter()
                .map(stamped as fn((Key, Input)) -> (u64, Input)),
        )
    }
}

impl Ordered {
    /// An empty buffer.
    pub fn new() -> Ordered {
        Ordered::default()
    }

    /// An input its source saw at `at`.
    pub fn push(&mut self, at: u64, input: Input) {
        self.seq = self.seq.saturating_add(1);
        self.held
            .insert((at, input.line(), input.kind(), self.seq), input);
    }

    /// The next input stamped no later than `watermark`, in order.
    pub fn pop(&mut self, watermark: u64) -> Option<(u64, Input)> {
        let (&key, _) = self.held.first_key_value()?;
        if key.0 > watermark {
            return None;
        }
        self.held.pop_first().map(|(k, v)| (k.0, v))
    }

    /// Every input stamped no later than `watermark`, in order — what popping
    /// to it would take, the rest left as it was (K2b-7e-6b-2b). A few are
    /// popped, as popping would; past them, the rest of the prefix is moved
    /// out whole: all that is held, or what a split of the tree leaves below
    /// the next instant. Nothing due costs a look and no allocation; anything
    /// due, one allocation for the few, then a move or a split.
    pub fn release(&mut self, watermark: u64) -> Released {
        if self
            .held
            .first_key_value()
            .is_none_or(|(k, _)| k.0 > watermark)
        {
            return Released::default();
        }
        let mut head = Vec::with_capacity(HEAD);
        while head.len() < HEAD {
            match self.pop(watermark) {
                Some(x) => head.push(x),
                None => {
                    return Released {
                        head,
                        tail: BTreeMap::new(),
                    };
                }
            }
        }
        let tail = match watermark.checked_add(1) {
            // Nothing is stamped past the last instant.
            None => std::mem::take(&mut self.held),
            Some(next) => {
                // The least key of the next instant: a pushed input's order
                // is from 1, so no key is this one.
                let rest = (next, 0, 0, 0);
                if self.held.first_key_value().is_none_or(|(k, _)| *k >= rest) {
                    BTreeMap::new()
                } else if self.held.last_key_value().is_some_and(|(k, _)| *k < rest) {
                    std::mem::take(&mut self.held)
                } else {
                    let later = self.held.split_off(&rest);
                    std::mem::replace(&mut self.held, later)
                }
            }
        };
        Released { head, tail }
    }

    /// Whether nothing is held.
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// The earliest instant held.
    pub fn first(&self) -> Option<u64> {
        self.held.first_key_value().map(|(k, _)| k.0)
    }
}
